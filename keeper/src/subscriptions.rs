//! Live read-side notification channels.

use std::{
    cell::LazyCell,
    hash::Hash,
    path::PathBuf,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use accountsdb::AccountEntry;
use ahash::RandomState;
use derive_more::Deref;
use ledger::{request::TransactionStatus, schema::Block};
use nucleus::{
    Slot,
    shutdown::{Service, ShutdownHandle, ShutdownManager, ShutdownReason},
    tls::EncodedMessage,
};
use scc::HashMap;
use smallvec::SmallVec;
use solana_account::{AccountSharedData, CoWAccount, ReadableAccount};
use solana_pubkey::Pubkey;
use solana_signature::Signature;
use tokio::{
    sync::mpsc::{self, error::TrySendError},
    time::{MissedTickBehavior, interval},
};

use crate::{
    ExecutionRecord, FullTransaction,
    error::{KeeperError, Result},
    feed::{FeedRegistry, Publisher},
    metrics::{self, Operation},
};

/// Keeps the usual single receiver inline.
type Senders<S> = SmallVec<[S; 1]>;

/// Keyed receivers with a constant-time, conservative empty check.
pub(crate) struct Subscribers<K, S> {
    /// Nonempty sender lists protected by SCC's bucket locks. Async callers
    /// await acquisition; synchronous access is reserved for producer threads.
    entries: HashMap<K, Senders<S>, RandomState>,
    /// Registered keys, including closed receivers until pruning. Detached lists
    /// remain counted until removal finishes, so zero never hides a live key.
    keys: AtomicUsize,
}

impl<K, S> Default for Subscribers<K, S> {
    /// Starts empty without allocating buckets.
    fn default() -> Self {
        Self {
            entries: Default::default(),
            keys: AtomicUsize::new(0),
        }
    }
}

impl<K: Eq + Hash, S> Subscribers<K, S> {
    /// Skips map access when no registered key remains.
    pub(crate) fn is_empty(&self) -> bool {
        self.keys.load(Ordering::Acquire) == 0
    }

    /// Awaits the bucket lock, then registers without waiting for channel capacity.
    async fn insert(&self, key: K, sender: S) {
        let mut entry = self.entries.entry_async(key).await.or_default();
        if entry.is_empty() {
            self.keys.fetch_add(1, Ordering::Release);
        }
        entry.push(sender);
    }

    /// Prunes one key, removing its entry when no sender remains.
    fn retain(&self, key: &K, keep: impl FnMut(&S) -> bool) {
        if self.is_empty() {
            return;
        }
        self.entries.remove_if_sync(key, |senders| !self.prune(senders, keep));
    }

    /// Prunes all keys, yielding between contended buckets.
    async fn retain_all(&self, mut keep: impl FnMut(&S) -> bool) {
        if !self.is_empty() {
            self.entries.retain_async(|_, senders| self.prune(senders, &mut keep)).await;
        }
    }

    /// Called under the bucket lock; the caller must remove an emptied key
    /// before unlocking, so cleanup revisits cannot decrement it twice.
    fn prune(&self, senders: &mut Senders<S>, mut keep: impl FnMut(&S) -> bool) -> bool {
        senders.retain(|sender| keep(sender));
        if senders.is_empty() {
            self.keys.fetch_sub(1, Ordering::Release);
            return false;
        }
        true
    }
}

/// Stable metric identity for a subscription stream.
#[derive(Clone, Copy)]
pub(crate) enum Subscription {
    Accounts,
    Programs,
    Logs,
    Blocks,
    Transactions,
    Failures,
    Snapshots,
    Services,
    Evictions,
    Feed,
}

impl Subscription {
    /// Stable label used by subscription metrics and errors.
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::Accounts => "accounts",
            Self::Programs => "programs",
            Self::Logs => "logs",
            Self::Blocks => "blocks",
            Self::Transactions => "transactions",
            Self::Failures => "failures",
            Self::Snapshots => "snapshots",
            Self::Services => "services",
            Self::Evictions => "evictions",
            Self::Feed => "live",
        }
    }
}

/// Live notification channels owned by keeper.
pub(crate) struct Subscriptions {
    pub(crate) feed: Arc<FeedRegistry>,
    /// Account updates keyed by account pubkey.
    pub(crate) accounts: Multicast<Pubkey, AccountSharedData>,
    /// Program account updates keyed by owner pubkey.
    pub(crate) programs: Multicast<Pubkey, AccountEntry>,
    /// Signature status updates keyed by transaction signature.
    pub(crate) signatures: Signatures,
    /// Log notifications keyed by mentioned program or account pubkey.
    pub(crate) logs: Multicast<Pubkey, Arc<FullTransaction>>,
    /// Newly committed blocks.
    pub(crate) blocks: Multicast<(), Block>,
    /// All committed transactions for the sole stream consumer.
    pub(crate) transactions: Unicast<Arc<FullTransaction>>,
    /// Failed live transactions, shared independently with each diagnostic consumer.
    pub(crate) failures: Multicast<(), Arc<FullTransaction>>,
    /// Accountsdb snapshot archive completions.
    pub(crate) snapshots: Multicast<(), PathBuf>,
    /// Encoded service messages for the sole stream consumer.
    pub(crate) services: Unicast<EncodedMessage>,
}

impl Subscriptions {
    /// Builds subscription channels and starts cleanup for idle keyed entries.
    pub(crate) fn new(shutdown: &mut ShutdownManager) -> Arc<Self> {
        let subscriptions = Arc::new(Self {
            feed: Arc::default(),
            accounts: Multicast::new(64, Subscription::Accounts),
            programs: Multicast::new(64, Subscription::Programs),
            signatures: Default::default(),
            logs: Multicast::new(8, Subscription::Logs),
            blocks: Multicast::new(32, Subscription::Blocks),
            transactions: Unicast::new(Subscription::Transactions),
            failures: Multicast::new(32, Subscription::Failures),
            snapshots: Multicast::new(4, Subscription::Snapshots),
            services: Unicast::new(Subscription::Services),
        });
        let worker = subscriptions.clone();
        shutdown.spawn_async(Service::SubscriptionsCleanup, |shutdown| {
            cleanup(worker, shutdown)
        });
        subscriptions
    }

    /// Captures observers that may need the full execution. Matching log keys
    /// happens later, so a class-level hit alone doesn't copy accounts.
    pub(crate) fn transaction_observers(
        &self,
        execution: &ExecutionRecord,
        succeeded: bool,
    ) -> TransactionObservers<'_> {
        let notify_logs = execution.result.is_ok() && !self.logs.is_empty();
        let notify_failures = !succeeded && !self.failures.is_empty();
        TransactionObservers {
            logs: notify_logs.then_some(&self.logs),
            failures: notify_failures.then_some(&self.failures),
            processed: self.transactions.sender(),
        }
    }

    /// Shares one snapshot across the live feed and keyed observers without
    /// tying their delivery or backpressure together.
    pub(crate) fn publish_accounts(
        &self,
        dirty: &mut [&mut AccountEntry],
        slot: Slot,
        publisher: Option<&Publisher>,
        retain_accounts: bool,
    ) {
        let notify_accounts = !self.accounts.is_empty();
        let notify_programs = !self.programs.is_empty();
        let publisher = publisher.filter(|publisher| publisher.wants_accounts());
        match (notify_accounts || notify_programs, publisher) {
            (false, None) => return,
            (false, Some(publisher)) if !retain_accounts => {
                // No other delivery path needs the snapshot.
                for (key, account) in dirty.iter() {
                    publisher.publish_account(slot, *key, account, || account.clone());
                }
                return;
            }
            _ => {}
        }
        for (key, account) in dirty {
            let mut shared = None;
            let mut snapshot = || shared.get_or_insert_with(|| account.clone()).clone();
            if let Some(publisher) = publisher {
                publisher.publish_account(slot, *key, account, &mut snapshot);
            }
            if notify_accounts {
                self.accounts.send_with(key, &mut snapshot);
            }
            if notify_programs {
                self.programs.send_with(account.owner(), || (*key, snapshot()));
            }
            // A legacy full-transaction observer needs this image too. Keep
            // the snapshot we already took rather than copying it in fanout.
            if retain_accounts && let Some(image) = shared {
                *account = image;
            }
        }
    }

    /// Reclaims abandoned keyed subscriptions without affecting unicast ownership.
    async fn cleanup(&self) {
        self.accounts.cleanup().await;
        self.programs.cleanup().await;
        self.signatures.cleanup().await;
        self.logs.cleanup().await;
        self.failures.cleanup().await;
        self.blocks.cleanup().await;
        self.snapshots.cleanup().await;
    }
}

/// Observers of the full SVM result, unlike the metadata-only transaction feed.
pub(crate) struct TransactionObservers<'a> {
    logs: Option<&'a Multicast<Pubkey, Arc<FullTransaction>>>,
    failures: Option<&'a Multicast<(), Arc<FullTransaction>>>,
    processed: Option<&'a mpsc::UnboundedSender<Arc<FullTransaction>>>,
}

impl TransactionObservers<'_> {
    pub(crate) fn is_empty(&self) -> bool {
        self.logs.is_none() && self.failures.is_none() && self.processed.is_none()
    }

    pub(crate) fn publish(self, mut txn: FullTransaction) {
        // Keep only the routing keys before the lazy payload takes ownership
        // of the transaction. Cloning the view would also copy its parsed frame.
        let logs = self.logs.map(|logs| {
            let keys = SmallVec::<[Pubkey; 8]>::from_slice(txn.transaction.static_account_keys());
            (logs, keys)
        });
        let payload = LazyCell::new(|| {
            // Queued accounts must outlive the executor's borrowed views.
            if let Ok(execution) = &mut txn.execution.result {
                for (_, account) in &mut execution.loaded_transaction.accounts {
                    if matches!(account.cow(), CoWAccount::Borrowed(_)) {
                        *account = account.clone();
                    }
                }
            }
            Arc::new(txn)
        });
        if let Some((logs, keys)) = logs {
            for key in keys {
                logs.send_with(&key, || Arc::clone(&payload));
            }
        }
        if let Some(failures) = self.failures {
            failures.send_with(&(), || Arc::clone(&payload));
        }
        if let Some(processed) = self.processed {
            let _ = processed.send(Arc::clone(&payload));
        }
    }
}

/// One process-lifetime unbounded receiver; producers never wait for consumption.
pub(crate) struct Unicast<V> {
    /// Set once; receiver closure never permits re-registration.
    sender: OnceLock<mpsc::UnboundedSender<V>>,
    /// Stream identity for registration errors.
    subscription: Subscription,
}

impl<V> Unicast<V> {
    /// Configures the stream without allocating a channel.
    pub(crate) const fn new(subscription: Subscription) -> Self {
        Self {
            sender: OnceLock::new(),
            subscription,
        }
    }

    /// Creates the process-lifetime receiver, rejecting every later subscriber.
    pub(crate) fn subscribe(&self) -> Result<mpsc::UnboundedReceiver<V>> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.sender
            .set(tx)
            .map_err(|_| KeeperError::SubscriptionRegistered(self.subscription.label()))?;
        Ok(rx)
    }

    /// Returns the sender only while its registered receiver is open.
    pub(crate) fn sender(&self) -> Option<&mpsc::UnboundedSender<V>> {
        self.sender.get().filter(|sender| !sender.is_closed())
    }

    /// Prepares and sends a value without waiting for consumption.
    ///
    /// Skips preparation if no sender exists or it is observed closed.
    /// The receiver may close after this check.
    pub(crate) fn send(&self, prepare: impl FnOnce() -> V) {
        if let Some(sender) = self.sender() {
            let _ = sender.send(prepare());
        }
    }
}

/// Persistent per-key fanout over one bounded queue per receiver.
#[derive(Deref)]
pub(crate) struct Multicast<K, V> {
    /// Per-key receivers sharing the empty-path check.
    #[deref]
    senders: Subscribers<K, mpsc::Sender<V>>,
    /// Per-receiver queue bound; overflow disconnects that receiver.
    capacity: usize,
    /// Stream identity for slow-consumer metrics.
    subscription: Subscription,
}

impl<K: Eq + Hash, V> Multicast<K, V> {
    /// Configures queue bounds without registering receivers.
    pub(crate) fn new(capacity: usize, subscription: Subscription) -> Self {
        Self {
            senders: Default::default(),
            capacity,
            subscription,
        }
    }

    /// Adds a receiver for `key` with its own bounded queue.
    pub(crate) async fn subscribe(&self, key: K) -> mpsc::Receiver<V> {
        let (tx, rx) = mpsc::channel(self.capacity);
        self.insert(key, tx).await;
        rx
    }

    /// Drops closed receivers while preserving every live queue.
    async fn cleanup(&self) {
        self.senders.retain_all(|sender| !sender.is_closed()).await;
    }

    /// Fans out without blocking, disconnecting receivers whose queues are full.
    pub(crate) fn send(&self, key: &K, value: &V)
    where
        V: Clone,
    {
        self.send_with(key, || value.clone());
    }

    /// Prepares each delivery under the key's fanout lock, preserving ordering
    /// without a separate presence lookup. Only receivers with space prepare an update.
    pub(crate) fn send_with(&self, key: &K, mut prepare: impl FnMut() -> V) {
        self.retain(key, |sender| match sender.try_reserve() {
            Ok(slot) => {
                slot.send(prepare());
                true
            }
            Err(TrySendError::Full(_)) => {
                metrics::slow_consumer_disconnect(self.subscription);
                false
            }
            Err(TrySendError::Closed(_)) => false,
        });
    }
}

/// Terminal execution-result fanout keyed by signature.
pub(crate) type Signatures = Subscribers<Signature, oneshot::Sender<TransactionStatus>>;

impl Signatures {
    /// Registers before the caller checks retained status; publication caches
    /// status before fanout, closing the registration/publication race.
    pub(crate) async fn subscribe(
        &self,
        signature: Signature,
    ) -> oneshot::Receiver<TransactionStatus> {
        let (tx, rx) = oneshot::channel();
        self.insert(signature, tx).await;
        rx
    }

    /// Drops abandoned senders and keys with no remaining observers.
    pub(crate) async fn cleanup(&self) {
        self.retain_all(|sender| !sender.is_closed()).await;
    }

    /// Removes current waiters before delivery, so sending holds no map guard.
    pub(crate) fn send(&self, signature: &Signature, status: &TransactionStatus) {
        if !self.is_empty() {
            self.notify(self.entries.remove_sync(signature), status);
        }
    }

    /// Delivers retained status without blocking an async subscriber on the map.
    pub(crate) async fn send_async(&self, signature: &Signature, status: &TransactionStatus) {
        if !self.is_empty() {
            self.notify(self.entries.remove_async(signature).await, status);
        }
    }

    /// Accounts for a detached key and completes its observers without a map guard.
    fn notify(
        &self,
        entry: Option<(Signature, Senders<oneshot::Sender<TransactionStatus>>)>,
        status: &TransactionStatus,
    ) {
        let Some((_, senders)) = entry else {
            return;
        };
        // A concurrent registration counts its own key; subtract only ours.
        self.keys.fetch_sub(1, Ordering::Release);
        for sender in senders {
            let _ = sender.send(status.clone());
        }
    }
}

/// Drops abandoned multicast senders after their receivers are gone.
async fn cleanup(subscriptions: Arc<Subscriptions>, shutdown: ShutdownHandle) -> ShutdownReason {
    let mut ticker = interval(Duration::from_secs(60));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            _ = shutdown.signalled() => break,
            _ = ticker.tick() => {
                let _timer = metrics::time(Operation::Cleanup);
                subscriptions.cleanup().await;
            }
        }
    }
    subscriptions.feed.shutdown();
    ShutdownReason::Signalled
}
