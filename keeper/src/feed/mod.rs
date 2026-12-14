//! Bounded, live-only publication from Keeper to Aperture.
//!
//! Keeper captures one publisher per commit. Replacing interest swaps that
//! snapshot without rerouting queued events or interrupting other subscribers.
//! Account images are captured before the executor completes and conflicting
//! writes can proceed.

use std::sync::{
    Arc,
    atomic::{AtomicU8, Ordering},
};

use arc_swap::{ArcSwapOption, Guard};
use ledger::schema::{Block, Execution};
use nucleus::Slot;
use parking_lot::Mutex;
use smallvec::SmallVec;
use solana_account::{AccountSharedData, ReadableAccount};
use solana_pubkey::Pubkey;
use solana_sdk_ids::sysvar;
use tokio::sync::{
    Notify,
    mpsc::{self, error::TrySendError},
};

use crate::{Result, TransactionView, metrics, subscriptions::Subscription};

mod interest;

use interest::CompiledInterest;

pub use interest::{AccountSelector, Interest, Memcmp, TransactionCandidates, TransactionInterest};

const QUEUE_CAPACITY: usize = 8_192;

/// A live update tagged with the interest table used to select it.
pub struct Event {
    /// Generations can interleave when executors publish concurrently.
    /// Do not route an event to a client revision newer than this generation.
    pub generation: u64,
    /// Owned data from the live commit path.
    pub update: Update,
}

/// One live update. Conflicting writes stay ordered; independent transactions
/// can publish in completion order.
pub enum Update {
    /// An exact committed account image, including a closing write.
    Account {
        /// Execution slot of this write, not the account's external source slot.
        slot: Slot,
        /// Account that changed.
        pubkey: Pubkey,
        /// Always owned; never points into mutable AccountsDB storage.
        image: AccountSharedData,
        /// Matching selector IDs in this event's generation.
        selector_ids: SmallVec<[u64; 1]>,
    },
    /// A standard transaction and its execution metadata (including failures).
    Transaction {
        /// Sanitized transaction sharing the admitted wire bytes without reparsing.
        view: TransactionView,
        /// Metadata shared with the ledger before retention limits are applied.
        execution: Arc<Execution>,
    },
    /// The existing slot marker, after that slot's live updates.
    SlotClosed(Block),
}

/// Registration, interest, or terminal receiver error.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum Error {
    /// Only one adapter can receive the feed.
    #[error("feed already registered")]
    AlreadyRegistered,
    /// The feed no longer accepts interest changes.
    #[error("feed is closed")]
    Closed,
    /// An account selector cannot be routed by key or owner.
    #[error("account selector {0} requires an account key or owner")]
    UnkeyedSelector(u64),
    /// Continuity was lost; an unread suffix has been discarded.
    #[error("feed queue overflowed")]
    Overflow,
}

/// The sole receiver and interest writer for one registration. Dropping it
/// discards unread events and releases registration for a new live-only feed.
pub struct Feed {
    registry: Arc<FeedRegistry>,
    queue: Arc<Queue>,
    rx: Option<mpsc::Receiver<Event>>,
    generation: u64,
}

impl Feed {
    /// Atomically replaces all interest and returns its new generation.
    ///
    /// In-flight commits may still enqueue events tagged with an older generation.
    /// Keep selector IDs stable for subscriptions that survive the replacement;
    /// validate new client revisions against the generation on each event.
    /// Invalid interest leaves the previous matcher in place.
    pub fn replace_interest(&mut self, interest: Interest) -> Result<u64> {
        let interest = CompiledInterest::compile(interest)?;
        let _registration = self.registry.registration.lock();
        if !self.queue.is_open() {
            return Err(Error::Closed.into());
        }
        self.generation += 1;
        // An idle feed still owns its registration, but commits skip it.
        let publisher = (!interest.is_empty()).then(|| {
            Arc::new(Publisher {
                queue: self.queue.clone(),
                generation: self.generation,
                interest,
            })
        });
        self.registry.publisher.store(publisher);
        Ok(self.generation)
    }

    /// Receives the next event, freeing a slot in the queue.
    ///
    /// Shutdown drains the queue and then returns `None`. Overflow discards the
    /// unread tail and reports [`Error::Overflow`] once, then returns `None`.
    ///
    /// Cancel-safe: an adapter can select on this call while waiting for new interest.
    pub async fn recv(&mut self) -> Result<Option<Event>> {
        let Some(rx) = &mut self.rx else {
            return Ok(None);
        };
        let end = loop {
            match self.queue.state.load(Ordering::Acquire) {
                OVERFLOWED => break Err(Error::Overflow.into()),
                SHUTDOWN => rx.close(),
                _ => {}
            }
            let event = tokio::select! {
                biased;
                _ = self.queue.terminal.notified() => continue,
                event = rx.recv() => event,
            };
            // Overflow can race a dequeue; never expose queued data after
            // observing continuity loss.
            if self.queue.state.load(Ordering::Acquire) == OVERFLOWED {
                continue;
            }
            if event.is_some() {
                return Ok(event);
            }
            break Ok(None);
        };
        // This handle still owns the registration. Only shutdown can race
        // this cleanup, and it also clears the publisher.
        self.registry.publisher.store(None);
        self.rx = None;
        end
    }
}

impl Drop for Feed {
    fn drop(&mut self) {
        // No reader is left to wake or drain. Close the channel before
        // allowing a replacement registration; in-flight producers can finish.
        self.rx = None;
        let mut registration = self.registry.registration.lock();
        if matches!(*registration, Registration::Occupied(_)) {
            self.registry.publisher.store(None);
            *registration = Registration::Vacant;
        }
    }
}

#[derive(Default)]
enum Registration {
    #[default]
    Vacant,
    Occupied(Arc<Queue>),
    Shutdown,
}

/// Holds one registration across interest replacements. Execution only loads
/// the current publisher, without taking the registration lock.
#[derive(Default)]
pub(crate) struct FeedRegistry {
    registration: Mutex<Registration>,
    publisher: ArcSwapOption<Publisher>,
}

impl FeedRegistry {
    pub(crate) fn open(self: &Arc<Self>) -> Result<Feed> {
        let mut registration = self.registration.lock();
        match &*registration {
            Registration::Vacant => {}
            Registration::Occupied(_) => return Err(Error::AlreadyRegistered.into()),
            Registration::Shutdown => return Err(Error::Closed.into()),
        }
        let (tx, rx) = mpsc::channel(QUEUE_CAPACITY);
        let queue = Arc::new(Queue {
            tx,
            state: AtomicU8::new(OPEN),
            terminal: Notify::new(),
        });
        *registration = Registration::Occupied(queue.clone());
        Ok(Feed {
            registry: self.clone(),
            queue,
            rx: Some(rx),
            generation: 0,
        })
    }

    pub(crate) fn publisher(&self) -> Guard<Option<Arc<Publisher>>> {
        self.publisher.load()
    }

    /// Closes the feed and prevents registration after Keeper shutdown.
    pub(crate) fn shutdown(&self) {
        let mut registration = self.registration.lock();
        let Registration::Occupied(queue) =
            std::mem::replace(&mut *registration, Registration::Shutdown)
        else {
            return;
        };
        self.publisher.store(None);
        // Record closure before another interest update can acquire the lock.
        // Notify after unlocking: the reader's waker may run synchronously.
        let stopped = queue.mark_stopped(SHUTDOWN);
        drop(registration);
        if stopped {
            queue.terminal.notify_one();
        }
    }
}

/// A generation's immutable matcher and its shared delivery queue.
pub(crate) struct Publisher {
    queue: Arc<Queue>,
    generation: u64,
    interest: CompiledInterest,
}

impl Publisher {
    pub(crate) fn wants_accounts(&self) -> bool {
        !self.interest.accounts.is_empty() && self.queue.is_open()
    }

    /// Checks the coarse gate before the ledger projection takes shared ownership.
    pub(crate) fn wants_transaction(&self, view: &TransactionView, succeeded: bool) -> bool {
        let Some(candidates) = self.interest.transactions.candidates(succeeded) else {
            return false;
        };
        self.queue.is_open() && candidates.matches(view)
    }

    /// Routes the committed image while it is still borrowed, taking a snapshot
    /// only when a selector matches.
    pub(crate) fn publish_account(
        &self,
        slot: Slot,
        pubkey: Pubkey,
        image: &AccountSharedData,
        snapshot: impl FnOnce() -> AccountSharedData,
    ) {
        let selector_ids = self.interest.accounts.matching_ids(&pubkey, image);
        if selector_ids.is_empty() {
            return;
        }
        // The instructions sysvar is not a stored write. Other sysvars are not
        // part of the feed even when a transaction changes them.
        let is_sysvar = sysvar::instructions::check_id(&pubkey) || sysvar::check_id(image.owner());
        if is_sysvar {
            return;
        }

        self.enqueue(Update::Account {
            slot,
            pubkey,
            image: snapshot(),
            selector_ids,
        });
    }

    pub(crate) fn publish_transaction(&self, view: TransactionView, execution: Arc<Execution>) {
        self.enqueue(Update::Transaction { view, execution });
    }

    pub(crate) fn publish_slot(&self, block: Block) {
        if self.interest.slots {
            self.enqueue(Update::SlotClosed(block));
        }
    }

    fn enqueue(&self, update: Update) {
        self.queue.send(Event {
            generation: self.generation,
            update,
        });
    }
}

const OPEN: u8 = 0;
const OVERFLOWED: u8 = 1;
const SHUTDOWN: u8 = 2;

/// Shared by all generations of one registration, including their in-flight
/// publishers. Replacing interest does not revive a stopped queue.
struct Queue {
    tx: mpsc::Sender<Event>,
    state: AtomicU8,
    /// Wakes the receiver out of band, even when no message slot remains.
    terminal: Notify,
}

impl Queue {
    /// Never waits for the reader. A full queue means continuity was lost.
    fn send(&self, event: Event) {
        if let Err(TrySendError::Full(_)) = self.tx.try_send(event)
            && self.mark_stopped(OVERFLOWED)
        {
            self.terminal.notify_one();
            metrics::slow_consumer_disconnect(Subscription::Feed);
        }
    }

    fn is_open(&self) -> bool {
        self.state.load(Ordering::Acquire) == OPEN
    }

    /// Preserve the first terminal reason. Only the winner wakes the reader.
    fn mark_stopped(&self, reason: u8) -> bool {
        self.state
            .compare_exchange(OPEN, reason, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }
}
