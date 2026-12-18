#![doc = include_str!("../README.md")]

use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering::*},
};

use agave_feature_set::FeatureSet;
use arc_swap::ArcSwap;
use solana_account::{AccountBuilder, AccountMode, AccountSharedData};
use solana_feature_gate_interface::Feature;
use solana_hash::Hash;
use solana_keypair::Keypair;
use solana_pubkey::Pubkey;
use solana_sdk_ids::sysvar;
use tokio::sync::{mpsc, oneshot};
use tracing::{error, info, warn};

use accountsdb::{AccountEntry, AccountsDB};
use ledger::{
    LedgerHandle, Superblock,
    request::{ReadRequest, ReplayHandle, ReplayParams, RequestPayload},
    schema::Event,
};
use nucleus::{
    config::{Authority, BlockstoreParams},
    ledger::{Block, Checkpoint, Reset, Signed, SuperblockSeal},
    shutdown::{Service, ShutdownManager, ShutdownReason, ShutdownSignal},
};
use solana_sysvar::{
    clock::Clock, epoch_schedule::EpochSchedule, rent::Rent, slot_hashes::SysvarId,
};

use crate::{
    accessor::{AccountsAccessor, BlocksAccessor, SuperblockAccessor, TransactionsAccessor},
    archive::Archiver,
    builder::{DEFAULT_FEATURES, SPONSOR_INIT_BALANCE},
    cache::Caches,
    error::{KeeperError, Result},
    metrics::Operation,
    subscriptions::Subscriptions,
};

pub use cache::AccountLease;
/// Re-exported so callers can name what `Keeper::transactions().status()` returns.
pub use ledger::request::TransactionStatus;
pub use nucleus::runtime::{
    ExecutionRecord, FullTransaction, ResolvedTransaction, TransactionView,
};

/// Backpressure bound shared by startup ledger streams.
const LEDGER_STREAM_CAPACITY: usize = 16;

mod accessor;
mod archive;
pub mod builder;
mod cache;
pub mod error;
pub mod feed;
mod metrics;
mod subscriptions;
mod util;

#[cfg(feature = "testkit")]
pub mod testkit;

#[cfg(test)]
mod tests;

/// Owns the durable state and live access helpers for the execution engine.
pub struct Keeper {
    /// Local signer and optional remote authority represented by this engine.
    authority: Authority,
    /// Active feature set governing runtime behavior.
    featureset: ArcSwap<FeatureSet>,
    /// Rent parameters applied during execution.
    rent: AtomicU64,
    /// Local slot-based schedule shared by sysvars and execution.
    epoch_schedule: EpochSchedule,
    blockstore: BlockstoreParams,
    /// Account state store.
    accountsdb: AccountsDB,
    /// Ledger worker handles and append path.
    ledger: LedgerHandle,
    /// Read-side caches shared by accessors.
    caches: Caches,
    /// Subscription fanout maps for live updates.
    subscriptions: Arc<Subscriptions>,
    archiver: Archiver,
}

impl Keeper {
    /// Opens Aperture's sole Engine feed, initially idle and without backfill.
    /// Use [`feed::Feed::replace_interest`] to start delivery.
    pub fn open_feed(&self) -> Result<feed::Feed> {
        self.subscriptions.feed.open()
    }

    /// Returns the account operations namespace.
    pub fn accounts(&self) -> AccountsAccessor<'_> {
        AccountsAccessor { keeper: self }
    }

    /// Returns the transaction operations namespace.
    pub fn transactions(&self) -> TransactionsAccessor<'_> {
        TransactionsAccessor { keeper: self }
    }

    /// Returns the block operations namespace.
    pub fn blocks(&self) -> BlocksAccessor<'_> {
        BlocksAccessor { keeper: self }
    }

    /// Returns the superblock operations namespace.
    pub fn superblocks(&self) -> SuperblockAccessor<'_> {
        SuperblockAccessor { keeper: self }
    }

    /// Returns the configured remote authority, or the local identity when unset.
    pub fn authority(&self) -> Pubkey {
        self.authority.pubkey()
    }

    /// Returns the local signer, which may differ from [`Self::authority`].
    pub fn signer(&self) -> &Keypair {
        &self.authority.local
    }

    /// Returns the latest block hash
    pub fn blockhash(&self) -> Hash {
        self.blocks().latest().hash
    }

    /// Borrows the handle used for direct ledger reads, appends, and
    /// durable-position subscriptions.
    pub fn ledger(&self) -> &LedgerHandle {
        &self.ledger
    }

    /// Streams retained ledger entries after accountsdb's sealed superblock up to
    /// the ledger tip, used to rebuild state after snapshot restoration. Returns
    /// `None` when accountsdb is already current by slot and transaction count.
    pub async fn replay(&self) -> Result<Option<ReplayHandle>> {
        let ledger_slot = self.ledger.tip().unwrap_or_default();
        let accountsdb_slot = self.accountsdb.slot();
        let ledger_txns = self.ledger.transactions();
        let accountsdb_txns = self.accountsdb.transactions();
        if accountsdb_slot >= ledger_slot && accountsdb_txns >= ledger_txns {
            return Ok(None);
        };
        let (tx, rx) = mpsc::channel(LEDGER_STREAM_CAPACITY);
        let params = ReplayParams {
            tx,
            superblock: self.accountsdb.superblock(),
        };
        let (payload, response) = RequestPayload::new(params);
        let handle = ReplayHandle { rx, response };
        self.ledger.reader.send_async(ReadRequest::Replay(payload)).await?;
        warn!(
            accountsdb_slot,
            ledger_slot, accountsdb_txns, ledger_txns, "starting ledger replay"
        );
        Ok(Some(handle))
    }

    /// Captures the current superblock, queues its seal, and starts the export.
    ///
    /// Must run only when account writes and unscoped borrowed views are
    /// quiesced. Accountsdb drains scoped readers during compaction. The returned
    /// signal resolves after the appender durably seals and rotates the ledger.
    /// If the previous export is still running, this waits before starting the next.
    /// An upstream seal must already be authenticated; its payload must match
    /// the snapshot state, and its signature is retained unchanged.
    pub fn finalize_superblock(
        &self,
        expected: Option<Signed<SuperblockSeal>>,
    ) -> Result<oneshot::Receiver<()>> {
        let _timer = metrics::time(Operation::FinalizeSuperblock);
        let head = self.ledger.head();
        // SAFETY: the caller excludes writes and unscoped borrowed views;
        // accountsdb drains scoped readers. Snapshot also publishes the checksum;
        // read/sign/compare it only after that refresh.
        let snapshot = unsafe { self.accountsdb.snapshot(head) }?;
        let payload = self.superblocks().sealed();
        let seal = match expected {
            None => Signed::new(payload, self.signer()),
            Some(seal) if seal.payload == payload => seal,
            Some(expected) => {
                error!(?expected, observed = ?payload, "superblock state mismatch");
                return Err(KeeperError::SealMismatch(expected.payload.id));
            }
        };
        let completion = self.superblocks().append(seal)?;
        let dir = Superblock::init_dir(&self.ledger.directory, head + 1)?;
        self.archiver.start(snapshot, &dir, self.subscriptions.clone())?;
        info!(head, "queued superblock seal");
        Ok(completion)
    }

    /// Samples and enqueues a checksum checkpoint without snapshotting or syncing.
    ///
    /// An upstream record must already be authenticated; its signature is retained.
    ///
    /// # Safety
    /// The caller must exclude account writes and metadata changes through sampling
    /// and append submission, normally by holding the execution barrier.
    pub unsafe fn checkpoint(&self, expected: Option<Signed<Checkpoint>>) -> Result<()> {
        // SAFETY: the caller holds the execution barrier through append submission.
        let observed = Checkpoint(unsafe { self.accountsdb.compute_checksum() }?);
        let checkpoint = match expected {
            None => Signed::new(observed, self.signer()),
            Some(checkpoint) if checkpoint.payload == observed => checkpoint,
            Some(expected) => {
                error!(?expected, ?observed, "checkpoint state mismatch");
                return Err(KeeperError::CheckpointMismatch);
            }
        };
        self.ledger.appender.send(Event::Checkpoint(checkpoint))?;
        Ok(())
    }

    /// Immutable feature selection effective at the current execution boundary.
    pub fn features(&self) -> Arc<FeatureSet> {
        self.featureset.load_full()
    }

    /// Rent effective at the current ordered execution boundary.
    pub fn rent(&self) -> Rent {
        Rent {
            lamports_per_byte: self.rent.load(Acquire),
            ..Default::default()
        }
    }

    /// Returns the configured block and snapshot cadence.
    pub fn blockstore_params(&self) -> BlockstoreParams {
        self.blockstore
    }

    /// Returns the informational epoch schedule derived from local superblock configuration.
    pub fn epoch_schedule(&self) -> &EpochSchedule {
        &self.epoch_schedule
    }

    /// Clock for the slot executing after `block`. Epoch-start timestamps are unsupported.
    pub fn clock(&self, block: Block) -> Clock {
        clock(&self.epoch_schedule, block)
    }

    /// Fences queued ledger writes and indexes before flushing persisted accounts.
    /// Does not save volatile accounts or stop any workers.
    pub async fn sync(&self) -> Result<()> {
        self.superblocks().sync().await?;
        self.accountsdb.flush(true).map_err(Into::into)
    }

    /// Registers final storage synchronization after execution stops. Set `dump`
    /// to save volatile accounts for restart, as followers do. An abort skips this
    /// finalizer because execution may not have joined.
    pub fn spawn_shutdown(self: &Arc<Self>, shutdown: &mut ShutdownManager, dump: bool) {
        let state = self.clone();
        shutdown.spawn_async(Service::Storage, move |shutdown| async move {
            if shutdown.signalled().await == ShutdownSignal::Abort {
                return ShutdownReason::Signalled;
            }
            state.shutdown(dump).await.into()
        });
    }

    async fn shutdown(&self, dump: bool) -> Result<()> {
        let dumped = if dump {
            self.accountsdb.dump(None).map_err(KeeperError::from)
        } else {
            Ok(())
        };
        // Fence the ledger before flushing accounts; the Ledger tier owns stopping it.
        let synced = self.sync().await;
        self.archiver.wait();
        dumped.and(synced)
    }

    /// Appends a startup reset establishing rent and Engine-default features,
    /// discarding chain mirrors, and restoring the sponsor's initial balance.
    ///
    /// Internal runtime accounts and persisted state remain available.
    /// Execution and simulation must be quiesced.
    pub fn reset(&self, rent: Rent) -> Result<()> {
        let reset = Reset {
            slot: self.blocks().current_slot(),
            rent: rent.lamports_per_byte,
            features: DEFAULT_FEATURES.to_vec(),
        };
        self.append_reset(Signed::new(reset, self.signer()))
    }

    /// Appends an authenticated reset before applying it.
    /// Execution and simulation must be quiesced.
    pub fn append_reset(&self, reset: Signed<Reset>) -> Result<()> {
        self.ledger.appender.send(Event::Reset(reset.clone()))?;
        self.apply_reset(&reset.payload)
    }

    /// Restores recorded rent and features and clears mirrored accounts without
    /// appending a reset. Execution and simulation must be quiesced.
    pub fn apply_reset(&self, reset: &Reset) -> Result<()> {
        let mut features = FeatureSet::default();
        for id in &reset.features {
            features.activate(id, 0);
        }
        let previous = self.features();
        let mut accounts = Vec::new();
        for id in previous.active().keys().filter(|id| !features.is_active(id)) {
            let acc = AccountBuilder::default().mode(AccountMode::Closed).build();
            accounts.push((*id, acc));
        }
        for id in features.active().keys().filter(|id| !previous.is_active(id)) {
            accounts.push((*id, feature_account()));
        }
        let rent = Rent {
            lamports_per_byte: reset.rent,
            ..Default::default()
        };
        accounts.push(sysvar_account(&rent));
        self.accountsdb.store(&accounts)?;
        if *previous != features {
            self.featureset.store(Arc::new(features));
        }
        self.rent.store(rent.lamports_per_byte, Release);
        self.accountsdb.reset();
        let authority = self.authority();
        let account = self.accounts().loader().read(&authority, Clone::clone)?;
        if let Some(account) = account {
            let acc = AccountBuilder::from(account).lamports(SPONSOR_INIT_BALANCE);
            self.accounts().store(&[(authority, acc.build())])?;
        }
        info!(slot = reset.slot, "reset volatile state");
        Ok(())
    }
}

/// Shared by startup seeding and live transitions; seals never enter this calculation.
fn clock(schedule: &EpochSchedule, block: Block) -> Clock {
    let slot = block.slot + 1;
    Clock {
        slot,
        epoch: schedule.get_epoch(slot),
        leader_schedule_epoch: schedule.get_leader_schedule_epoch(slot),
        unix_timestamp: block.time,
        // Engine does not track epoch-start timestamps.
        epoch_start_timestamp: 0,
    }
}

/// Synthetic account funding is fixed so restarts and rent changes cannot alter
/// program-visible balances independently on leaders and followers.
#[expect(
    clippy::expect_used,
    reason = "All callers serialize known Engine-generated account state"
)]
fn runtime_account<S: wincode::Serialize<Src = S>>(state: &S, owner: &Pubkey) -> AccountBuilder {
    let data =
        wincode::serialize(state).expect("Engine-generated runtime accounts must be encodable");
    AccountBuilder::default()
        .lamports(Rent::default().minimum_balance(data.len()))
        .data(data)
        .owner(*owner)
        .mode(AccountMode::Runtime)
}

/// Active feature membership is persisted independently of startup defaults.
fn feature_account() -> AccountSharedData {
    runtime_account(
        &Feature { activated_at: Some(0) },
        &solana_feature_gate_interface::ID,
    )
    .build()
}

fn sysvar_account<S: wincode::Serialize<Src = S> + SysvarId>(state: &S) -> AccountEntry {
    (S::id(), runtime_account(state, &sysvar::ID).build())
}
