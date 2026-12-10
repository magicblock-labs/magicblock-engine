#![doc = include_str!("../README.md")]

use std::{sync::Arc, time::Instant};

use derive_more::Deref;
use keeper::{Keeper, builder::KeeperBuilder, error::KeeperError};
use ledger::schema::{DecodedBlockstoreEntry, blockstore::TransactionDecoder};
use magic_root_program::entrypoint::MagicRootEntrypoint;
use nucleus::{
    runtime::{self, BarrierHandle, BlockInput, SequencerHandle},
    shutdown::{Service, ShutdownManager, ShutdownReason},
};
use processor::{
    SequencerMessage,
    sequencer::{Mode, Sequencer},
};
use solana_compute_budget_program::Entrypoint as ComputeBudget;
use solana_program_runtime::{
    invoke_context::BuiltinFunctionWithContext,
    loaded_programs::{ProgramCache, ProgramCacheEntry},
    solana_sbpf::program::BuiltinFunctionDefinition,
};
use solana_pubkey::Pubkey;
use solana_sdk_ids::{compute_budget, system_program, zk_elgamal_proof_program};
use solana_system_program::system_processor::Entrypoint as SystemProgram;
use solana_zk_elgamal_proof_program::Entrypoint as ZkElGamalProof;
use tracing::{error, info};

mod accessor;
mod error;
mod transaction;

#[cfg(feature = "testkit")]
pub mod testkit;

pub use accessor::{AccountAccessor, TransactionAccessor};
pub use error::{EngineError, ReplayError, Result};
pub use magic_root_interface::PostFinalize;
pub use transaction::{IntoTransactionView, TransactionVerifier, VerifiedTransaction};

/// Top-level engine handle: owns the durable state and the sequencer submission
/// channels.
#[derive(Deref, Clone)]
pub struct Engine {
    /// Durable engine state (accountsdb + ledger), shared across components.
    #[deref]
    state: Arc<Keeper>,
    /// Submission handle into the sequencer's execution and simulation channels.
    sequencer: SequencerHandle,
}

impl Engine {
    /// Opens and recovers storage, then starts an internally paced engine.
    pub async fn new(builder: KeeperBuilder, shutdown: &mut ShutdownManager) -> Result<Self> {
        Self::start(builder, Mode::Internal, shutdown).await
    }

    /// Opens and recovers storage without starting a block timer.
    pub async fn new_external(
        builder: KeeperBuilder,
        shutdown: &mut ShutdownManager,
    ) -> Result<ExternalEngine> {
        Self::start(builder, Mode::External, shutdown).await.map(ExternalEngine)
    }

    async fn start(
        mut builder: KeeperBuilder,
        mode: Mode,
        shutdown: &mut ShutdownManager,
    ) -> Result<Self> {
        let cache = Arc::new(ProgramCache::default());
        let cpus = (num_cpus::get().saturating_sub(2)).max(2);

        let builtins: [(_, BuiltinFunctionWithContext); _] = [
            (
                magic_root_interface::ID,
                (MagicRootEntrypoint::vm, MagicRootEntrypoint::codegen),
            ),
            (
                system_program::ID,
                (SystemProgram::vm, SystemProgram::codegen),
            ),
            (
                compute_budget::ID,
                (ComputeBudget::vm, ComputeBudget::codegen),
            ),
            (
                zk_elgamal_proof_program::ID,
                (ZkElGamalProof::vm, ZkElGamalProof::codegen),
            ),
        ];
        builder.builtins.extend(builtins);

        for (&id, builtin) in &builder.builtins {
            let entry = ProgramCacheEntry::new_builtin(*builtin);
            cache.assign_program(id, entry.into());
        }
        let rent = builder.rent.clone();
        let state = Arc::new(builder.build(shutdown).await?);
        Self::try_replay(&state, &cache, cpus).await?;
        if mode == Mode::Internal {
            state.reset(rent)?;
        }
        let (service, sequencer) = Sequencer::new(cpus / 2, state.clone(), cache, shutdown, mode)?;
        service.spawn()?;
        let engine = Self { state, sequencer };
        info!(authority = %engine.authority(), cpus, "engine started");
        Ok(engine)
    }

    /// Waits for exclusive account-mutation ownership. An idle accessor releases
    /// it on drop; a submitted mutation owns it independently of its waiter.
    /// The accessor reports presence observed after acquisition.
    pub async fn account(&self, pubkey: Pubkey) -> Result<AccountAccessor<'_>> {
        let lease = self.accounts().lock(pubkey).await?;
        Ok(AccountAccessor {
            engine: self,
            lease,
            expected: None,
        })
    }

    /// Returns exclusive accessors for accounts that remain absent after locking.
    ///
    /// A single loader scans the requested keys before any lock wait. Accounts
    /// found present are promoted in the recency cache. Missing keys are
    /// deduplicated and locked in pubkey order so overlapping scans cannot
    /// deadlock each other. Presence is checked again under each lease;
    /// callers must still avoid acquiring these keys recursively.
    pub async fn missing_accounts(&self, pubkeys: &[Pubkey]) -> Result<Vec<AccountAccessor<'_>>> {
        let mut missing = {
            let accounts = self.accounts();
            let loader = accounts.loader();
            let mut missing = Vec::new();
            for &pubkey in pubkeys {
                if loader.contains(&pubkey).map_err(KeeperError::from)? {
                    accounts.touch(&pubkey);
                } else {
                    missing.push(pubkey);
                }
            }
            missing
        };
        missing.sort_unstable();
        missing.dedup();

        let mut accessors = Vec::with_capacity(missing.len());
        for pubkey in missing {
            let accessor = self.account(pubkey).await?;
            if accessor.exists() {
                self.accounts().touch(&pubkey);
            } else {
                accessors.push(accessor);
            }
        }
        Ok(accessors)
    }

    /// Returns an accessor for signing and submitting transactions.
    ///
    /// Signature verification is deferred to execution submission; simulation
    /// does not verify transaction signatures.
    pub fn transaction<T>(&self, transaction: T) -> Result<TransactionAccessor<'_>>
    where
        T: IntoTransactionView,
    {
        Ok(TransactionAccessor {
            engine: self,
            transaction: transaction.compose(self)?,
            verify: true,
        })
    }

    /// Returns an authority-bound verifier for replicated transaction batches.
    pub fn verifier(&self) -> TransactionVerifier {
        TransactionVerifier::new(self.authority())
    }

    /// Drains execution and simulation, keeping both paused until the handle is dropped.
    pub async fn barrier(&self) -> Result<BarrierHandle> {
        let (controller, guard) = runtime::barrier();
        self.sequencer.send(SequencerMessage::Barrier(guard)).await?;
        controller.acknowledged.await?;
        Ok(controller.released)
    }

    /// Applies one retained ledger entry through the engine's ordered paths.
    ///
    /// Seals, checkpoints, and resets quiesce execution before touching shared state;
    /// a reconstructed state whose checksum differs returns
    /// [`ReplayError::StateMismatch`].
    /// Entries come from trusted local storage and are never appended again.
    async fn apply_replay_entry(&self, entry: DecodedBlockstoreEntry) -> Result<()> {
        match entry {
            DecodedBlockstoreEntry::Transaction(txn) => {
                TransactionAccessor::replay(self, txn)?.schedule().await?;
            }
            DecodedBlockstoreEntry::Block(block) => {
                let block = BlockInput::Replay(block);
                let msg = SequencerMessage::Block { block, tx: None };
                self.sequencer.send(msg).await?;
            }
            DecodedBlockstoreEntry::Superblock(expected) => {
                let _guard = self.barrier().await?;
                let previous = self.superblocks().sealed().id;
                self.accounts().set_superblock(expected.id);
                self.sync(false)?;
                let observed = self.superblocks().sealed();
                if observed != *expected {
                    error!(?observed, ?expected, "state mismatch; aborting replay");
                    self.accounts().set_superblock(previous);
                    self.sync(false)?;
                    Err(ReplayError::StateMismatch)?;
                }
            }
            DecodedBlockstoreEntry::Reset(reset) => {
                let _guard = self.barrier().await?;
                self.apply_reset(&reset.payload)?;
            }
            DecodedBlockstoreEntry::Checkpoint(expected) => {
                let _guard = self.barrier().await?;
                // SAFETY: the barrier excludes account writes and metadata updates.
                let observed =
                    unsafe { self.accounts().compute_checksum() }.map_err(KeeperError::from)?;
                if observed != expected.payload.0 {
                    error!(observed, ?expected, "checkpoint mismatch; aborting replay");
                    return Err(ReplayError::StateMismatch.into());
                }
            }
        };
        Ok(())
    }

    /// Rebuilds state through a temporary replay sequencer when accountsdb trails
    /// the retained ledger, then stops every temporary service before returning.
    async fn try_replay(state: &Arc<Keeper>, cache: &Arc<ProgramCache>, cpus: usize) -> Result<()> {
        let timer = Instant::now();
        let Some(mut replayer) = state.replay().await? else {
            return Ok(());
        };
        let mut shutdown = ShutdownManager::default();
        let mut sh = shutdown.handle(Service::LedgerReplayer);
        let (service, sequencer) = Sequencer::new(
            cpus,
            state.clone(),
            cache.clone(),
            &mut shutdown,
            Mode::Replay,
        )?;
        service.spawn()?;
        let engine = Self { state: state.clone(), sequencer };
        // Expand at consumption so queued entries retain their stored size.
        let mut decoder = TransactionDecoder::default();
        while let Some(entry) = replayer.rx.recv().await {
            let entry = decoder.decode_entry(entry).map_err(ReplayError::from)?;
            engine.apply_replay_entry(entry).await?;
        }
        replayer
            .response
            .recv_timeout()
            .await
            .map_err(ReplayError::from)?
            .map_err(ReplayError::from)?;

        drop(engine.barrier().await?);
        engine.sync(false)?;
        let accountsdb = state.accounts().transactions();
        let ledger = state.ledger().transactions();
        if accountsdb != ledger {
            error!(
                accountsdb,
                ledger, "transaction count mismatch; aborting replay"
            );
            Err(ReplayError::StateMismatch)?;
        }

        let slot = state.blocks().latest().slot;
        info!(slot, duration = ?timer.elapsed(), "ledger replay complete");
        sh.terminate(ShutdownReason::Signalled);
        shutdown.terminate().await;
        Ok(())
    }
}

/// An engine whose block boundaries are supplied by the caller.
#[derive(Clone, Deref)]
pub struct ExternalEngine(Engine);

impl ExternalEngine {
    /// Applies an externally paced boundary in the transaction queue's order.
    ///
    /// The caller must authenticate replay records before submitting them.
    /// Completion confirms application, not durable synchronization.
    pub async fn submit_block(&self, block: BlockInput) -> Result<()> {
        let (submitted, finished) = oneshot::channel();
        self.0
            .sequencer
            .send(SequencerMessage::Block { block, tx: Some(submitted) })
            .await?;
        finished.await?;
        Ok(())
    }
}
