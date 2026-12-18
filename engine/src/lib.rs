#![doc = include_str!("../README.md")]

use std::sync::Arc;

use derive_more::Deref;
use keeper::{Keeper, builder::KeeperBuilder, error::KeeperError};
use magic_root_program::entrypoint::MagicRootEntrypoint;
use nucleus::{
    runtime::{self, BarrierHandle, BlockInput, SequencerHandle},
    shutdown::ShutdownManager,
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
use tokio::sync::oneshot;
use tracing::info;

mod accessor;
mod error;
mod replay;
mod transaction;

#[cfg(feature = "testkit")]
pub mod testkit;

pub use accessor::{AccountAccessor, TransactionAccessor};
pub use error::{EngineError, ReplayError, Result};
pub use keeper::feed;
pub use magic_root_interface::PostFinalize;
pub use transaction::{IntoTransactionView, TransactionVerifier, VerifiedTransaction};

const BUILTINS: &[(Pubkey, BuiltinFunctionWithContext)] = &[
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

        builder.builtins.extend(BUILTINS.iter().copied());
        for (&id, &builtin) in &builder.builtins {
            let entry = ProgramCacheEntry::new_builtin(builtin);
            cache.assign_program(id, entry.into());
        }

        let rent = builder.rent.clone();
        let state = Arc::new(builder.build(shutdown).await?);
        Self::recover(&state, &cache, cpus).await?;
        if mode == Mode::Internal {
            // Historical transactions must see their recorded settings, not today's config.
            state.reset(rent)?;
        }

        let (service, sequencer) = Sequencer::new(cpus / 2, state.clone(), cache, shutdown, mode)?;
        service.spawn(shutdown)?;
        state.spawn_shutdown(shutdown, mode == Mode::External);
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
