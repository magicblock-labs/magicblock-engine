//! Shared black-box harness for engine-backed integration suites.
//!
//! Builds a real [`Engine`] over [`keeper::testkit`] directories with internal or
//! externally controlled pacing. Compiled only under the `testkit` feature.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::{ops::Deref, path::PathBuf, sync::Arc, time::Duration};

use keeper::{
    ExecutionRecord,
    builder::KeeperBuilder,
    testkit::{Dirs, SUPERBLOCK, block, keeper_builder, seal_and_archive_with},
};
use nucleus::{
    config::Authority, ledger::BlockstorePosition, runtime::BlockInput, shutdown::ShutdownManager,
};
use solana_account::AccountSharedData;
use solana_keypair::Keypair;
use solana_pubkey::Pubkey;
use solana_transaction::TransactionResult;
use tokio::time;

use crate::{Engine, ExternalEngine, IntoTransactionView};

/// How a test engine receives block boundaries.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Pacing {
    /// Let the engine produce blocks on its timer.
    Internal,
    /// Let the test or replicator supply blocks.
    External,
}

const TIMEOUT: Duration = Duration::from_secs(4);

enum Handle {
    Internal(Engine),
    External(ExternalEngine),
}

/// An engine with test directories and deterministic block controls.
pub struct TestEngine {
    engine: Handle,
    shutdown: ShutdownManager,
    authority: Authority,
    dirs: Dirs,
}

impl Deref for TestEngine {
    type Target = Engine;

    fn deref(&self) -> &Engine {
        match &self.engine {
            Handle::Internal(engine) => engine,
            Handle::External(engine) => engine,
        }
    }
}

impl TestEngine {
    /// Starts the standard test engine on fresh directories.
    pub async fn new() -> Self {
        Self::with(Dirs::default(), Arc::new(Keypair::new())).await
    }

    /// Starts the standard test engine over `dirs` with `authority`.
    pub async fn with(dirs: Dirs, authority: impl Into<Authority>) -> Self {
        Self::try_with(dirs, authority).await.unwrap()
    }

    /// Fallible [`Self::with`], used when startup failure is the assertion.
    pub async fn try_with(dirs: Dirs, authority: impl Into<Authority>) -> crate::Result<Self> {
        let mut builder = keeper_builder(&dirs);
        builder.authority = authority.into();
        Self::try_from_builder(dirs, builder, Pacing::External).await
    }

    /// Starts an engine from a caller-configured keeper builder.
    ///
    /// `dirs` must own the directories referenced by `builder` and outlive the
    /// resulting engine.
    pub async fn from_builder(dirs: Dirs, builder: KeeperBuilder, pacing: Pacing) -> Self {
        Self::try_from_builder(dirs, builder, pacing).await.unwrap()
    }

    async fn try_from_builder(
        dirs: Dirs,
        builder: KeeperBuilder,
        pacing: Pacing,
    ) -> crate::Result<Self> {
        let authority = builder.authority.clone();
        let mut shutdown = ShutdownManager::default();
        let engine = match pacing {
            Pacing::Internal => Handle::Internal(Engine::new(builder, &mut shutdown).await?),
            Pacing::External => {
                Handle::External(Engine::new_external(builder, &mut shutdown).await?)
            }
        };
        Ok(Self {
            engine,
            shutdown,
            authority,
            dirs,
        })
    }

    /// Returns the handle used to submit external block boundaries.
    ///
    /// # Panics
    ///
    /// Panics if the engine is internally paced.
    #[allow(clippy::panic)]
    pub fn external(&self) -> &ExternalEngine {
        match &self.engine {
            Handle::External(engine) => engine,
            Handle::Internal(_) => panic!("engine is internally paced"),
        }
    }

    /// Mutable lifecycle manager used to register or await test services.
    pub fn shutdown(&mut self) -> &mut ShutdownManager {
        &mut self.shutdown
    }

    /// Drains engine work, flushes queued ledger appends, and returns the durable cursor.
    pub async fn sync(&self) -> BlockstorePosition {
        let _barrier = self.barrier().await.unwrap();
        let superblocks = self.superblocks();
        superblocks.sync().await.unwrap();
        superblocks.position()
    }

    /// Full committed account, or `None` when absent/closed.
    pub fn get_account(&self, key: Pubkey) -> Option<AccountSharedData> {
        self.accounts().loader().read(&key, Clone::clone).unwrap()
    }

    /// Executes instructions and returns the committed transaction result.
    pub async fn execute(&self, txn: impl IntoTransactionView) -> TransactionResult<()> {
        self.transaction(txn).unwrap().execute().await.unwrap()
    }

    /// Simulates instructions without committing them or verifying signatures.
    pub async fn simulate(
        &self,
        txn: impl IntoTransactionView,
    ) -> TransactionResult<ExecutionRecord> {
        self.transaction(txn).unwrap().simulate(false).await.unwrap()
    }

    /// Schedules instructions without awaiting commit.
    pub async fn schedule(&self, txn: impl IntoTransactionView) {
        self.transaction(txn).unwrap().schedule().await.unwrap();
    }

    /// Advances `n` block boundaries.
    ///
    /// # Panics
    ///
    /// Panics if the engine is internally paced.
    pub async fn advance(&mut self, n: u64) {
        for _ in 0..n {
            let boundary = BlockInput::Production(block(self.blocks().current_slot()));
            time::timeout(TIMEOUT, self.external().submit_block(boundary))
                .await
                .expect("sequencer applies the block in time")
                .expect("sequencer applies the block");
        }
    }

    /// Seals the next superblock and waits for its archive and durable rotation.
    pub async fn seal_and_archive(&mut self) -> PathBuf {
        let boundary = self.blocks().current_slot().next_multiple_of(SUPERBLOCK);
        let engine = Engine::clone(self);
        seal_and_archive_with(&engine, || async {
            while self.blocks().current_slot() <= boundary {
                self.advance(1).await;
            }
        })
        .await
    }

    /// Stops every service and returns the directories and authority for reopen.
    pub async fn close(self) -> (Dirs, Authority) {
        let Self {
            mut shutdown, dirs, authority, ..
        } = self;
        shutdown.terminate().await;
        (dirs, authority)
    }
}
