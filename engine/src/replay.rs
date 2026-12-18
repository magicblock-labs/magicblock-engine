//! Restores accounts from trusted local history before live execution starts.

use std::{sync::Arc, time::Instant};

use keeper::{Keeper, error::KeeperError};
use ledger::{
    request::ReplayHandle,
    schema::{DecodedBlockstoreEntry, blockstore::TransactionDecoder},
};
use nucleus::{
    runtime::BlockInput,
    shutdown::{Service, ShutdownManager, ShutdownReason},
};
use processor::{
    SequencerMessage,
    sequencer::{Mode, Sequencer},
};
use solana_program_runtime::loaded_programs::ProgramCache;
use tracing::{error, info};

use crate::{Engine, EngineError, ReplayError, Result, TransactionAccessor};

impl Engine {
    /// Replays a lagging AccountsDB before live execution starts.
    pub(super) async fn recover(
        state: &Arc<Keeper>,
        cache: &Arc<ProgramCache>,
        cpus: usize,
    ) -> Result<()> {
        let timer = Instant::now();
        let Some(replay) = state.replay().await? else {
            return Ok(());
        };

        // Replay borrows the live storage but owns only its temporary execution workers.
        let mut shutdown = ShutdownManager::default();
        let result =
            Self::replay_ledger(state.clone(), cache.clone(), cpus, &mut shutdown, replay).await;
        let stopped = shutdown.terminate().await;
        // A closed sequencer queue only tells the replay caller that a worker failed.
        match (result, stopped) {
            (Ok(()), ShutdownReason::Signalled) => {}
            (Ok(()) | Err(EngineError::ServiceUnavailable(_)), ShutdownReason::Error(error)) => {
                return Err(ReplayError::Worker(error).into());
            }
            (Err(error), _) => return Err(error),
            (Ok(()), _) => return Err(Service::Sequencer.into()),
        }

        let slot = state.blocks().latest().slot;
        info!(slot, duration = ?timer.elapsed(), "ledger replay complete");
        Ok(())
    }

    async fn replay_ledger(
        state: Arc<Keeper>,
        cache: Arc<ProgramCache>,
        cpus: usize,
        shutdown: &mut ShutdownManager,
        ReplayHandle { mut rx, response }: ReplayHandle,
    ) -> Result<()> {
        let (service, sequencer) =
            Sequencer::new(cpus, state.clone(), cache, shutdown, Mode::Replay)?;
        service.spawn(shutdown)?;
        let engine = Self { state, sequencer };

        // Decode at consumption so queued entries retain their compressed size.
        let mut decoder = TransactionDecoder::default();
        while let Some(entry) = rx.recv().await {
            let entry = decoder.decode_entry(entry).map_err(ReplayError::from)?;
            engine.apply_replay_entry(entry).await?;
        }
        // A closed stream alone doesn't tell us whether the reader reached the ledger tip.
        let read_result = response.recv_timeout().await.map_err(ReplayError::from)?;
        read_result.map_err(ReplayError::from)?;

        let _guard = engine.barrier().await?;
        let accountsdb = engine.accounts().transactions();
        let ledger = engine.ledger().transactions();
        if accountsdb != ledger {
            error!(
                accountsdb,
                ledger, "transaction count mismatch; aborting replay"
            );
            return Err(ReplayError::StateMismatch.into());
        }
        engine.sync().await?;
        Ok(())
    }

    /// Applies trusted local history without appending it again. Metadata changes
    /// hold a barrier so they see all preceding work and no later work.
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
                let accounts = self.accounts();
                let previous_id = accounts.superblock();
                accounts.set_superblock(expected.id);
                // Only the final sync publishes a checksum for startup to trust.
                // SAFETY: the barrier excludes account writes and metadata updates.
                let checksum = unsafe { accounts.compute_checksum() }.map_err(KeeperError::from)?;
                let transactions = accounts.transactions();
                if checksum != expected.checksum || transactions != expected.transactions {
                    accounts.set_superblock(previous_id);
                    error!(
                        checksum,
                        transactions,
                        ?expected,
                        "state mismatch; aborting replay"
                    );
                    return Err(ReplayError::StateMismatch.into());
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
        }
        Ok(())
    }
}
