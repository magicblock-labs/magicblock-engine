//! Transaction sequencer: preserves input order for account conflicts and fans
//! dependency-free transactions out to a pool of executors.

use std::{future::pending, sync::Arc, thread, time::Duration};

use blake3::Hasher;
use keeper::Keeper;
use nucleus::{
    Slot,
    ledger::{Block, Signed},
    runtime::{
        self, BarrierGuard, BlockInput, ExecutionRequest, SequencerHandle, SimulatorMessage,
    },
    shutdown::{Service, ShutdownHandle, ShutdownManager, ShutdownReason},
    unix_time,
};
use solana_hash::Hash;
use solana_program_runtime::loaded_programs::ProgramCache;
use solana_signature::Signature;
use tokio::{
    runtime::Builder,
    sync::mpsc,
    task,
    time::{self, Interval, MissedTickBehavior},
};
use tracing::{debug, error, info};

use crate::{
    ProcessorError, Result, SequencerMessage,
    executor::{ExecutorEvent, TransactionExecutor},
    metrics::{self, FailureKind, Operation},
    simulator::TransactionSimulator,
};

use self::{
    order::OrderingTable,
    pool::{Executors, MAX_EXECUTORS},
};

mod order;
mod pool;

#[cfg(test)]
mod tests;

/// Maximum pending transactions per executor before applying backpressure.
const MAX_PENDING_EXECUTOR_TXNS: usize = 16;

/// Stable index of a transaction node within one drain epoch.
pub(crate) type Ticket = usize;

/// Dependency-free transaction handed from the ordering DAG to an executor.
pub(crate) struct ReadyTransaction {
    /// Stable node index returned by the executor on completion.
    pub(crate) ticket: Ticket,
    /// Transaction whose predecessor count reached zero.
    pub(crate) request: ExecutionRequest,
}

/// How the sequencer advances blocks and whether it writes live history.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Produce blocks on a local interval.
    Internal,
    /// Receive boundaries in the same queue as transactions.
    External,
    /// Reapply retained ledger entries without writing new history.
    Replay,
}

struct SequencerInput {
    requests: mpsc::Receiver<SequencerMessage>,
    mode: Mode,
}

enum Pacer {
    Internal(Interval),
    External,
}

impl Pacer {
    fn new(mode: Mode, period: Duration) -> Self {
        match mode {
            Mode::Internal => {
                let mut ticker = time::interval_at(time::Instant::now() + period, period);
                ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
                Self::Internal(ticker)
            }
            Mode::External | Mode::Replay => Self::External,
        }
    }

    async fn tick(&mut self) {
        match self {
            Self::Internal(ticker) => {
                ticker.tick().await;
            }
            Self::External => pending().await,
        }
    }
}

/// Schedules inbound transactions onto executors, ordering per-account
/// dependencies and finalizing block boundaries.
pub struct Sequencer {
    /// Durable engine state used for appends and account/block lookups.
    state: Arc<Keeper>,
    /// Shared compiled programs, invalidated at feature boundaries.
    cache: Arc<ProgramCache>,
    /// Block-local dependency graph preserving input order for account conflicts.
    ordering: OrderingTable,
    input: SequencerInput,
    simulation: mpsc::Sender<SimulatorMessage>,
    /// Hash-chain state for the block currently being sequenced.
    hasher: BlockHasher,
    /// The executor pool and its availability bookkeeping.
    executors: Executors,
    shutdown: ShutdownHandle,
    /// The previous seal must rotate the ledger before the next snapshot.
    sealed: Option<oneshot::Receiver<()>>,
}

impl Sequencer {
    /// Spawns the executor pool and assembles a sequencer over the given state.
    pub fn new(
        executors: usize,
        state: Arc<Keeper>,
        cache: Arc<ProgramCache>,
        shutdown: &mut ShutdownManager,
        mode: Mode,
    ) -> Result<(Self, SequencerHandle)> {
        cache.invalidate();
        let replay = mode == Mode::Replay;
        let count = executors.clamp(1, MAX_EXECUTORS as usize);
        metrics::init();
        let (event_tx, event_rx) = mpsc::channel(count);
        let mut executors = Vec::with_capacity(count);
        for id in 0..count as u32 {
            let handle = TransactionExecutor::spawn(
                id,
                state.clone(),
                cache.clone(),
                shutdown,
                event_tx.clone(),
                replay,
            )?;
            executors.push(handle);
        }

        let hasher = BlockHasher::new(state.blockhash());

        let (execution, requests) = mpsc::channel(1024);
        let simulation = TransactionSimulator::spawn(state.clone(), cache.clone(), shutdown)?;
        let shutdown = shutdown.handle(Service::Sequencer);

        let sequencer = Self {
            state,
            cache,
            simulation: simulation.clone(),
            ordering: Default::default(),
            executors: Executors::new(executors, event_rx),
            input: SequencerInput { requests, mode },
            hasher,
            shutdown,
            sealed: None,
        };
        let handle = SequencerHandle { execution, simulation };
        info!(executors = count, replay, "sequencer started");
        Ok((sequencer, handle))
    }

    /// Moves the sequencer onto its own thread with a current-thread runtime.
    pub fn spawn(self) -> Result<()> {
        let runtime = Builder::new_current_thread().enable_time().build()?;
        thread::Builder::new()
            .name("transaction-sequencer".into())
            .spawn(move || runtime.block_on(task::unconstrained(self.run())))?;
        Ok(())
    }

    async fn run(mut self) {
        let mode = self.input.mode;
        let internal = mode == Mode::Internal;
        let result = match self.process().await {
            Ok(()) if internal => self.close_slot().await,
            Ok(()) => self.drain().await,
            Err(error) => Err(error),
        };

        drop(self.input);
        self.executors.join();
        // Startup replay only borrows the storage that live execution will use.
        let result = if mode != Mode::Replay {
            // Flush records already produced even if execution failed.
            result.and(self.state.shutdown(!internal).map_err(Into::into))
        } else {
            result
        };
        // Release engine storage before reporting completion.
        drop(self.state);
        let reason = match result {
            Ok(()) => ShutdownReason::Signalled,
            Err(error) => {
                error!(?error, "sequencer failed, terminating");
                ShutdownReason::Error(Box::new(error))
            }
        };
        self.shutdown.terminate(reason);
    }

    async fn process(&mut self) -> Result<()> {
        let mut pacer = Pacer::new(self.input.mode, self.state.blockstore_params().blocktime);
        let mut draining = false;
        loop {
            tokio::select! {
                biased;

                _ = self.shutdown.signalled(), if !draining => {
                    self.input.requests.close();
                    draining = true;
                    continue;
                }
                Some(event) = self.executors.events.recv() => self.handle_event(event),
                _ = pacer.tick(), if !draining => self.close_slot().await,
                msg = self.input.requests.recv(), if self.accepting() => {
                    let Some(msg) = msg else { return Ok(()) };
                    match msg {
                        SequencerMessage::Transaction(txn) => self.schedule(txn).await,
                        SequencerMessage::Block { block, tx } => {
                            self.finalize(block).await?;
                            if let Some(submitted) = tx {
                                let _ = submitted.send(());
                            }
                            Ok(())
                        }
                        SequencerMessage::Barrier(guard) => self.barrier(guard).await,
                    }
                }
            }?;
        }
    }

    async fn close_slot(&mut self) -> Result<()> {
        let slot = self.state.blocks().current_slot();
        let block = Block::new(slot, unix_time().as_secs() as i64);
        self.finalize(BlockInput::Production(block)).await
    }

    /// Registers a transaction in input order and dispatches all ready work.
    async fn schedule(&mut self, request: ExecutionRequest) -> Result<()> {
        if self.input.mode != Mode::Replay
            && let Err(error) = self.state.transactions().append(&request.transaction).await?
        {
            metrics::failed_transaction(FailureKind::SequencerDrop);
            if let Some(response) = request.response {
                let _ = response.send(Err(error));
            }
            return Ok(());
        }
        self.hasher.update(&request.transaction.signatures()[0]);
        if self.ordering.register(request) {
            metrics::ordering_dependency();
            metrics::blocked_transaction();
        }
        self.dispatch_ready()
    }

    /// Applies an executor event or fail-stops without releasing failed work.
    fn handle_event(&mut self, event: ExecutorEvent) -> Result<()> {
        let (id, ticket) = match event {
            ExecutorEvent::Completed { id, ticket } => (id, ticket),
            ExecutorEvent::Failed { id } => {
                return Err(Service::TransactionExecutor(id).into());
            }
        };

        self.executors.release(id);
        let released = self.ordering.complete(ticket);
        if released != 0 {
            metrics::unblocked_transactions(released);
        }
        self.dispatch_ready()
    }

    /// Whether another inbound message fits within the pending-work bound.
    fn accepting(&self) -> bool {
        self.ordering.len() < MAX_PENDING_EXECUTOR_TXNS * self.executors.capacity()
    }

    /// Fills all available executors from the dependency-ready queue.
    fn dispatch_ready(&mut self) -> Result<()> {
        while let Some(id) = self.executors.available() {
            let Some(transaction) = self.ordering.take_ready() else {
                break;
            };
            self.executors.dispatch(id, transaction)?;
        }
        Ok(())
    }

    /// Drains execution and simulation before acknowledging the boundary, then
    /// holds both services until the controller releases it.
    async fn barrier(&mut self, guard: BarrierGuard) -> Result<()> {
        self.drain().await?;
        let (simulation, barrier) = runtime::barrier();
        self.simulation
            .send(SimulatorMessage::Barrier(barrier))
            .await
            .map_err(|_| Service::TransactionSimulator)?;
        simulation.acknowledged.await.map_err(|_| Service::TransactionSimulator)?;
        let features = self.state.features();
        info!("sequencer is halting operation");
        let _ = guard.acknowledged.send(());
        let _ = guard.released.await;
        info!("sequencer is resuming operation");
        if !Arc::ptr_eq(&features, &self.state.features()) {
            self.cache.invalidate();
        }
        drop(simulation.released);
        Ok(())
    }

    /// Finishes all accepted work, including blocked transactions released by
    /// predecessor completions, then resets the dependency graph.
    async fn drain(&mut self) -> Result<()> {
        let _timer = metrics::time(Operation::BarrierDrain);
        self.dispatch_ready()?;
        while !self.ordering.is_empty() {
            let Some(event) = self.executors.events.recv().await else {
                debug!("executor pool closed during drain");
                return Err(ProcessorError::Internal(
                    "executor pool closed with pending dependencies".into(),
                ));
            };
            self.handle_event(event)?;
        }
        self.ordering.reset();
        Ok(())
    }

    async fn finalize(&mut self, input: BlockInput) -> Result<()> {
        let replay = self.input.mode == Mode::Replay;
        let timer = metrics::time(Operation::FinalizeBlock);
        let (block, payload) = match input {
            BlockInput::Production(payload) => {
                let mut block = payload;
                block.parent = self.hasher.parent;
                block.hash = self.hasher.finalize();
                (Signed::new(block, self.state.signer()), payload)
            }
            BlockInput::Replay(block) => {
                if block.parent != self.hasher.parent || block.hash != self.hasher.finalize() {
                    return Err(ProcessorError::Internal(format!(
                        "replayed block {} doesn't match the local hash chain",
                        block.slot
                    )));
                }
                (block, block.payload)
            }
        };

        // Finish this block before any executor moves to the next block's sysvars.
        self.drain().await?;
        self.executors.transition(block.payload)?;
        self.state.blocks().append(block, replay)?;
        self.hasher.advance(block.hash);
        drop(timer);

        if replay {
            return Ok(());
        }
        self.simulation
            .send(SimulatorMessage::Block(payload))
            .await
            .map_err(|_| Service::TransactionSimulator)?;
        if matches!(input, BlockInput::Production(_)) {
            self.checkpoint_or_seal(payload.slot).await?;
        }
        Ok(())
    }

    async fn checkpoint_or_seal(&mut self, slot: Slot) -> Result<()> {
        let params = self.state.blockstore_params();
        if params.superblock != 0 && slot.is_multiple_of(params.superblock) {
            if let Some(sealed) = self.sealed.take() {
                sealed.await.map_err(|_| Service::LedgerAppender)?;
            }
            self.sealed = Some(self.state.finalize_superblock(None)?);
        } else if params.checkpoint != 0 && slot.is_multiple_of(params.checkpoint) {
            // SAFETY: executors are drained, and the loop has not admitted the next slot.
            unsafe { self.state.checkpoint(None) }?;
        }
        Ok(())
    }
}

/// Rolling state for the locally computed block-hash chain.
struct BlockHasher {
    /// Hasher seeded with `parent` for the block currently being finalized.
    current: Hasher,
    /// Latest committed block hash.
    parent: Hash,
}

impl BlockHasher {
    /// Starts a block hash from the latest committed block hash.
    fn new(parent: Hash) -> Self {
        let mut current = Hasher::new();
        current.update(parent.as_ref());
        Self { current, parent }
    }

    /// Adds an appended transaction's canonical signature to the current block.
    fn update(&mut self, signature: &Signature) {
        self.current.update(signature.as_ref());
    }

    /// Finalizes the current block hash without advancing committed state.
    fn finalize(&self) -> Hash {
        Hash::from(*self.current.finalize().as_bytes())
    }

    /// Advances the chain after the finalized block has committed successfully.
    fn advance(&mut self, hash: Hash) {
        self.parent = hash;
        self.current.reset();
        self.current.update(hash.as_ref());
    }
}
