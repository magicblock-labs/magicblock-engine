//! Transaction execution coordination.

use std::sync::{
    Arc,
    mpsc::{self, Receiver, SyncSender},
};

use accountsdb::AccountLoader;
use keeper::{ExecutionRecord, FullTransaction, Keeper};
use nucleus::{
    ledger::Block,
    runtime::ExecutionRequest,
    shutdown::{Service, ShutdownManager},
    tls::AUTHORITY,
};
use solana_program_runtime::loaded_programs::ProgramCache;
use solana_svm::transaction_processing_result::TransactionProcessingResultExtensions;
use tokio::sync::mpsc::Sender;

use crate::{
    Result,
    metrics::{self, FailureKind},
    sequencer::{ReadyTransaction, Ticket},
    svm::SvmContext,
};

/// Index identifying an executor within the pool.
pub(crate) type ExecutorId = u32;

/// Work delivered from the sequencer to a transaction executor.
///
/// Keeping transactions inline avoids a heap allocation on every dispatch.
#[allow(clippy::large_enum_variant)]
pub(crate) enum ExecutorMessage {
    /// One dependency-free transaction and its stable sequencer ticket.
    Transaction(ReadyTransaction),
    /// A block boundary advancing the executor's processing environment.
    Block(Block),
}

/// Transaction outcome reported from an executor to the sequencer.
pub(crate) enum ExecutorEvent {
    /// The transaction committed and its executor is available again.
    Completed { id: ExecutorId, ticket: Ticket },
    /// Executor infrastructure failed before the ticket could complete.
    Failed { id: ExecutorId },
}

/// Worker that drives the SVM for dependency-free transactions.
pub(crate) struct TransactionExecutor {
    /// This executor's index within the pool.
    id: ExecutorId,
    /// Inbound channel of transactions and block boundaries.
    rx: Receiver<ExecutorMessage>,
    /// Channel used to report transaction completion or executor failure.
    events: Sender<ExecutorEvent>,
    /// SVM batch processor and per-block environment driving execution.
    svm: SvmContext,
    /// Durable engine state used for account loads and commits.
    state: Arc<Keeper>,
    /// Replay commits account state and caches results without appending ledger
    /// records or publishing live notifications.
    replay: bool,
}

/// Sequencer-side handle to a spawned executor.
pub(crate) struct ExecutorHandle {
    /// Index of the executor this handle controls.
    id: ExecutorId,
    /// Channel for dispatching transactions and block boundaries to the worker.
    tx: SyncSender<ExecutorMessage>,
}

impl ExecutorHandle {
    /// Sends work to this executor, preserving its service identity on failure.
    pub(crate) fn send(&self, message: ExecutorMessage) -> Result<()> {
        self.tx.send(message).map_err(|_| Service::TransactionExecutor(self.id).into())
    }

    /// Builds an unspawned executor handle whose messages can be inspected.
    #[cfg(test)]
    pub(crate) fn mock(id: ExecutorId) -> (Self, Receiver<ExecutorMessage>) {
        let (tx, rx) = mpsc::sync_channel(1);
        (Self { id, tx }, rx)
    }
}

/// Reports a failed or panicking executor to the sequencer. Other executors keep
/// the shared event channel open, so channel closure cannot signal a lost completion.
struct ExecutorFailure {
    id: ExecutorId,
    events: Sender<ExecutorEvent>,
    armed: bool,
}

impl Drop for ExecutorFailure {
    fn drop(&mut self) {
        if self.armed {
            let _ = self.events.blocking_send(ExecutorEvent::Failed { id: self.id });
        }
    }
}

impl TransactionExecutor {
    /// Builds the SVM environment, spawns the worker thread, and returns its
    /// sequencer-side handle.
    pub(crate) fn spawn(
        id: ExecutorId,
        state: Arc<Keeper>,
        cache: Arc<ProgramCache>,
        shutdown: &mut ShutdownManager,
        events: Sender<ExecutorEvent>,
        replay: bool,
    ) -> Result<ExecutorHandle> {
        let svm = SvmContext::new(&state, cache);
        let (tx, rx) = mpsc::sync_channel(2);
        let executor = Self {
            id,
            rx,
            svm,
            events,
            state,
            replay,
        };
        shutdown.spawn_native(Service::TransactionExecutor(id), move |_| {
            let mut failure = ExecutorFailure {
                id,
                events: executor.events.clone(),
                armed: true,
            };
            // `run` owns the dispatch receiver, so it closes before the guard reports failure.
            let result = executor.run();
            failure.armed = result.is_err();
            result.into()
        })?;
        Ok(ExecutorHandle { id, tx })
    }

    fn run(mut self) -> Result<()> {
        // MagicRoot authorizes callers against this thread-local; publish the
        // engine authority before executing any transaction on this thread.
        AUTHORITY.set(self.state.authority());
        while let Ok(msg) = self.rx.recv() {
            match msg {
                ExecutorMessage::Transaction(txn) => {
                    self.process(txn.request)?;
                    let event = ExecutorEvent::Completed { id: self.id, ticket: txn.ticket };
                    if self.events.blocking_send(event).is_err() {
                        break;
                    }
                }
                ExecutorMessage::Block(block) => {
                    self.svm.transition(block.hash, self.state.clock(block))
                }
            }
        }
        Ok(())
    }

    /// Executes and commits one transaction, caching its result. Replay omits
    /// ledger appends and live notifications.
    fn process(&mut self, request: ExecutionRequest) -> Result<()> {
        let _timer = metrics::executor_timer();
        let ExecutionRequest { transaction: txn, response } = request;
        let accounts = self.state.accounts();
        // SAFETY: the sequencer cannot acknowledge compaction until this
        // executor completes processing, including commit and owned fanout.
        // Replay follows the same drain protocol; no borrowed result escapes.
        let loader = unsafe { AccountLoader::unguarded(&accounts) };
        let output = self.svm.execute::<false>(loader, &txn, &self.state);
        if !output.processing_result.was_processed_with_successful_result() {
            metrics::failed_transaction(FailureKind::Execution);
        }
        let execution = ExecutionRecord {
            result: output.processing_result,
            balances: output.balance_collector,
            slot: self.svm.slot(),
        };
        if self.replay {
            self.state.transactions().commit_replay(&txn, execution)?;
        } else {
            let txn = FullTransaction {
                transaction: txn.into_view(),
                execution,
            };
            let result = self.state.transactions().commit_execution(txn)?;
            if let Some(response) = response {
                let _ = response.send(result);
            }
        }
        Ok(())
    }
}
