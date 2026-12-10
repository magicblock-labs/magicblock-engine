//! Transaction simulation: executes transactions against current state on
//! owned account copies, without committing account changes or execution history.

use std::sync::Arc;

use keeper::{ExecutionRecord, Keeper, ResolvedTransaction};
use nucleus::{
    shutdown::{Service, ShutdownHandle, ShutdownManager, ShutdownReason},
    tls::AUTHORITY,
};
use solana_program_runtime::loaded_programs::ProgramCache;
use solana_transaction_error::TransactionError;
use tokio::{
    runtime::Builder,
    sync::mpsc::{self, Receiver, Sender},
};

use crate::{Result, Simulation, SimulatorMessage, svm::SvmContext};

pub(crate) struct TransactionSimulator {
    /// Inbound channel of simulation requests and block boundaries.
    rx: Receiver<SimulatorMessage>,
    /// SVM batch processor and per-block environment driving simulation.
    svm: SvmContext,
    /// Durable engine state used for account loads.
    state: Arc<Keeper>,
}

impl TransactionSimulator {
    /// Builds the SVM environment and spawns the simulator on its own thread.
    pub(crate) fn spawn(
        state: Arc<Keeper>,
        cache: Arc<ProgramCache>,
        shutdown: &mut ShutdownManager,
    ) -> Result<Sender<SimulatorMessage>> {
        let svm = SvmContext::new(&state, cache);
        let (tx, rx) = mpsc::channel(16);
        let executor = Self { rx, svm, state };
        let runtime = Builder::new_current_thread().build()?;
        shutdown.spawn_native(Service::TransactionSimulator, move |shutdown| {
            runtime.block_on(executor.run(shutdown))
        })?;
        Ok(tx)
    }

    async fn run(mut self, shutdown: ShutdownHandle) -> ShutdownReason {
        // Mirror the executor: simulated MagicRoot calls authorize against the
        // same authority published on this simulator thread.
        AUTHORITY.set(self.state.authority());
        // The sequencer has joined on a coordinated stop; queued simulations can be dropped.
        while let Some(message) = tokio::select! {
            biased;
            _ = shutdown.signalled() => None,
            message = self.rx.recv() => message,
        } {
            self.handle_message(message);
        }
        ShutdownReason::Signalled
    }

    fn handle_message(&mut self, msg: SimulatorMessage) {
        match msg {
            SimulatorMessage::Transaction(simulation) => {
                self.process(simulation);
            }
            SimulatorMessage::Block(block) => {
                self.svm.transition(block.hash, self.state.clock(block))
            }
            SimulatorMessage::Barrier(guard) => {
                let _ = guard.acknowledged.send(());
                let _ = guard.released.recv();
            }
        };
    }

    /// Resolves and executes a single transaction on owned account copies,
    /// producing a result without persisting any state.
    fn process(&mut self, simulation: Simulation) {
        let result =
            ResolvedTransaction::try_new(simulation.transaction, None, &Default::default());
        let Ok(txn) = result else {
            let error = Err(TransactionError::InvalidAddressLookupTableData);
            let _ = simulation.response.send(error);
            return;
        };
        let accounts = self.state.accounts();
        let output = self.svm.execute::<true>(accounts.loader(), &txn, &self.state);
        let execution = ExecutionRecord {
            result: output.processing_result,
            balances: output.balance_collector,
            slot: self.svm.slot(),
        };
        let _ = simulation.response.send(Ok(execution));
    }
}
