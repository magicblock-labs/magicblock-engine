//! Cooperative shutdown: a notice starts the stop, a join proves completion.

use std::{error::Error, fmt, future::Future, io, thread, time::Instant};

use tokio::{sync::mpsc, task};
use tracing::{error, info, warn};

pub use tokio_util::sync::CancellationToken;

/// Background service tracked by the shutdown manager.
#[derive(Clone, Copy, Debug)]
pub enum Service {
    /// Base-chain account update and coverage worker.
    ChainSyncWorker,
    /// Base-chain WebSocket subscription pool and its socket tasks.
    ChainSyncWebSocket,
    /// One base-chain Yellowstone stream, identified by its configured index.
    ChainSyncGrpc(usize),
    /// Leader JSON-RPC and WebSocket ingress.
    Rpc,
    /// Process metrics endpoint.
    Metrics,
    /// Leader base-chain startup setup.
    OnchainSetup,
    /// Program-scheduled task service.
    TaskScheduler,
    /// Scheduled base-chain intent execution service.
    IntentExecution,
    /// Observed undelegation request service.
    UndelegationRequests,
    /// Periodic validator fee claiming service.
    FeeClaim,
    /// Ledger append worker.
    LedgerAppender,
    /// Sends terminal requests to the ledger appender and readers.
    LedgerStop,
    /// Ledger index worker.
    LedgerIndexer,
    /// Ledger read worker.
    LedgerReader(u32),
    /// Final account and ledger synchronization.
    Storage,
    /// Transaction scheduler service.
    Sequencer,
    /// Transaction executor worker with its worker index.
    TransactionExecutor(u32),
    /// Transaction simulation worker.
    TransactionSimulator,
    /// Subscription map cleanup worker.
    SubscriptionsCleanup,
    /// Leader-side service streaming blockstore bytes to followers.
    ReplicationDispatcher,
    /// Follower-side service pulling replicated state from the leader.
    ReplicationClient,
}

impl Service {
    fn tier(self) -> Tier {
        use Service::*;
        match self {
            Rpc | ChainSyncWorker | ChainSyncWebSocket | ChainSyncGrpc(_) | OnchainSetup
            | TaskScheduler | IntentExecution | UndelegationRequests | FeeClaim
            | ReplicationClient => Tier::Ingress,
            Sequencer => Tier::Sequencer,
            TransactionExecutor(_) | TransactionSimulator => Tier::ExecutionWorkers,
            Storage => Tier::Storage,
            LedgerAppender | LedgerStop | LedgerIndexer | LedgerReader(_) => Tier::Ledger,
            Metrics | SubscriptionsCleanup => Tier::Background,
            ReplicationDispatcher => Tier::Egress,
        }
    }
}

impl fmt::Display for Service {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        use Service::*;
        let name = match self {
            ChainSyncWorker => "chain-sync-worker",
            ChainSyncWebSocket => "chain-sync-websocket",
            ChainSyncGrpc(id) => return write!(f, "chain-sync-grpc-{id}"),
            Rpc => "rpc",
            Metrics => "metrics",
            OnchainSetup => "onchain-setup",
            TaskScheduler => "task-scheduler",
            IntentExecution => "intent-execution",
            UndelegationRequests => "undelegation-requests",
            FeeClaim => "fee-claim",
            LedgerAppender => "ledger-appender",
            LedgerStop => "ledger-stop",
            LedgerIndexer => "ledger-indexer",
            LedgerReader(id) => return write!(f, "ledger-reader-{id}"),
            Storage => "storage",
            Sequencer => "transaction-sequencer",
            TransactionExecutor(id) => return write!(f, "transaction-executor-{id}"),
            TransactionSimulator => "transaction-simulator",
            SubscriptionsCleanup => "subscriptions-cleanup",
            ReplicationDispatcher => "replication-dispatcher",
            ReplicationClient => "replication-client",
        };
        f.write_str(name)
    }
}

#[derive(Clone, Copy, Debug)]
enum Tier {
    Ingress,
    Sequencer,
    ExecutionWorkers,
    Storage,
    Ledger,
    Background,
    Egress,
}

impl Tier {
    const ORDER: [Self; 7] = [
        Self::Ingress,
        Self::Sequencer,
        Self::ExecutionWorkers,
        Self::Storage,
        Self::Ledger,
        Self::Background,
        Self::Egress,
    ];
}

/// What prompted the host to begin shutdown.
#[derive(Clone, Copy, Debug)]
pub enum ShutdownTrigger {
    /// The process received SIGTERM or Ctrl-C.
    Signal,
    /// A service exited before coordinated shutdown started.
    ServiceExited(Service),
}

/// Owns service join handles. Explicit termination joins each tier before
/// signalling the next; dropping the manager only requests an abort.
pub struct ShutdownManager {
    tiers: [Services; Tier::ORDER.len()],
    abort: CancellationToken,
    exits: mpsc::UnboundedReceiver<Service>,
    notify: mpsc::UnboundedSender<Service>,
    outcome: ShutdownReason,
}

#[derive(Default)]
struct Services {
    stop: CancellationToken,
    tasks: Vec<(Service, Join)>,
}

enum Join {
    Native(Option<thread::JoinHandle<ShutdownReason>>),
    Async(task::JoinHandle<ShutdownReason>),
}

impl Join {
    async fn reason(&mut self) -> ShutdownReason {
        if let Self::Native(handle) = self
            && let Some(handle) = handle.take()
        {
            // Keep the blocking join task in the manager even if its waiter is dropped.
            *self = Self::Async(task::spawn_blocking(move || {
                handle.join().unwrap_or_default()
            }));
        }
        match self {
            Self::Async(handle) => handle.await.unwrap_or_default(),
            Self::Native(_) => ShutdownReason::Unexpected,
        }
    }
}

struct ExitNotice {
    service: Service,
    notify: mpsc::UnboundedSender<Service>,
}

impl Drop for ExitNotice {
    fn drop(&mut self) {
        let _ = self.notify.send(self.service);
    }
}

impl Default for ShutdownManager {
    fn default() -> Self {
        let (notify, exits) = mpsc::unbounded_channel();
        Self {
            tiers: Default::default(),
            abort: CancellationToken::new(),
            exits,
            notify,
            outcome: ShutdownReason::Signalled,
        }
    }
}

impl ShutdownManager {
    /// Waits for SIGTERM, Ctrl-C, or an early service exit. This does not stop any
    /// services or consume their join results; call [`Self::terminate`] to do so.
    pub async fn wait(&mut self) -> io::Result<ShutdownTrigger> {
        tokio::select! {
            result = graceful_shutdown() => result.map(|()| ShutdownTrigger::Signal),
            Some(service) = self.exits.recv() => {
                warn!(%service, "service exited before shutdown");
                Ok(ShutdownTrigger::ServiceExited(service))
            }
        }
    }

    /// Starts a named native thread and retains its join handle.
    pub fn spawn_native(
        &mut self,
        service: Service,
        run: impl FnOnce(ShutdownHandle) -> ShutdownReason + Send + 'static,
    ) -> io::Result<()> {
        let shutdown = self.handle(service);
        let notify = self.notify.clone();
        let task = thread::Builder::new().name(service.to_string()).spawn(move || {
            let _exit = ExitNotice { service, notify };
            run(shutdown)
        })?;
        self.tiers[service.tier() as usize]
            .tasks
            .push((service, Join::Native(Some(task))));
        Ok(())
    }

    /// Starts a Tokio service and retains its join handle.
    pub fn spawn_async<F>(
        &mut self,
        service: Service,
        run: impl FnOnce(ShutdownHandle) -> F + Send + 'static,
    ) where
        F: Future<Output = ShutdownReason> + Send + 'static,
    {
        let shutdown = self.handle(service);
        // A task cancelled before its first poll must still report its exit.
        let exit = ExitNotice {
            service,
            notify: self.notify.clone(),
        };
        let task = tokio::spawn(async move {
            let _exit = exit;
            run(shutdown).await
        });
        self.tiers[service.tier() as usize].tasks.push((service, Join::Async(task)));
    }

    fn handle(&self, service: Service) -> ShutdownHandle {
        ShutdownHandle {
            cancel: self.tiers[service.tier() as usize].stop.child_token(),
            abort: self.abort.clone(),
        }
    }

    /// Stops and joins services in tier order. A failure is recorded, not a reason
    /// to skip later tiers. There is no join deadline.
    pub async fn terminate(&mut self) -> ShutdownReason {
        let start = Instant::now();
        // Once shutdown starts, service outcomes come from their joins.
        self.exits.close();
        for tier in Tier::ORDER {
            let services = &mut self.tiers[tier as usize];
            if services.tasks.is_empty() {
                continue;
            }
            let start = Instant::now();
            info!(
                ?tier,
                services = services.tasks.len(),
                "stopping shutdown tier"
            );
            services.stop.cancel();
            while let Some((service, handle)) = services.tasks.last_mut() {
                let reason = handle.reason().await;
                let elapsed = start.elapsed();
                match &reason {
                    ShutdownReason::Error(error) => {
                        error!(?tier, %service, ?elapsed, ?error, "service stopped")
                    }
                    ShutdownReason::Unexpected => {
                        warn!(?tier, %service, ?elapsed, ?reason, "service stopped")
                    }
                    _ => info!(?tier, %service, ?elapsed, ?reason, "service stopped"),
                }
                let _ = services.tasks.pop();
                self.outcome = std::mem::take(&mut self.outcome).combine(reason);
            }
            info!(?tier, elapsed = ?start.elapsed(), "shutdown tier complete");
        }
        info!(elapsed = ?start.elapsed(), "engine shutdown complete");
        std::mem::replace(&mut self.outcome, ShutdownReason::Signalled)
    }
}

impl Drop for ShutdownManager {
    fn drop(&mut self) {
        self.exits.close();
        // Mark the abort before waking any tier: none can assume earlier tiers joined.
        self.abort.cancel();
        for tier in &self.tiers {
            tier.stop.cancel();
        }
    }
}

async fn graceful_shutdown() -> io::Result<()> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut term = signal(SignalKind::terminate())?;
    tokio::select! {
        signal = term.recv() => signal
            .ok_or_else(|| io::Error::other("SIGTERM listener closed")),
        result = tokio::signal::ctrl_c() => result,
    }
}

/// Read-only stop signal for a managed service.
pub struct ShutdownHandle {
    cancel: CancellationToken,
    abort: CancellationToken,
}

/// What a service can assume when it is signalled to stop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShutdownSignal {
    /// The manager joined all earlier tiers. Those services may have failed.
    Graceful,
    /// The manager was dropped without waiting for ordered completion.
    Abort,
}

/// Reason reported when a service terminates.
#[derive(Debug, Default)]
pub enum ShutdownReason {
    /// Service ended without returning a reason.
    #[default]
    Unexpected,
    /// Service finished successfully without requesting a restart.
    Signalled,
    /// Service stopped because of an error.
    Error(Box<dyn Error + Send + Sync + 'static>),
    /// Service staged state that must be installed by restarting the engine.
    RestartRequired,
}

impl<E: Error + Send + Sync + 'static> From<Result<(), E>> for ShutdownReason {
    fn from(result: Result<(), E>) -> Self {
        match result {
            Ok(()) => Self::Signalled,
            Err(error) => Self::Error(Box::new(error)),
        }
    }
}

impl ShutdownReason {
    /// Combines independently observed shutdown reasons into one process outcome.
    ///
    /// The first concrete error is retained ahead of an unexpected exit, a
    /// requested restart, or a clean signal.
    pub fn combine(self, next: Self) -> Self {
        if next.exit_code() > self.exit_code() { next } else { self }
    }

    /// Returns the stable process exit code for this shutdown reason.
    ///
    /// `0` denotes a clean signal, `1` requests a restart, `2` denotes an
    /// unexpected service exit, and `3` preserves a concrete service error.
    /// [`Self::combine`] also uses this ordering to retain the strongest reason.
    pub fn exit_code(&self) -> u8 {
        match self {
            Self::Signalled => 0,
            Self::RestartRequired => 1,
            Self::Unexpected => 2,
            Self::Error(_) => 3,
        }
    }
}

impl ShutdownHandle {
    /// Waits until this service is asked to stop.
    pub async fn signalled(&self) -> ShutdownSignal {
        self.cancel.cancelled().await;
        if self.abort.is_cancelled() {
            ShutdownSignal::Abort
        } else {
            ShutdownSignal::Graceful
        }
    }

    /// Whether this service has been asked to stop.
    pub fn requested(&self) -> bool {
        self.cancel.is_cancelled()
    }

    /// Creates a cancellation token for child work owned by the service.
    pub fn child(&self) -> CancellationToken {
        self.cancel.child_token()
    }
}
