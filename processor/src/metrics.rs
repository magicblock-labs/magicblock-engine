//! Prometheus metrics for processor.

use std::sync::OnceLock;

use nucleus::metrics::{
    self as metric, Histogram, HistogramOpts, HistogramTimer, IntCounter, IntGauge,
    MetricOperation, MetricSpec, OperationCounters, OperationTimer, Opts,
};

/// Process-wide processor metrics registered in the default Prometheus registry.
static METRICS: OnceLock<Metrics> = OnceLock::new();

/// Operation latency histogram recorded in seconds.
const OPERATION_TIME: MetricSpec = MetricSpec {
    name: "processor_operation_duration_seconds",
    help: "Processor operation duration distribution in seconds.",
};
const EXECUTOR_DURATION: MetricSpec = MetricSpec {
    name: "processor_executor_duration_seconds",
    help: "Executor wall time per transaction, including commit and excluding queue wait.",
};
const EXECUTOR_BUCKETS_SECONDS: [f64; 13] = [
    20e-6, 30e-6, 50e-6, 75e-6, 100e-6, 150e-6, 200e-6, 300e-6, 450e-6, 650e-6, 900e-6, 1.2e-3,
    1.5e-3,
];
/// Executors currently running transactions.
const BUSY_EXECUTORS: MetricSpec = MetricSpec {
    name: "processor_busy_executors",
    help: "Current processor executors running transactions.",
};
/// Transactions waiting for input-order dependencies.
const BLOCKED_TRANSACTIONS: MetricSpec = MetricSpec {
    name: "processor_blocked_transactions",
    help: "Current processor transactions with unfinished ordering dependencies.",
};
/// Transactions registered with an ordering dependency.
const ORDERING_DEPENDENCIES: MetricSpec = MetricSpec {
    name: "processor_ordering_dependencies_total",
    help: "Transactions registered with at least one unfinished account ordering dependency.",
};
/// Failed transaction counter grouped by terminal failure kind.
const FAILED_TRANSACTIONS: MetricSpec = MetricSpec {
    name: "processor_failed_transactions_total",
    help: "Failed transactions by kind: dropped at sequencer admission or failed during execution.",
};
/// Accepted no-op copies into frozen undelegating account data.
const MEMCPY_FALLBACKS: MetricSpec = MetricSpec {
    name: "processor_memcpy_fallbacks_total",
    help: "Accepted identical-byte memcpy fallbacks for undelegating accounts, including simulations.",
};

/// Fixed failure kinds used to select pre-resolved counter handles.
#[derive(Clone, Copy)]
pub(crate) enum FailureKind {
    /// Transaction rejected before executor dispatch.
    SequencerDrop = 0,
    /// Transaction load or execution result was unsuccessful.
    Execution = 1,
}

/// Processor operation used as a low-cardinality operation label.
#[derive(Clone, Copy)]
pub(crate) enum Operation {
    /// Block finalization path.
    FinalizeBlock,
    /// Quiescence barrier drain path.
    BarrierDrain,
}

impl MetricOperation for Operation {
    /// Returns the Prometheus label value for this operation.
    fn label(self) -> &'static str {
        match self {
            Operation::FinalizeBlock => "finalize_block",
            Operation::BarrierDrain => "barrier_drain",
        }
    }
}

/// Registers processor metrics once.
pub(crate) fn init() {
    METRICS.get_or_init(Default::default);
}

/// Starts an operation timer that records latency when the returned guard drops.
pub(crate) fn time(op: Operation) -> OperationTimer<'static> {
    op.time(METRICS.get().map(|m| &m.operations))
}

/// Starts timing executor transaction processing when metrics are initialized.
pub(crate) fn executor_timer() -> Option<HistogramTimer> {
    METRICS.get().map(|m| m.executor_duration.start_timer())
}

/// Refreshes the busy executor gauge.
pub(crate) fn busy_executors(count: usize) {
    metric::with_metrics(&METRICS, |m| {
        m.busy_executors.set(metric::gauge_value(count))
    });
}

/// Records one transaction waiting for ordering dependencies.
pub(crate) fn blocked_transaction() {
    metric::with_metrics(&METRICS, |m| m.blocked_transactions.inc());
}

/// Records transactions whose ordering dependencies completed together.
pub(crate) fn unblocked_transactions(count: usize) {
    metric::with_metrics(&METRICS, |m| {
        m.blocked_transactions.sub(metric::gauge_value(count))
    });
}

/// Records one transaction registered with an ordering dependency.
pub(crate) fn ordering_dependency() {
    metric::with_metrics(&METRICS, |m| m.ordering_dependencies.inc());
}

/// Records one terminal transaction failure.
pub(crate) fn failed_transaction(kind: FailureKind) {
    metric::with_metrics(&METRICS, |m| m.failed_transactions[kind as usize].inc());
}

/// Counts accepted syscall fallbacks, even if the surrounding transaction later fails.
pub(crate) fn memcpy_fallback() {
    metric::with_metrics(&METRICS, |m| m.memcpy_fallbacks.inc());
}

/// Owns all Prometheus collectors registered by processor.
struct Metrics {
    /// Operation duration histograms in seconds.
    operations: OperationCounters,
    executor_duration: Histogram,
    /// Executors currently running transactions.
    busy_executors: IntGauge,
    /// Transactions waiting for input-order dependencies.
    blocked_transactions: IntGauge,
    /// Transactions registered with an ordering dependency.
    ordering_dependencies: IntCounter,
    /// Per-kind failed transaction counters resolved during initialization.
    failed_transactions: [IntCounter; 2],
    /// Accepted no-op memcpy fallbacks across execution and simulation.
    memcpy_fallbacks: IntCounter,
}

impl Default for Metrics {
    /// Builds collectors and registers them in the default Prometheus registry.
    fn default() -> Self {
        let failed_transactions_vec = metric::counter_vec(FAILED_TRANSACTIONS, &["kind"]);
        let failed_transactions = [
            failed_transactions_vec.with_label_values(&["dropped"]),
            failed_transactions_vec.with_label_values(&["execution"]),
        ];
        Self {
            operations: OperationCounters::new(OPERATION_TIME),
            executor_duration: metric::histogram(
                HistogramOpts::from(Opts::from(EXECUTOR_DURATION))
                    .buckets(EXECUTOR_BUCKETS_SECONDS.to_vec()),
            ),
            busy_executors: metric::gauge(BUSY_EXECUTORS, 0),
            blocked_transactions: metric::gauge(BLOCKED_TRANSACTIONS, 0),
            ordering_dependencies: metric::counter(ORDERING_DEPENDENCIES, 0),
            failed_transactions,
            memcpy_fallbacks: metric::counter(MEMCPY_FALLBACKS, 0),
        }
    }
}
