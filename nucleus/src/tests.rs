use std::{sync::mpsc as blocking, thread};

use tokio::{
    runtime::Builder,
    time::{Duration, timeout},
};

use crate::shutdown::{Service, ShutdownManager, ShutdownReason, ShutdownSignal, ShutdownTrigger};

/// Panics and cancellation before the first poll notify the manager; joins report failure.
#[tokio::test]
async fn panics_notify_and_join() {
    let mut manager = ShutdownManager::default();
    manager
        .spawn_native(Service::Sequencer, |_| {
            assert_eq!(thread::current().name(), Some("transaction-sequencer"));
            panic!("native boom")
        })
        .unwrap();
    manager.spawn_async(Service::Metrics, |_| async { panic!("async boom") });

    let mut native = false;
    let mut asynchronous = false;
    for _ in 0..2 {
        match timeout(Duration::from_secs(2), manager.wait()).await.unwrap().unwrap() {
            ShutdownTrigger::ServiceExited(Service::Sequencer) => native = true,
            ShutdownTrigger::ServiceExited(Service::Metrics) => asynchronous = true,
            trigger => panic!("unexpected shutdown trigger: {trigger:?}"),
        }
    }
    assert!(native && asynchronous);

    // This runtime never polls its tasks, so shutting it down cancels the service before it starts.
    let runtime = Builder::new_current_thread().build().unwrap();
    {
        let _entered = runtime.enter();
        manager.spawn_async(Service::SubscriptionsCleanup, |_| std::future::pending());
    }
    runtime.shutdown_background();
    assert!(matches!(
        timeout(Duration::from_secs(2), manager.wait()).await.unwrap().unwrap(),
        ShutdownTrigger::ServiceExited(Service::SubscriptionsCleanup)
    ));

    assert!(matches!(
        manager.terminate().await,
        ShutdownReason::Unexpected
    ));
}

/// Dropping a join waiter cannot let Storage overtake a native Execution worker.
#[tokio::test]
async fn tiers_wait_for_actual_join() {
    let mut manager = ShutdownManager::default();
    let (release, hold) = blocking::channel();
    let (finished, mut exited) = tokio::sync::oneshot::channel();
    manager
        .spawn_native(Service::TransactionExecutor(0), move |_| {
            assert_eq!(thread::current().name(), Some("transaction-executor-0"));
            hold.recv().unwrap();
            finished.send(()).unwrap();
            ShutdownReason::Signalled
        })
        .unwrap();
    let (started, mut storage) = tokio::sync::oneshot::channel();
    manager.spawn_async(Service::Storage, |stop| async move {
        assert_eq!(stop.signalled().await, ShutdownSignal::Graceful);
        started.send(exited.try_recv().is_ok()).unwrap();
        ShutdownReason::RestartRequired
    });

    assert!(timeout(Duration::from_millis(40), manager.terminate()).await.is_err());
    assert!(matches!(
        storage.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    ));
    release.send(()).unwrap();
    let outcome = timeout(Duration::from_secs(2), manager.terminate()).await.unwrap();
    assert!(
        storage.await.unwrap(),
        "execution must finish before Storage is signalled"
    );
    assert!(matches!(outcome, ShutdownReason::RestartRequired));

    let mut manager = ShutdownManager::default();
    let (release, hold) = blocking::channel();
    manager
        .spawn_native(Service::Sequencer, move |_| {
            hold.recv().unwrap();
            ShutdownReason::Signalled
        })
        .unwrap();
    let (started, storage) = tokio::sync::oneshot::channel();
    manager.spawn_async(Service::Storage, |stop| async move {
        started.send(stop.signalled().await).unwrap();
        ShutdownReason::Signalled
    });
    assert!(timeout(Duration::from_millis(40), manager.terminate()).await.is_err());
    drop(manager);
    let signal = timeout(Duration::from_secs(2), storage).await;
    release.send(()).unwrap();
    assert_eq!(signal.unwrap().unwrap(), ShutdownSignal::Abort);
}
