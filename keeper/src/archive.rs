//! Background export of sealed AccountsDB snapshots.

use std::{
    fs::{self, File},
    path::{Path, PathBuf},
    sync::Arc,
    thread::{self, JoinHandle},
};

use accountsdb::{Snapshot, SnapshotResult};
use nucleus::ledger::ACCOUNTSDB_SNAPSHOT_FILE;
use parking_lot::Mutex;
use tar::Builder;
use tracing::error;
use zstd::Encoder;

use crate::{
    metrics::{self, Operation},
    subscriptions::Subscriptions,
};

/// Runs at most one export at a time and joins it on request.
#[derive(Default)]
pub(super) struct Archiver(Mutex<Option<JoinHandle<()>>>);

impl Archiver {
    pub(super) fn start(
        &self,
        snapshot: Snapshot,
        target: &Path,
        subscriptions: Arc<Subscriptions>,
    ) -> SnapshotResult<()> {
        let mut worker = self.0.lock();
        join(worker.take());
        let path = target.join(ACCOUNTSDB_SNAPSHOT_FILE);
        let tmp = target.join(format!("{ACCOUNTSDB_SNAPSHOT_FILE}.tmp"));
        let output = File::options().write(true).create(true).truncate(true).open(&tmp)?;
        let thread = thread::Builder::new().name("snapshot-archiver".into());
        *worker = Some(thread.spawn(move || {
            if let Err(error) = export(snapshot, output, tmp, path, &subscriptions) {
                error!(?error, "snapshot archival failed");
            }
        })?);
        Ok(())
    }

    pub(super) fn wait(&self) {
        let mut worker = self.0.lock();
        join(worker.take());
    }
}

fn join(worker: Option<JoinHandle<()>>) {
    if let Some(worker) = worker
        && worker.join().is_err()
    {
        error!("snapshot archiver panicked");
    }
}

fn export(
    snapshot: Snapshot,
    output: File,
    tmp: PathBuf,
    path: PathBuf,
    subscriptions: &Subscriptions,
) -> SnapshotResult<()> {
    let snapshot = snapshot.write_volatile()?;
    let _timer = metrics::time(Operation::ArchiveSnapshot);
    let mut tar = Builder::new(Encoder::new(output, 0)?);
    tar.append_dir_all(".", &snapshot)?;
    let archive = tar.into_inner()?.finish()?;
    metrics::snapshot_size(archive.metadata()?.len());
    archive.sync_data()?;
    drop(archive);
    // Replication only serves the final name, after the archive is synced.
    fs::rename(tmp, &path)?;
    fs::remove_dir_all(snapshot)?;
    subscriptions.snapshots.send(&(), &path);
    Ok(())
}
