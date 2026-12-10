use std::{
    fs::File,
    io,
    net::{SocketAddr, TcpStream},
    sync::Arc,
};

use derive_more::Deref;
use engine::Engine;
use ledger::Superblock;
use nucleus::{
    ledger::{ACCOUNTSDB_SNAPSHOT_FILE, BlockstorePosition},
    shutdown::{
        CancellationToken, Service, ShutdownHandle, ShutdownManager, ShutdownReason, ShutdownSignal,
    },
};
use scc::HashMap;
use solana_keypair::Signer;
use solana_pubkey::Pubkey;
use tokio::{
    net::{TcpListener, TcpStream as AsyncTcpStream},
    runtime,
    sync::watch,
    task::JoinSet,
};
use tracing::{info, warn};

use crate::{
    IO_TIMEOUT, ReplicationError, Result,
    metrics::{self, Operation},
    protocol::{
        self, Handshake, HandshakeRequest, HandshakeResponse, PROTO_VERSION, SnapshotMetadata,
    },
};

/// Accepts follower connections and assigns each one a blocking transfer worker.
pub struct ReplicationDispatcher {
    /// Accepts inbound follower connections.
    listener: TcpListener,
    /// Engine whose local signer authenticates responses and whose ledger is served.
    engine: Engine,
    /// List of follower identities permitted to replicate.
    allowed: Arc<HashMap<Pubkey, Arc<()>>>,
    /// Connection workers retained until they have released their resources.
    workers: JoinSet<ShutdownReason>,
}

/// Serves one follower from its requested durable cursor onward.
#[derive(Deref)]
struct ReplicationServer {
    /// Blocking, timeout-bounded socket to the follower.
    connection: TcpStream,
    /// Stops transfers when there won't be an appender EOF to drain to.
    abort: CancellationToken,
    /// Latest published cursor; closes after the appender's final sync.
    updates: watch::Receiver<BlockstorePosition>,
    /// Engine whose local signer authenticates responses and whose ledger is served.
    #[deref]
    engine: Engine,
    /// Allowed follower identities and their active-stream reservations.
    allowed: Arc<HashMap<Pubkey, Arc<()>>>,
}

/// Holds the open files and published end of the segment being sent, even across pruning.
struct Transfer {
    superblock: Arc<Superblock>,
    blockstore: File,
    offset: u64,
}

/// Initial transfer selected after validating the follower cursor.
enum ReplicationAction {
    /// Send a full accountsdb snapshot; the follower restarts from it.
    Snapshot { archive: File, meta: SnapshotMetadata },
    /// Resume the blockstore stream from a still-retained cursor.
    Stream(Transfer),
}

impl ReplicationDispatcher {
    /// Verifies the canonical signer, then binds `addr` and starts the accept loop.
    pub async fn spawn(
        addr: SocketAddr,
        engine: Engine,
        allowed: Arc<[Pubkey]>,
        shutdown: &mut ShutdownManager,
    ) -> Result<()> {
        metrics::init();
        if engine.signer().pubkey() != engine.authority() {
            warn!("dispatcher is disabled: node cannot act as replication relay");
            return Ok(());
        }
        let listener = TcpListener::bind(addr).await?.into_std()?;
        // Transfers wait for ledger EOF. They must not occupy the blocking pool
        // that the shutdown manager uses to join the ledger workers.
        let runtime = runtime::Builder::new_current_thread().enable_io().build()?;
        let listener = {
            let _entered = runtime.enter();
            TcpListener::from_std(listener)?
        };
        let allowed = Arc::new(allowed.iter().map(|&identity| (identity, Arc::new(()))).collect());
        let service = Self {
            listener,
            engine,
            allowed,
            workers: JoinSet::new(),
        };
        shutdown.spawn_native(Service::ReplicationDispatcher, move |stop| {
            runtime.block_on(service.run(stop))
        })?;
        info!(%addr, "replication dispatcher started");
        Ok(())
    }

    /// Accepts until cancellation, reaping completed workers as connections finish.
    async fn run(mut self, shutdown: ShutdownHandle) -> ShutdownReason {
        let abort = CancellationToken::new();
        let _abort_on_drop = abort.clone().drop_guard();
        let updates = self.engine.ledger().subscribe_positions();
        let mut reason = ShutdownReason::Signalled;
        let signal = loop {
            tokio::select! {
                biased;
                signal = shutdown.signalled() => break signal,
                Some(result) = self.workers.join_next() => {
                    reason = reason.combine(result.unwrap_or_default());
                },
                result = self.listener.accept() => match result {
                    Ok((stream, peer)) => {
                        if let Err(error) = self.dispatch(stream, peer, updates.clone(), abort.clone()) {
                            warn!(%peer, ?error, "failed to dispatch replication connection");
                        }
                    }
                    Err(error) => warn!(?error, "failed to accept replication connection"),
                }
            }
        };
        drop(self.listener);
        // A dispatcher stopped independently of the appender cannot wait for EOF.
        if signal == ShutdownSignal::Abort || updates.has_changed().is_ok() {
            abort.cancel();
        }
        while let Some(result) = self.workers.join_next().await {
            reason = reason.combine(result.unwrap_or_default());
        }
        reason
    }

    /// Converts the accepted async socket into a blocking, timeout-bounded stream
    /// and tracks its blocking transfer worker until completion.
    fn dispatch(
        &mut self,
        stream: AsyncTcpStream,
        peer: SocketAddr,
        updates: watch::Receiver<BlockstorePosition>,
        abort: CancellationToken,
    ) -> Result<()> {
        if updates.has_changed().is_err() {
            return Ok(());
        }
        let connection = stream.into_std()?;
        connection.set_nonblocking(false)?;
        connection.set_read_timeout(Some(IO_TIMEOUT))?;
        connection.set_write_timeout(Some(IO_TIMEOUT))?;
        let mut server = ReplicationServer {
            connection,
            abort,
            updates,
            engine: self.engine.clone(),
            allowed: self.allowed.clone(),
        };
        let runtime = runtime::Handle::current();
        self.workers.spawn_blocking(move || {
            let _connection = metrics::server_connection();
            let Err(error) = runtime.block_on(server.run()) else {
                return ShutdownReason::Signalled;
            };
            // Count failures while draining, not failures that the dispatcher happened to reap late.
            let draining = server.updates.has_changed().is_err();
            warn!(%peer, %error, "replication connection failed");
            if draining {
                ShutdownReason::Error(Box::new(error))
            } else {
                ShutdownReason::Signalled
            }
        });
        Ok(())
    }
}

impl ReplicationServer {
    /// Negotiates the transfer, then follows published cursors until EOF or abort.
    async fn run(&mut self) -> Result<()> {
        let (action, _lease) = match self.handshake() {
            Ok(handshake) => handshake,
            Err(error) => {
                warn!(?error, "replication handshake rejected");
                let response = match error {
                    ReplicationError::StreamActive => HandshakeResponse::StreamActive,
                    other => HandshakeResponse::Err(other.to_string()),
                };
                self.respond(response);
                return Ok(());
            }
        };

        let response = match &action {
            ReplicationAction::Snapshot { meta, .. } => HandshakeResponse::Snapshot(*meta),
            ReplicationAction::Stream(_) => HandshakeResponse::Stream(*self.updates.borrow()),
        };
        if !self.respond(response) {
            return Ok(());
        }

        let mut transfer = match action {
            ReplicationAction::Snapshot { mut archive, meta } => {
                let _timer = metrics::time(Operation::ServerSendSnapshot);
                info!(?meta, "sending replication snapshot");
                send_range(&mut archive, &mut self.connection, 0, meta.len)?;
                return Ok(());
            }
            ReplicationAction::Stream(transfer) => transfer,
        };

        // Catch-up is the first iteration of the same loop as the live tail.
        self.updates.mark_changed();
        loop {
            tokio::select! {
                biased;
                _ = self.abort.cancelled() => return Ok(()),
                result = self.updates.changed() => {
                    // The last published cursor is delivered even if the appender has exited.
                    if result.is_err() {
                        return Ok(());
                    }
                    let through = *self.updates.borrow_and_update();
                    self.advance(&mut transfer, through)?;
                }
            }
        }
    }

    /// Reports whether the signed response was sent. A failed handshake has no transfer to drain.
    fn respond(&mut self, response: HandshakeResponse) -> bool {
        let sent = Handshake::new(self.signer(), response)
            .and_then(|handshake| protocol::write(&mut self.connection, &handshake));
        if let Err(error) = sent {
            warn!(%error, "failed to send replication handshake response");
            return false;
        }
        true
    }

    /// Prefers a snapshot for fresh followers; otherwise resumes retained history.
    fn handshake(&mut self) -> Result<(ReplicationAction, Arc<()>)> {
        let _timer = metrics::time(Operation::ServerHandshake);
        let handshake: Handshake<HandshakeRequest> = protocol::read(&mut self.connection)?;
        handshake.verify()?;
        if handshake.payload.version != PROTO_VERSION {
            return Err(ReplicationError::VersionMismatch(PROTO_VERSION));
        }
        let lease = self.reserve(handshake.identity)?;

        let requested = handshake.payload.position;
        if requested > *self.updates.borrow() {
            return Err(ReplicationError::PositionNotFound(requested));
        }
        let superblock = self.ledger().superblock(requested.superblock);
        // Prefer a snapshot for fresh followers: migrated accounts might not be in the log.
        if (requested.superblock == 1 || superblock.is_none())
            && let Some(snapshot) = self.snapshot()?
        {
            return Ok((snapshot, lease));
        }
        let superblock = superblock.ok_or(ReplicationError::SnapshotUnavailable)?;
        if requested.offset > superblock.blockstore_len() {
            return Err(ReplicationError::PositionNotFound(requested));
        }
        let action = ReplicationAction::Stream(Transfer::new(superblock, requested.offset)?);
        Ok((action, lease))
    }

    /// Falls back to the newest retained superblock that has a staged accountsdb
    /// snapshot, used when the follower's cursor is no longer streamable.
    fn snapshot(&self) -> Result<Option<ReplicationAction>> {
        for superblock in self.ledger().iter() {
            let path = superblock.directory.join(ACCOUNTSDB_SNAPSHOT_FILE);
            let archive = match File::open(path) {
                Ok(archive) => archive,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            };
            let meta = SnapshotMetadata {
                len: archive.metadata()?.len(),
                // Successor archives carry the predecessor seal metadata.
                superblock: superblock.seal(),
            };
            return Ok(Some(ReplicationAction::Snapshot { archive, meta }));
        }
        Ok(None)
    }

    /// Sends every durable byte between the current cursor and `target`.
    fn advance(&mut self, transfer: &mut Transfer, target: BlockstorePosition) -> Result<()> {
        let _timer = metrics::time(Operation::ServerAdvance);
        if target <= transfer.position() {
            return Ok(());
        }
        while transfer.superblock.id < target.superblock {
            transfer.send(&mut self.connection, transfer.superblock.blockstore_len())?;
            let next = BlockstorePosition {
                superblock: transfer.superblock.id + 1,
                offset: 0,
            };
            let superblock = self
                .ledger()
                .superblock(next.superblock)
                .ok_or(ReplicationError::PositionNotFound(next))?;
            *transfer = Transfer::new(superblock, next.offset)?;
        }
        transfer.send(&mut self.connection, target.offset)
    }

    /// Reserves an allowed identity until the returned lease drops.
    fn reserve(&self, identity: Pubkey) -> Result<Arc<()>> {
        let Some(entry) = self.allowed.get_sync(&identity) else {
            let msg = "replication access not allowed";
            return Err(ReplicationError::Handshake(msg.into()));
        };
        if Arc::strong_count(entry.get()) > 1 {
            return Err(ReplicationError::StreamActive);
        }
        Ok(entry.get().clone())
    }
}

impl Transfer {
    fn new(superblock: Arc<Superblock>, offset: u64) -> io::Result<Self> {
        let blockstore = superblock.blockstore.try_clone()?;
        Ok(Self { superblock, blockstore, offset })
    }

    fn position(&self) -> BlockstorePosition {
        BlockstorePosition {
            superblock: self.superblock.id,
            offset: self.offset,
        }
    }

    /// Advances the cursor only after the whole range has been sent.
    fn send(&mut self, stream: &mut TcpStream, end: u64) -> Result<()> {
        send_range(&mut self.blockstore, stream, self.offset, end - self.offset)?;
        self.offset = end;
        Ok(())
    }
}

/// Copies `len` bytes from `file` at `offset` to the socket, looping until the
/// full range is transferred (each `send_exact` may transfer only part of it).
fn send_range(
    file: &mut File,
    stream: &mut TcpStream,
    mut offset: u64,
    mut len: u64,
) -> Result<()> {
    while len != 0 {
        let sent = snedfile::send_exact(file, stream, len, offset)?;
        if sent == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "replication transfer made no progress",
            )
            .into());
        }
        offset += sent;
        len -= sent;
    }
    Ok(())
}
