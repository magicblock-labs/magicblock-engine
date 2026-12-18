use std::{
    fs::{self, File},
    io::{self, BufReader, Read},
    mem,
    net::{Shutdown, SocketAddr, TcpStream},
    thread::{self, JoinHandle},
};

use derive_more::Deref;
use engine::{ExternalEngine, TransactionAccessor, TransactionVerifier, VerifiedTransaction};
use flume::{Receiver, Sender};
use ledger::{
    LedgerError, Superblock,
    schema::{
        Block, Checkpoint, DecodedBlockstoreEntry, Reset, Signed, SuperblockSeal, blockstore,
    },
};
use nucleus::{
    KB,
    ledger::{ACCOUNTSDB_SNAPSHOT_FILE, BlockstorePosition},
    runtime::{BarrierHandle, BlockInput},
    shutdown::{Service, ShutdownHandle, ShutdownManager, ShutdownReason},
};
use solana_pubkey::Pubkey;
use tokio::{runtime, time};
use tracing::{info, warn};

use crate::{
    IO_TIMEOUT, MAX_RECONNECT_ATTEMPTS, RETRY_DELAY, ReplicationError, Result,
    metrics::{self, Operation},
    protocol::{
        self, Handshake, HandshakeRequest, HandshakeResponse, PROTO_VERSION, SnapshotMetadata,
    },
};

type ReplicationStream = BufReader<TcpStream>;

/// Authenticated work handed off in stream order. Metadata outside buffered work
/// can be applied without waiting for a subsequent block boundary.
pub(crate) enum ReplicationMessage {
    Block {
        entries: Vec<BlockEntry>,
        boundary: Signed<Block>,
    },
    Metadata(Metadata),
}

/// An ordered part of a complete block. Metadata splits transaction batches
/// because it must apply after earlier transactions and before later ones.
pub(crate) enum BlockEntry {
    Transactions(Vec<VerifiedTransaction>),
    Metadata(Metadata),
}

/// Signed state records that do not close an execution block. Ingest authenticates
/// them; the client applies them under an execution barrier.
pub(crate) enum Metadata {
    /// Check the persisted accounts against the seal and durably rotate the ledger.
    Superblock(Signed<SuperblockSeal>),
    /// Install recorded rent and features and clear mirrored volatile accounts.
    Reset(Signed<Reset>),
    /// Check persisted state without taking a snapshot or rotating the ledger.
    Checkpoint(Signed<Checkpoint>),
}

impl Metadata {
    fn authenticate(self, authority: &Pubkey) -> Result<Self> {
        let (verified, kind) = match &self {
            Self::Superblock(record) => (record.verify(authority), "superblock"),
            Self::Reset(record) => (record.verify(authority), "reset"),
            Self::Checkpoint(record) => (record.verify(authority), "checkpoint"),
        };
        if !verified {
            return Err(ReplicationError::InvalidSignature(kind));
        }
        Ok(self)
    }
}

/// Nonterminal exit of the blocking decoder for one connection.
pub(crate) enum IngestExit {
    /// The client loop dropped its receiver when stopping or after a terminal error.
    Stopped,
    /// The transport failed; any unhanded block was discarded.
    Disconnected(wincode::io::ReadError),
}

/// Buffers and verifies blocks on the socket thread. A rendezvous lets it read
/// ahead by one block while the client applies the previous one.
pub(crate) struct Ingest {
    /// Blocking stream for one authenticated connection.
    stream: ReplicationStream,
    /// Rendezvous handoff preserving decoded stream order.
    tx: Sender<ReplicationMessage>,
    /// Authority-bound verifier used before handing off a complete block.
    verifier: TransactionVerifier,
    /// Upstream signer trusted for blocks and metadata.
    authority: Pubkey,
}

/// Pulls a leader blockstore stream into an externally paced follower engine.
#[derive(Deref)]
pub struct ReplicationClient {
    /// Engine receiving replicated state.
    #[deref]
    engine: ExternalEngine,
    /// Leader endpoint reused for reconnects.
    addr: SocketAddr,
}

impl ReplicationClient {
    /// Starts the follower worker; connection failures are reported through shutdown management.
    pub fn spawn(
        addr: SocketAddr,
        engine: ExternalEngine,
        shutdown: &mut ShutdownManager,
    ) -> Result<()> {
        metrics::init();
        let client = Self { engine, addr };
        let rt = runtime::Builder::new_current_thread().enable_time().build()?;
        shutdown.spawn_native(Service::ReplicationClient, move |stop| {
            rt.block_on(client.serve(stop))
        })?;
        Ok(())
    }

    /// Reports the terminal client outcome to shutdown management.
    async fn serve(self, shutdown: ShutdownHandle) -> ShutdownReason {
        match self.run(&shutdown).await {
            Ok(position) => {
                info!(?position, "replication stopped at a durable cursor");
                ShutdownReason::Signalled
            }
            Err(ReplicationError::RestartRequired(slot)) => {
                info!(%slot, "replication client has requested node restart");
                ShutdownReason::RestartRequired
            }
            Err(ReplicationError::IngestPanicked) => ShutdownReason::Unexpected,
            Err(error) => ShutdownReason::Error(Box::new(error)),
        }
    }

    async fn run(self, shutdown: &ShutdownHandle) -> Result<BlockstorePosition> {
        loop {
            let (barrier, position) = self.resume().await?;
            let Some(stream) = self.reconnect(position, shutdown).await? else {
                return Ok(position);
            };
            drop(barrier);
            let connected = metrics::client_connection();

            let socket = stream.get_ref().try_clone()?;
            let (rx, ingest) = Ingest::spawn(stream, self.verifier(), self.authority())?;
            let applied = self.consume(shutdown, &rx).await;
            // Wake ingest whether it was waiting for the handoff or the socket.
            drop(rx);
            let _ = socket.shutdown(Shutdown::Both);
            let ingest = ingest.join();
            drop(connected);

            applied?;
            if let IngestExit::Disconnected(error) =
                ingest.map_err(|_| ReplicationError::IngestPanicked)??
                && !shutdown.requested()
            {
                warn!(%error, "replication stream disconnected");
            }
        }
    }

    /// Shutdown cannot interrupt an application once the handoff has been accepted.
    async fn consume(
        &self,
        shutdown: &ShutdownHandle,
        rx: &Receiver<ReplicationMessage>,
    ) -> Result<()> {
        while let Some(message) = tokio::select! {
            biased;
            _ = shutdown.signalled() => None,
            message = rx.recv_async() => message.ok(),
        } {
            self.apply(message).await?;
        }
        Ok(())
    }

    async fn apply(&self, message: ReplicationMessage) -> Result<()> {
        match message {
            ReplicationMessage::Block { entries, boundary } => {
                for entry in entries {
                    match entry {
                        BlockEntry::Transactions(transactions) => {
                            self.schedule(transactions).await?
                        }
                        BlockEntry::Metadata(metadata) => self.apply_metadata(metadata).await?,
                    }
                }
                self.engine.submit_block(BlockInput::Replay(boundary)).await?;
                Ok(())
            }
            ReplicationMessage::Metadata(metadata) => self.apply_metadata(metadata).await,
        }
    }

    async fn apply_metadata(&self, metadata: Metadata) -> Result<()> {
        // A successful schedule only queues transactions. State checks need them to have executed.
        let _guard = self.engine.barrier().await?;
        match metadata {
            Metadata::Superblock(expected) => {
                // Durably rotate before applying any more upstream work.
                let sealed = self.engine.finalize_superblock(Some(expected))?;
                sealed.await.map_err(LedgerError::AppenderResponseClosed)?;
            }
            Metadata::Reset(reset) => self.engine.append_reset(reset)?,
            Metadata::Checkpoint(checkpoint) => {
                // SAFETY: the barrier excludes account writes and metadata updates.
                unsafe { self.engine.checkpoint(Some(checkpoint)) }?;
            }
        }
        Ok(())
    }

    /// Schedules a verified batch in stream order.
    async fn schedule(&self, transactions: Vec<VerifiedTransaction>) -> Result<()> {
        for transaction in transactions {
            TransactionAccessor::verified(&self.engine, transaction).schedule().await?;
        }
        Ok(())
    }

    /// Syncs the cursor after the last accepted message and holds it stable for the handshake.
    async fn resume(&self) -> Result<(BarrierHandle, BlockstorePosition)> {
        let guard = self.barrier().await?;
        let superblocks = self.superblocks();
        superblocks.sync().await?;
        // Resume uses a byte offset in the reconstructed blockstore. The
        // source must serve only history written with the same encoding policy and codec.
        Ok((guard, superblocks.position()))
    }

    /// Retries transport establishment from one quiesced durable cursor.
    async fn reconnect(
        &self,
        position: BlockstorePosition,
        shutdown: &ShutdownHandle,
    ) -> Result<Option<ReplicationStream>> {
        let mut retry = time::interval(RETRY_DELAY);
        for attempt in 1..=MAX_RECONNECT_ATTEMPTS {
            tokio::select! {
                biased;
                _ = shutdown.signalled() => return Ok(None),
                _ = retry.tick() => {}
            }
            metrics::client_connection_attempt();
            // An accepted snapshot must finish sealing before reporting restart.
            match self.connect(position).await {
                Ok(stream) => {
                    info!(attempt, ?position, "replication stream connected");
                    return Ok(Some(stream));
                }
                Err(ReplicationError::IO(error)) => {
                    warn!(attempt, ?error, "replication reconnect failed");
                }
                Err(ReplicationError::StreamActive) => {
                    warn!(attempt, "previous replication stream is still active");
                }
                Err(error) => return Err(error),
            }
            retry.reset_after(RETRY_DELAY * attempt as u32);
        }
        Err(ReplicationError::ReconnectExhausted)
    }

    /// Authenticates one resume request and returns its blockstore stream.
    async fn connect(&self, position: BlockstorePosition) -> Result<ReplicationStream> {
        let _timer = metrics::time(Operation::ClientConnect);
        let mut connection = TcpStream::connect_timeout(&self.addr, IO_TIMEOUT)?;
        connection.set_read_timeout(Some(IO_TIMEOUT))?;
        connection.set_write_timeout(Some(IO_TIMEOUT))?;
        let request = HandshakeRequest { version: PROTO_VERSION, position };
        let handshake = Handshake::new(self.engine.signer(), request)?;
        protocol::write(&mut connection, &handshake)?;
        let handshake = protocol::read::<Handshake<HandshakeResponse>>(&mut connection)?;
        handshake.verify()?;
        let expected = self.engine.authority();
        if handshake.identity != expected {
            let message = format!(
                "unexpected replication server identity {}; expected {expected}",
                handshake.identity
            );
            return Err(ReplicationError::Handshake(message));
        }

        match handshake.payload {
            HandshakeResponse::Snapshot(meta) => {
                self.stage_snapshot(&mut connection, meta).await?;
                Err(ReplicationError::RestartRequired(
                    meta.superblock.payload.id,
                ))
            }
            HandshakeResponse::Stream(remote) => {
                info!(?position, ?remote, "replication handshake accepted");
                Ok(BufReader::with_capacity(256 * KB, connection))
            }
            HandshakeResponse::Err(message) => Err(ReplicationError::Handshake(message)),
            HandshakeResponse::StreamActive => Err(ReplicationError::StreamActive),
        }
    }

    /// Durably stages a snapshot and records its bootstrap seal.
    async fn stage_snapshot(
        &self,
        connection: &mut impl Read,
        meta: SnapshotMetadata,
    ) -> Result<()> {
        let _timer = metrics::time(Operation::ClientStageSnapshot);
        if !meta.superblock.verify(&self.authority()) {
            return Err(ReplicationError::InvalidSignature("superblock"));
        }
        let superblocks = self.engine.superblocks();
        let dir = Superblock::init_dir(superblocks.directory(), meta.superblock.payload.id + 1)?;
        let archive = dir.join(ACCOUNTSDB_SNAPSHOT_FILE);
        let temporary = dir.join(format!("{ACCOUNTSDB_SNAPSHOT_FILE}.tmp"));
        let mut file = File::options().write(true).create(true).truncate(true).open(&temporary)?;
        let written = io::copy(&mut connection.take(meta.len), &mut file)?;
        if written != meta.len {
            return Err(ReplicationError::Snapshot(meta.len, written));
        }
        file.sync_all()?;
        drop(file);
        fs::rename(temporary, archive)?;
        let sealed = superblocks.append(meta.superblock)?;
        sealed.await.map_err(LedgerError::AppenderResponseClosed)?;
        info!(?meta, "replication snapshot staged");
        Ok(())
    }
}

impl Ingest {
    /// Starts one blocking decoder for an authenticated connection.
    pub(crate) fn spawn(
        stream: ReplicationStream,
        verifier: TransactionVerifier,
        authority: Pubkey,
    ) -> Result<(Receiver<ReplicationMessage>, JoinHandle<Result<IngestExit>>)> {
        let (tx, rx) = flume::bounded(0);
        let ingest = Self { stream, tx, verifier, authority };
        let worker = thread::Builder::new()
            .name("replication-ingest".into())
            .spawn(move || ingest.run())?;
        Ok((rx, worker))
    }

    fn run(mut self) -> Result<IngestExit> {
        let mut decoder = blockstore::TransactionDecoder::default();
        let mut entries = Vec::new();
        let mut transactions = Vec::new();
        loop {
            let entry = match blockstore::decode(&mut self.stream) {
                Ok(entry) => decoder.decode_entry(entry)?,
                Err(wincode::error::ReadError::Io(error)) => {
                    return Ok(IngestExit::Disconnected(error));
                }
                Err(error) => return Err(wincode::Error::from(error).into()),
            };
            let metadata = match entry {
                DecodedBlockstoreEntry::Transaction(transaction) => {
                    transactions.push(transaction);
                    continue;
                }
                DecodedBlockstoreEntry::Block(boundary) => {
                    if !boundary.verify(&self.authority) {
                        return Err(ReplicationError::InvalidSignature("block"));
                    }
                    self.finish_transactions(&mut entries, &mut transactions)?;
                    let block = ReplicationMessage::Block {
                        entries: mem::take(&mut entries),
                        boundary,
                    };
                    if self.tx.send(block).is_err() {
                        return Ok(IngestExit::Stopped);
                    }
                    continue;
                }
                DecodedBlockstoreEntry::Superblock(record) => Metadata::Superblock(record),
                DecodedBlockstoreEntry::Reset(record) => Metadata::Reset(record),
                DecodedBlockstoreEntry::Checkpoint(record) => Metadata::Checkpoint(record),
            };
            let metadata = metadata.authenticate(&self.authority)?;
            // Send metadata between blocks immediately. Once transactions are buffered,
            // hold the metadata with them so it cannot overtake unsubmitted work.
            self.finish_transactions(&mut entries, &mut transactions)?;
            if !entries.is_empty() {
                entries.push(BlockEntry::Metadata(metadata));
            } else if self.tx.send(ReplicationMessage::Metadata(metadata)).is_err() {
                return Ok(IngestExit::Stopped);
            }
        }
    }

    fn finish_transactions(
        &self,
        entries: &mut Vec<BlockEntry>,
        transactions: &mut Vec<Vec<u8>>,
    ) -> Result<()> {
        if !transactions.is_empty() {
            let verified = self.verifier.verify(mem::take(transactions))?;
            entries.push(BlockEntry::Transactions(verified));
        }
        Ok(())
    }
}
