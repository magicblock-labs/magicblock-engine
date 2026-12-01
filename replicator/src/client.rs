use std::{
    fs::{self, File},
    io::{self, BufReader, Read},
    mem,
    net::{SocketAddr, TcpStream},
    thread::{self, JoinHandle},
};

use derive_more::Deref;
use engine::{
    Engine, EngineError, TransactionAccessor, TransactionVerifier, VerifiedTransaction,
    pacemaker::ExternalBlock,
};
use flume::{Receiver, Sender, TrySendError};
use ledger::{
    Superblock,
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
use tokio::{runtime, sync::mpsc::Sender as PacerSender, time};
use tracing::{info, warn};

use crate::{
    IO_TIMEOUT, MAX_RECONNECT_ATTEMPTS, RETRY_DELAY, ReplicationError, Result,
    metrics::{self, Operation},
    protocol::{
        self, Handshake, HandshakeRequest, HandshakeResponse, PROTO_VERSION, SnapshotMetadata,
    },
};

type ReplicationStream = BufReader<TcpStream>;

/// Transaction count that triggers a batch handoff to the async client loop.
const MAX_BATCH_TRANSACTIONS: usize = 128;
/// Payload-byte threshold for handing off a batch; one transaction may exceed it.
const MAX_BATCH_BYTES: usize = 128 * KB;

/// Consecutive transactions batched without crossing a block, seal, reset, or checkpoint.
#[derive(Default)]
struct TransactionsBatch {
    transactions: Vec<Vec<u8>>,
    bytes: usize,
}

impl TransactionsBatch {
    fn push(&mut self, transaction: Vec<u8>) {
        self.bytes = self.bytes.saturating_add(transaction.len());
        self.transactions.push(transaction);
    }

    fn is_full(&self) -> bool {
        self.transactions.len() >= MAX_BATCH_TRANSACTIONS || self.bytes >= MAX_BATCH_BYTES
    }
}

/// Ordered handoff from the blocking decoder to the async client loop.
pub(crate) enum ReplicationMessage {
    /// Raw transactions awaiting authority and signature verification.
    Unverified(Vec<Vec<u8>>),
    /// Transactions verified by the decoder while the client loop was busy.
    Verified(Vec<VerifiedTransaction>),
    /// Block boundary delivered after all preceding transaction batches.
    Block(Signed<Block>),
    /// Superblock seal delivered after all preceding transaction batches.
    Superblock(Signed<SuperblockSeal>),
    /// Volatile-state reset delivered after all preceding transaction batches.
    Reset(Signed<Reset>),
    /// Checksum checkpoint delivered after all preceding transaction batches.
    Checkpoint(Signed<Checkpoint>),
}

/// Nonterminal exit of the blocking decoder for one connection.
pub(crate) enum IngestExit {
    /// The client loop dropped its receiver after reaching a boundary or terminal error.
    Stopped,
    /// The transport failed after all decoded entries were handed to the client loop.
    Disconnected(wincode::io::ReadError),
}

/// Why the async client loop stopped consuming one connection.
enum ControlExit {
    /// Normal shutdown reached and flushed a validated block boundary.
    Boundary(BlockstorePosition),
    /// The decoder ended; its join result determines whether to reconnect or fail.
    HandoffClosed { draining: bool },
}

/// Decodes one connection and opportunistically verifies bounded transaction batches.
pub(crate) struct Ingest {
    /// Blocking stream for one authenticated connection.
    stream: ReplicationStream,
    /// Transactions accumulated until a batch threshold or non-transaction record.
    batch: TransactionsBatch,
    /// Rendezvous handoff preserving decoded stream order.
    tx: Sender<ReplicationMessage>,
    /// Authority-bound verifier used when the client loop cannot accept raw work.
    verifier: TransactionVerifier,
    /// Configured upstream signer for boundary and reset records.
    authority: Pubkey,
}

/// Pulls a leader blockstore stream into an externally paced follower engine.
#[derive(Deref)]
pub struct ReplicationClient {
    /// Engine receiving replicated state.
    #[deref]
    engine: Engine,
    /// Leader endpoint reused for reconnects.
    addr: SocketAddr,
    /// External block source for the follower pacemaker.
    pacer: PacerSender<ExternalBlock>,
}

impl ReplicationClient {
    /// Starts the follower worker; connection failures are reported through shutdown management.
    pub fn spawn(
        addr: SocketAddr,
        engine: Engine,
        pacer: PacerSender<ExternalBlock>,
        shutdown: &mut ShutdownManager,
    ) -> Result<()> {
        metrics::init();
        let shutdown = shutdown.handle(Service::ReplicationClient);
        let client = Self { engine, addr, pacer };
        let rt = runtime::Builder::new_current_thread().enable_time().build()?;
        thread::Builder::new()
            .name("replication-client".into())
            .spawn(move || rt.block_on(client.serve(shutdown)))?;
        Ok(())
    }

    /// Reports the terminal client outcome to shutdown management.
    async fn serve(self, mut shutdown: ShutdownHandle) {
        let reason = match self.run(&shutdown).await {
            Ok(position) => {
                info!(?position, "replication stopped at a durable boundary");
                ShutdownReason::Signalled
            }
            Err(ReplicationError::RestartRequired(slot)) => {
                info!(%slot, "replication client has requested node restart");
                ShutdownReason::RestartRequired
            }
            Err(error) => ShutdownReason::Error(Box::new(error)),
        };
        shutdown.terminate(reason);
    }

    /// Owns connection recovery and returns success only at a validated block boundary.
    async fn run(mut self, shutdown: &ShutdownHandle) -> Result<BlockstorePosition> {
        let (mut barrier, mut position) = self.resume().await?;
        let mut draining = false;
        loop {
            let stream = tokio::select! {
                biased;
                // Offline shutdown can release the resume barrier immediately.
                // A connected drain must still reach its next block boundary.
                _ = shutdown.signalled(), if !draining => return Ok(position),
                stream = self.reconnect(position) => stream?,
            };
            let connected = metrics::client_connection();
            drop(barrier);

            let (rx, ingest) = Ingest::spawn(stream, self.verifier(), self.authority())?;
            let control = self.consume(shutdown, &rx).await;
            drop(rx);
            let ingest = ingest.join().map_err(|_| ReplicationError::IngestPanicked)?;
            drop(connected);

            draining = match control? {
                ControlExit::Boundary(position) => return Ok(position),
                ControlExit::HandoffClosed { draining } => draining,
            };
            match ingest? {
                IngestExit::Disconnected(error) => {
                    warn!(%error, "replication stream disconnected");
                    (barrier, position) = self.resume().await?;
                }
                IngestExit::Stopped => return Err(ReplicationError::IngestStopped),
            }
        }
    }

    /// Applies one decoder's ordered stream, draining normal shutdown to the next block.
    async fn consume(
        &mut self,
        shutdown: &ShutdownHandle,
        rx: &Receiver<ReplicationMessage>,
    ) -> Result<ControlExit> {
        let verifier = self.verifier();
        let mut draining = shutdown.requested();
        loop {
            let message = tokio::select! {
                biased;
                message = rx.recv_async() => match message {
                    Ok(message) => message,
                    Err(_) => return Ok(ControlExit::HandoffClosed { draining }),
                },
                _ = shutdown.signalled(), if !draining => {
                    draining = true;
                    continue;
                },
            };
            match message {
                ReplicationMessage::Unverified(batch) => {
                    self.schedule(verifier.verify(batch)?).await?;
                }
                ReplicationMessage::Verified(batch) => self.schedule(batch).await?,
                ReplicationMessage::Block(block) => {
                    let (external, guard) = ExternalBlock::new(BlockInput::Replay(block));
                    self.pacer.send(external).await.map_err(EngineError::from)?;
                    time::timeout(IO_TIMEOUT, guard).await?.map_err(EngineError::from)?;
                    if draining {
                        let (_guard, position) = self.resume().await?;
                        return Ok(ControlExit::Boundary(position));
                    }
                }
                ReplicationMessage::Superblock(expected) => {
                    // The original seal arrives after its block. Quiesce before
                    // validating/exporting, and durably rotate before consuming more.
                    let _guard = self.engine.barrier().await?;
                    let sealed = self.engine.finalize_superblock(Some(expected))?;
                    sealed.await.map_err(EngineError::from)?;
                }
                ReplicationMessage::Reset(reset) => {
                    let _guard = self.engine.barrier().await?;
                    self.engine.append_reset(reset)?;
                }
                ReplicationMessage::Checkpoint(checkpoint) => {
                    let _guard = self.engine.barrier().await?;
                    // SAFETY: the execution barrier excludes writes and metadata updates.
                    unsafe { self.engine.checkpoint(Some(checkpoint)) }?;
                }
            }
        }
    }

    /// Schedules a verified batch in stream order.
    async fn schedule(&self, transactions: Vec<VerifiedTransaction>) -> Result<()> {
        for transaction in transactions {
            TransactionAccessor::verified(&self.engine, transaction).schedule().await?;
        }
        Ok(())
    }

    async fn resume(&self) -> Result<(BarrierHandle, BlockstorePosition)> {
        let guard = self.barrier().await?;
        self.superblocks().sync(false)?;
        // Resume uses a byte offset in the reconstructed blockstore. The
        // source must serve only history written with the same encoding policy and codec.
        Ok((guard, self.superblocks().position()))
    }

    /// Retries transport establishment from one quiesced durable cursor.
    async fn reconnect(&self, position: BlockstorePosition) -> Result<ReplicationStream> {
        for attempt in 1..=MAX_RECONNECT_ATTEMPTS {
            metrics::client_connection_attempt();
            match self.connect(position) {
                Ok(stream) => {
                    info!(attempt, ?position, "replication stream connected");
                    return Ok(stream);
                }
                Err(ReplicationError::IO(error)) => {
                    warn!(attempt, ?error, "replication reconnect failed");
                }
                Err(ReplicationError::StreamActive) => {
                    warn!(attempt, "previous replication stream is still active");
                }
                Err(error) => return Err(error),
            }
            let delay = RETRY_DELAY * attempt as u32;
            time::interval_at(time::Instant::now() + delay, delay).tick().await;
        }
        Err(ReplicationError::ReconnectExhausted)
    }

    /// Authenticates one resume request and returns its blockstore stream.
    fn connect(&self, position: BlockstorePosition) -> Result<ReplicationStream> {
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
                self.stage_snapshot(&mut connection, meta)?;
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
    fn stage_snapshot(&self, connection: &mut TcpStream, meta: SnapshotMetadata) -> Result<()> {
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
        superblocks.append(meta.superblock)?.recv().map_err(EngineError::from)?;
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
        let ingest = Self {
            stream,
            batch: Default::default(),
            tx,
            verifier,
            authority,
        };
        let worker = thread::Builder::new()
            .name("replication-ingest".into())
            .spawn(move || ingest.run())?;
        Ok((rx, worker))
    }

    /// Decodes until transport loss, terminal failure, or the client loop exits.
    fn run(mut self) -> Result<IngestExit> {
        let mut decoder = blockstore::TransactionDecoder::default();
        loop {
            let entry = match blockstore::decode(&mut self.stream) {
                Ok(entry) => entry,
                Err(wincode::error::ReadError::Io(error)) => {
                    if !self.flush()? {
                        return Ok(IngestExit::Stopped);
                    }
                    return Ok(IngestExit::Disconnected(error));
                }
                Err(error) => {
                    if !self.flush()? {
                        return Ok(IngestExit::Stopped);
                    }
                    return Err(wincode::Error::from(error).into());
                }
            };
            let message = match decoder.decode_entry(entry)? {
                DecodedBlockstoreEntry::Transaction(transaction) => {
                    self.batch.push(transaction);
                    if self.batch.is_full() && !self.flush()? {
                        return Ok(IngestExit::Stopped);
                    }
                    continue;
                }
                DecodedBlockstoreEntry::Block(block) => {
                    if !block.verify(&self.authority) {
                        return Err(ReplicationError::InvalidSignature("block"));
                    }
                    ReplicationMessage::Block(block)
                }
                DecodedBlockstoreEntry::Superblock(seal) => {
                    if !seal.verify(&self.authority) {
                        return Err(ReplicationError::InvalidSignature("superblock"));
                    }
                    ReplicationMessage::Superblock(seal)
                }
                DecodedBlockstoreEntry::Reset(reset) => {
                    if !reset.verify(&self.authority) {
                        return Err(ReplicationError::InvalidSignature("reset"));
                    }
                    ReplicationMessage::Reset(reset)
                }
                DecodedBlockstoreEntry::Checkpoint(checkpoint) => {
                    if !checkpoint.verify(&self.authority) {
                        return Err(ReplicationError::InvalidSignature("checkpoint"));
                    }
                    ReplicationMessage::Checkpoint(checkpoint)
                }
            };
            if !self.flush()? || self.tx.send(message).is_err() {
                return Ok(IngestExit::Stopped);
            }
        }
    }

    /// Hands raw work to a waiting client loop; otherwise verifies it here before
    /// blocking on delivery. Both paths preserve transaction and boundary order.
    fn flush(&mut self) -> Result<bool> {
        if self.batch.transactions.is_empty() {
            return Ok(true);
        }
        let batch = mem::take(&mut self.batch).transactions;
        match self.tx.try_send(ReplicationMessage::Unverified(batch)) {
            Ok(()) => Ok(true),
            Err(TrySendError::Full(ReplicationMessage::Unverified(batch))) => {
                let verified = self.verifier.verify(batch)?;
                Ok(self.tx.send(ReplicationMessage::Verified(verified)).is_ok())
            }
            Err(_) => Ok(false),
        }
    }
}
