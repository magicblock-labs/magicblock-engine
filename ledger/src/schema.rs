//! Ledger wire, event, and on-disk blockstore formats.
//!
//! The blockstore is a wincode stream of transaction records in execution order.
//! Block entries delimit the transactions that belong to each Solana-like
//! block, and a superblock seal terminates a truncatable group of blocks.
//! Execution details live in a separate file as a wincode header followed by
//! a zstd-compressed bitcode payload.

use std::{convert::Infallible, sync::Arc};

use bitcode::{Decode, Encode};
use derive_more::Deref;
use nucleus::Slot;
pub use nucleus::ledger::{Block, Checkpoint, Reset, Signed, SuperblockSeal};

use solana_pubkey::Pubkey;
use solana_signature::Signature;
use solana_transaction_error::TransactionResult;
use tokio::sync::oneshot;
use wincode::{SchemaRead, SchemaWrite};

use crate::index::{AccountPrefix, Span, account_prefix};

/// Byte offset into a ledger data file.
pub(crate) type Offset = u64;

/// Owned blockstore record in its stored representation.
pub type StoredBlockstoreEntry = BlockstoreEntry<Vec<u8>>;

/// A record with signed transaction bytes. `Infallible` rules out a compressed
/// payload without defining a second set of boundary records.
pub type DecodedBlockstoreEntry = BlockstoreEntry<Vec<u8>, Infallible>;

/// Bytes retained from a signature for compact indexing and deduplication.
pub const SIGNATURE_PREFIX_LEN: usize = 16;
/// Compact transaction identity shared by the ledger index and keeper cache.
/// Colliding prefixes intentionally identify the same transaction while retained.
pub type SignaturePrefix = [u8; SIGNATURE_PREFIX_LEN];

/// Returns the compact identity for a transaction signature.
pub fn signature_prefix(signature: &Signature) -> SignaturePrefix {
    let mut prefix = [0; SIGNATURE_PREFIX_LEN];
    prefix.copy_from_slice(&signature.as_array()[..SIGNATURE_PREFIX_LEN]);
    prefix
}

/// Largest encoded ledger entry representable by an index span.
pub const MAX_ENTRY_SIZE: usize = Span::MAX_SIZE as usize;

/// Largest decoded execution-details payload retained by the ledger.
///
/// Compressed execution records are normally only a few KiB, so 4 MiB leaves
/// substantial headroom while bounding decompression and bitcode decoding.
pub(crate) const MAX_EXECUTION_DETAILS_SIZE: usize = 4 * nucleus::MB;

/// Codec for entries in the blockstore stream.
///
/// Owned payloads may allocate up to [`MAX_ENTRY_SIZE`], rather than wincode's
/// smaller default. Writers enforce the encoded-size bound before reaching this
/// codec.
pub mod blockstore {
    use agave_transaction_view::MAX_MAGICBLOCK_TRANSACTION_SIZE;
    use zstd::{bulk::Decompressor, zstd_safe::get_frame_content_size};

    use super::{BlockstoreEntry, DecodedBlockstoreEntry, MAX_ENTRY_SIZE, StoredBlockstoreEntry};
    use crate::{LedgerError, Result};
    use wincode::{
        ReadResult, WriteResult,
        config::Configuration,
        io::{Reader, Writer},
    };

    /// Reads one complete record, leaving compressed transaction payloads as stored.
    pub fn decode<'de>(src: impl Reader<'de>) -> ReadResult<StoredBlockstoreEntry> {
        let config = Configuration::default().with_preallocation_size_limit::<MAX_ENTRY_SIZE>();
        wincode::config::deserialize_from(src, config)
    }

    /// Reusable decoder for dictionary-free transaction frames.
    #[derive(Default)]
    pub struct TransactionDecoder(Decompressor<'static>);

    impl TransactionDecoder {
        fn decompress(&mut self, frame: &[u8]) -> Result<Vec<u8>> {
            // Use the frame's size without letting it dictate an unbounded allocation.
            let size = get_frame_content_size(frame)
                .ok()
                .flatten()
                .filter(|size| (1..=MAX_MAGICBLOCK_TRANSACTION_SIZE as u64).contains(size))
                .ok_or(LedgerError::Corruption(
                    "invalid compressed transaction size",
                ))?;
            self.0
                .decompress(frame, size as usize)
                .map_err(LedgerError::TransactionCompression)
        }

        /// Restores transaction bytes and leaves boundary records unchanged.
        pub fn decode_entry(
            &mut self,
            entry: StoredBlockstoreEntry,
        ) -> Result<DecodedBlockstoreEntry> {
            use BlockstoreEntry::*;
            Ok(match entry {
                Transaction(bytes) => Transaction(bytes),
                CompressedTransaction(frame) => Transaction(self.decompress(&frame)?),
                Block(block) => Block(block),
                Superblock(seal) => Superblock(seal),
                Reset(reset) => Reset(reset),
                Checkpoint(checkpoint) => Checkpoint(checkpoint),
            })
        }
    }

    /// Writes one entry without changing the default blockstore wire encoding.
    pub(crate) fn encode(dst: impl Writer, entry: &BlockstoreEntry<&[u8]>) -> WriteResult<()> {
        let config = Configuration::default().with_preallocation_size_limit::<MAX_ENTRY_SIZE>();
        wincode::config::serialize_into(dst, entry, config)
    }
}

/// Work item sent to the ledger appender.
// Keep execution inline to avoid one allocation per append event.
#[allow(clippy::large_enum_variant)]
pub enum Event {
    /// Transaction bytes accepted for later execution indexing.
    Transaction(TransactionEntry),
    /// Runtime execution metadata and compact account descriptor for a
    /// previously appended transaction.
    Execution {
        /// Persisted execution metadata.
        execution: Execution,
        /// Account prefixes derived from the already parsed transaction.
        accounts: AccountIndex,
    },
    /// Same storage format as [`Self::Execution`], with metadata shared by a live observer.
    SharedExecution {
        /// Execution metadata shared with the live reader.
        execution: Arc<Execution>,
        /// Account prefixes derived from the already parsed transaction.
        accounts: AccountIndex,
    },
    /// Block boundary marker and block hash.
    Block(Signed<Block>),
    /// Seal the active superblock, adopt its transaction count, and rotate.
    Superblock {
        /// Identity, checksum, and transaction count for the sealed state.
        seal: Signed<SuperblockSeal>,
        /// Notified after the durable seal and successor rotation complete.
        response: oneshot::Sender<()>,
    },
    /// Volatile accounts were discarded at `Slot` after upstream synchronization was lost.
    Reset(Signed<Reset>),
    /// Publish a checksum checkpoint without rotating or forcing durability.
    Checkpoint(Signed<Checkpoint>),
    /// Flush pending appends without stopping the appender.
    Sync {
        /// Receives an acknowledgement after the append state is durable.
        response: oneshot::Sender<()>,
    },
    /// Flush all preceding appends and stop.
    Shutdown,
}

/// Raw transaction payload queued for blockstore append.
pub struct TransactionEntry {
    /// First transaction signature used for status and execution indexes.
    pub signature: Signature,
    /// Serialized sanitized transaction bytes shared with the appender.
    pub payload: Arc<Vec<u8>>,
    /// Try compression, keeping raw bytes unless the result is smaller.
    pub try_compress: bool,
}

/// Namespaced account prefixes needed to index one executed transaction.
///
/// Prefixes are intentionally opaque outside the ledger. Colliding eight-byte
/// prefixes share account-history results.
#[derive(Deref)]
pub struct AccountIndex(Vec<AccountPrefix>);

impl AccountIndex {
    /// Captures account prefixes from an already parsed transaction view.
    pub fn new(accounts: &[Pubkey]) -> Self {
        Self(accounts.iter().map(account_prefix).collect())
    }
}

/// One typed entry in the blockstore stream.
///
/// Variant order defines the on-disk tags; append new variants at the end.
#[derive(SchemaRead, SchemaWrite)]
pub enum BlockstoreEntry<T, C = T> {
    /// Delimits the preceding transactions as one block and stores its hash.
    Block(Signed<Block>),
    /// Serialized transaction bytes.
    Transaction(T),
    /// Superblock seal marker and snapshot checksum.
    Superblock(Signed<SuperblockSeal>),
    /// Marks a volatile-state reset in the durable replay stream.
    Reset(Signed<Reset>),
    /// Fresh persisted-state checksum at this stream position.
    Checkpoint(Signed<Checkpoint>),
    /// Serialized transaction bytes in one dictionary-free Zstd frame.
    CompressedTransaction(C),
}

/// Fixed execution prefix stored before the compressed bitcode payload.
#[derive(SchemaRead, SchemaWrite)]
pub struct ExecutionHeader {
    /// Transaction signature.
    pub signature: Signature,
    /// Runtime transaction error, if execution failed.
    pub result: TransactionResult<()>,
    /// Slot where the transaction executed.
    pub slot: Slot,
}

/// Complete transaction execution metadata.
pub struct Execution {
    /// Fixed prefix used for cheap signature and error reads.
    pub header: ExecutionHeader,
    /// Execution details, or `None` when omitted by the appender's size limit.
    pub details: Option<ExecutionDetails>,
}

/// Transaction execution details stored after the execution header.
#[derive(Encode, Decode)]
pub struct ExecutionDetails {
    /// Fee charged for the transaction.
    pub fee: u64,
    /// Lamport balances before and after execution, in transaction account order.
    pub balances: Balances,
    /// Log messages emitted during execution.
    pub logs: Arc<Vec<String>>,
    /// Cross-program invocation trace.
    pub cpi: Option<Vec<Cpis>>,
    /// Compute units consumed.
    pub compute_units: u64,
    /// Program return data, if any.
    pub return_data: Option<ReturnData>,
}

/// One cross-program invocation group.
#[derive(Encode, Decode)]
pub struct Cpis(pub Vec<Instruction>);

/// Runtime instruction metadata.
#[derive(Encode, Decode)]
pub struct Instruction {
    /// Compiled Solana instruction.
    pub compiled: CompiledInstruction,
    /// Invocation stack height; transaction-level instructions start at 1.
    pub stack_height: u8,
}

/// Compact compiled instruction form.
#[derive(Encode, Decode)]
pub struct CompiledInstruction {
    /// Program account index.
    pub program_index: u8,
    /// Account indexes referenced by the instruction.
    pub accounts: Vec<u8>,
    /// Opaque instruction data.
    pub data: Vec<u8>,
}

/// Program return data.
#[derive(Encode, Decode)]
pub struct ReturnData {
    /// Program that produced the return data.
    pub program: [u8; 32],
    /// Opaque return bytes.
    pub data: Arc<Vec<u8>>,
}

/// Pre/post balance vectors.
#[derive(Encode, Decode)]
pub struct Balances {
    /// Balances before execution.
    pub pre: Vec<u64>,
    /// Balances after execution.
    pub post: Vec<u64>,
}
