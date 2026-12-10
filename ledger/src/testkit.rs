//! Offline test helpers for inspecting a stopped ledger without running recovery.

use std::{
    collections::{HashMap, HashSet},
    fs::File,
    io::{self, BufRead, BufReader, Read},
    mem::offset_of,
    os::unix::fs::FileExt,
    path::Path,
};

use solana_signature::Signature;
use solana_transaction_error::TransactionResult;
use zstd::{dict::DecoderDictionary, stream::read::Decoder};

use crate::{
    LEDGER_META, LedgerError, Result, Superblock, VERSION,
    appender::{BLOCKSTORE_DB, EXECUTIONS_DB, SUPERBLOCK_META},
    codec::DICTIONARY,
    index::Index,
    reader::signature,
    schema::{DecodedBlockstoreEntry, ExecutionHeader, blockstore},
    storage::{LedgerMeta, SuperblockMeta},
};

/// Evidence from the published data files, independent of the history index.
#[derive(Debug)]
pub struct PublishedLedger {
    /// The oldest retained superblock.
    pub first: u64,
    /// The active superblock at the cut. Earlier retained segments finished sealing.
    pub head: u64,
    /// Matching transactions in ledger order.
    pub transactions: Vec<PublishedTransaction>,
}

/// One published input and the separately published evidence of its outcome.
#[derive(Debug)]
pub struct PublishedTransaction {
    /// First signature of the original transaction.
    pub signature: Signature,
    /// Segment containing the transaction.
    pub superblock: u64,
    /// Missing if the process stopped between publishing the two file cursors.
    pub result: Option<TransactionResult<()>>,
}

/// Reads only the published history of a stopped process. Never opens the index
/// or initializes files; preallocated bytes beyond either cursor are not evidence.
pub fn inspect_published(path: &Path, signatures: &HashSet<Signature>) -> Result<PublishedLedger> {
    let meta = File::open(path.join(LEDGER_META))?;
    let head = read_word(&meta, offset_of!(LedgerMeta, head))?;
    let retained = read_word(&meta, offset_of!(LedgerMeta, superblocks))?;
    if !(1..=head).contains(&retained) {
        return Err(LedgerError::Corruption("invalid retained superblock range"));
    }
    let first = head - retained + 1;
    let mut transactions = Vec::new();
    let mut decoder = blockstore::TransactionDecoder::default();
    let dictionary = DecoderDictionary::copy(DICTIONARY);
    for id in first..=head {
        let dir = path.join(Superblock::name(id));
        let meta = File::open(dir.join(SUPERBLOCK_META))?;
        let version = read_word(&meta, offset_of!(SuperblockMeta, version))?;
        if !matches!(version, 1 | VERSION) {
            return Err(LedgerError::UnsupportedVersion(version));
        }
        let blockstore = read_word(&meta, offset_of!(SuperblockMeta, cursors.blockstore))?;
        let executions = read_word(&meta, offset_of!(SuperblockMeta, cursors.executions))?;
        let mut outcomes = HashMap::new();
        let mut reader = published_file(&dir.join(EXECUTIONS_DB), executions)?;
        while !reader.fill_buf()?.is_empty() {
            let header: ExecutionHeader =
                wincode::deserialize_from(&mut reader).map_err(wincode::Error::from)?;
            // The details are irrelevant, but each header is followed by one frame.
            let mut details =
                Decoder::with_prepared_dictionary(&mut reader, &dictionary)?.single_frame();
            io::copy(&mut details, &mut io::sink())?;
            if signatures.contains(&header.signature) {
                outcomes.insert(header.signature, header.result);
            }
        }

        let mut reader = published_file(&dir.join(BLOCKSTORE_DB), blockstore)?;
        while !reader.fill_buf()?.is_empty() {
            let entry = blockstore::decode(&mut reader).map_err(wincode::Error::from)?;
            if let DecodedBlockstoreEntry::Transaction(bytes) = decoder.decode_entry(entry)? {
                let signature = signature(&bytes)?;
                if signatures.contains(&signature) {
                    transactions.push(PublishedTransaction {
                        signature,
                        superblock: id,
                        result: outcomes.remove(&signature),
                    });
                }
            }
        }
        if !outcomes.is_empty() {
            return Err(LedgerError::Corruption(
                "published execution without a transaction",
            ));
        }
    }
    Ok(PublishedLedger { first, head, transactions })
}

/// Simulates dropping all active-head index batches while leaving both data
/// files, their cursors, and the sealed indexes unchanged. Use on a closed fixture.
pub fn discard_head_index(path: &Path) -> Result<()> {
    let meta = File::open(path.join(LEDGER_META))?;
    let head = read_word(&meta, offset_of!(LedgerMeta, head))?;
    let index = Index::new(path)?;
    index.delete(index.keyspace(head)?)
}

fn read_word(file: &File, offset: usize) -> io::Result<u64> {
    let mut bytes = [0; size_of::<u64>()];
    file.read_exact_at(&mut bytes, offset as u64)?;
    Ok(u64::from_ne_bytes(bytes))
}

fn published_file(path: &Path, len: u64) -> Result<BufReader<io::Take<File>>> {
    let file = File::open(path)?;
    if file.metadata()?.len() < len {
        return Err(LedgerError::Corruption("published cursor exceeds the file"));
    }
    Ok(BufReader::new(file.take(len)))
}
