//! Ledger read-side worker implementation.

use std::{
    collections::HashMap,
    fs::File,
    io::{self, BufRead, BufReader, Read},
    ops::Range,
    os::unix::fs::FileExt,
    sync::{Arc, atomic::Ordering::Acquire},
};

use agave_transaction_view::transaction_view::TransactionView;
use bitcode::Buffer;
use flume::Receiver;
use nucleus::Slot;
use solana_signature::Signature;
use tracing::error;
use wincode::{Error, io::Cursor};
use zstd::bulk::Decompressor;

use crate::{
    Ledger, LedgerError, Result, Superblock, codec,
    index::{IndexReader, Span},
    metrics::{self, Operation},
    request::{
        AccountSignature, AccountSignaturesParams, AccountSignaturesPayload,
        AccountSignaturesReadResult, BlockDetails, BlockHistoryEntry, BlockParams, BlockPayload,
        BlockRangeParams, BlockRangePayload, BlockReadResult, BlockResponse, BlockWithSignatures,
        BlockWithTransactions, FullBlockInfo, ReadRequest, ReplayParams, ReplayPayload,
        TransactionPayload, TransactionReadResult, TransactionResponse, TransactionStatusPayload,
        TransactionStatusReadResult,
    },
    schema::{
        Block, BlockstoreEntry, DecodedBlockstoreEntry, Execution, ExecutionHeader,
        MAX_EXECUTION_DETAILS_SIZE, StoredBlockstoreEntry, blockstore, signature_prefix,
    },
};

/// Stateful ledger reader with reusable decoder buffers.
pub(crate) struct LedgerReader {
    /// Request stream shared by callers through `LedgerHandle`.
    rx: Receiver<ReadRequest>,
    /// Shared top-level ledger state.
    ledger: Arc<Ledger>,
    /// Zstd decoder with the execution-details dictionary.
    execution_decompressor: Decompressor<'static>,
    /// Dictionary-free blockstore transaction decoder.
    transaction_decoder: blockstore::TransactionDecoder,
    /// Scratch buffers reused across requests.
    buffers: ReadBuffers,
}

/// Decoded blockstore transaction paired with its durable execution index.
struct IndexedTransaction {
    transaction: Vec<u8>,
    signature: Signature,
    execution: Span,
}

impl LedgerReader {
    /// Creates a reader over `ledger`.
    pub(crate) fn new(ledger: Arc<Ledger>, rx: Receiver<ReadRequest>) -> Result<Self> {
        let mut buffers = ReadBuffers::default();
        buffers.details.resize(MAX_EXECUTION_DETAILS_SIZE, 0);
        Ok(Self {
            rx,
            ledger,
            execution_decompressor: codec::decompressor()?,
            transaction_decoder: Default::default(),
            buffers,
        })
    }

    /// Serves requests until the terminal request or the sender disconnects.
    pub(crate) fn run(mut self) {
        while let Ok(request) = self.rx.recv() {
            match request {
                ReadRequest::Shutdown => break,
                ReadRequest::Transaction(r) => {
                    let _timer = metrics::time(Operation::ReadTransaction);
                    let result = self.transaction(&r);
                    let _ = r.response.send(result);
                }
                ReadRequest::TransactionStatus(r) => {
                    let _timer = metrics::time(Operation::ReadTransactionStatus);
                    let result = self.transaction_status(&r);
                    let _ = r.response.send(result);
                }
                ReadRequest::AccountSignatures(r) => {
                    let _timer = metrics::time(Operation::ReadAccountSignatures);
                    let result = self.account_signatures(&r);
                    let _ = r.response.send(result);
                }
                ReadRequest::Block(r) => {
                    let _timer = metrics::time(Operation::ReadBlock);
                    let result = self.block(&r);
                    let _ = r.response.send(result);
                }
                ReadRequest::BlockRange(r) => {
                    let _timer = metrics::time(Operation::ReadBlockRange);
                    let result = self.blocks(&r);
                    let _ = r.response.send(result);
                }
                ReadRequest::Replay(r) => {
                    let _timer = metrics::time(Operation::Replay);
                    let result = self.replay(&r);
                    let _ = r.response.send(result);
                }
            }
        }
    }

    /// Reads a full transaction and its execution details.
    fn transaction(&mut self, request: &TransactionPayload) -> TransactionReadResult {
        for superblock in self.ledger.clone().iter() {
            if request.cancelled() {
                return Ok(None);
            }
            let index = IndexReader::new(&superblock.index);
            let Some(spans) = index.transaction(&request.params)? else {
                continue;
            };
            return Ok(Some(TransactionResponse {
                transaction: self.transaction_entry(&superblock, spans.blockstore)?,
                execution: self.execution(&superblock, spans.execution)?,
            }));
        }
        Ok(None)
    }

    /// Reads the status header for a transaction.
    fn transaction_status(
        &mut self,
        request: &TransactionStatusPayload,
    ) -> TransactionStatusReadResult {
        for superblock in self.ledger.clone().iter() {
            if request.cancelled() {
                return Ok(None);
            }
            let index = IndexReader::new(&superblock.index);
            let Some(spans) = index.transaction(&request.params)? else {
                continue;
            };
            return Ok(Some(self.header(&superblock, spans.execution)?.into()));
        }
        Ok(None)
    }

    /// Reads recent signatures that mention an account.
    fn account_signatures(
        &mut self,
        request: &AccountSignaturesPayload,
    ) -> AccountSignaturesReadResult {
        let AccountSignaturesParams { pubkey, limit, mut before, until } = request.params;
        let mut signatures = Vec::new();
        if limit == 0 {
            return Ok(signatures);
        }
        let mut blocktimes = HashMap::<Slot, i64>::new();
        for superblock in self.ledger.clone().iter() {
            if request.cancelled() {
                return Ok(signatures);
            }
            let index = IndexReader::new(&superblock.index);
            let mut upper = None;
            if let Some(signature) = &before {
                // Skip newest-first segments until `before`, then include every older segment.
                let Some(cutoff) = index.transaction(signature)? else {
                    continue;
                };
                upper.replace(cutoff.execution);
                before.take();
            }

            for result in index.accounts(&pubkey, upper) {
                let span = result?;
                let header = self.header(&superblock, span)?;
                let sig: Signature = header.signature;
                if let Some(signature) = until
                    && sig == signature
                {
                    return Ok(signatures);
                }
                // Several matching signatures can share a slot, so cache block timestamps per slot.
                let blocktime = match blocktimes.get(&header.slot) {
                    Some(time) => *time,
                    None => {
                        let time = self.blocktime(&superblock, &index, header.slot)?;
                        blocktimes.insert(header.slot, time);
                        time
                    }
                };
                signatures.push(AccountSignature {
                    signature: sig,
                    result: header.result,
                    slot: header.slot,
                    blocktime,
                });
                if signatures.len() >= limit {
                    return Ok(signatures);
                }
            }
        }
        Ok(signatures)
    }

    /// Reads a block with the requested transaction detail level.
    fn block(&mut self, request: &BlockPayload) -> BlockReadResult {
        let slot = request.params.slot;
        if !self.ledger.meta.range.contains(&slot) {
            return Ok(None);
        }

        let mut position = None;
        for superblock in self.ledger.clone().iter() {
            if request.cancelled() {
                return Ok(None);
            }
            if !superblock.meta.range.contains(&slot) {
                continue;
            }
            let index = IndexReader::new(&superblock.index);
            let Some(span) = index.block(slot)? else {
                return Ok(None);
            };
            position.replace((superblock, span));
            break;
        }
        let Some((superblock, span)) = position else { return Ok(None) };
        self.block_response(&superblock, request, span).map(Some)
    }

    /// Scans published blockstore entries without consulting ledger indexes.
    fn blocks(&mut self, request: &BlockRangePayload) -> Result<()> {
        let BlockRangeParams { range, tx } = &request.params;
        if range.is_empty() {
            return Ok(());
        }

        for superblock in self.ledger.clone().iter().rev() {
            if request.cancelled() || tx.is_closed() {
                return Ok(());
            }
            let start = superblock.meta.range.start.load(Acquire);
            let end = superblock.meta.range.end.load(Acquire);
            if start >= range.end || end < range.start {
                continue;
            }

            // Transactions precede their block boundary and do not carry a
            // slot, so only the current block's prefixes need buffering.
            let mut signatures = Vec::new();
            let decoder = &mut self.transaction_decoder;
            let complete = visit_blockstore(&superblock, 0, |entry| {
                use BlockstoreEntry::*;
                if request.cancelled() || tx.is_closed() {
                    return Ok(false);
                }
                match decoder.decode_entry(entry)? {
                    Transaction(transaction) => {
                        signatures.push(signature_prefix(&signature(&transaction)?));
                    }
                    Block(block) => {
                        if block.slot >= range.end {
                            return Ok(false);
                        }
                        if range.contains(&block.slot) {
                            let signatures = std::mem::take(&mut signatures);
                            let entry = BlockHistoryEntry { block: *block, signatures };
                            return Ok(tx.blocking_send(entry).is_ok());
                        }
                        signatures.clear();
                    }
                    Superblock(_) | Reset(_) | Checkpoint(_) => {}
                }
                Ok(true)
            })?;
            if !complete {
                return Ok(());
            }
        }
        Ok(())
    }

    /// Streams committed blockstore entries after the requested superblock in storage order.
    ///
    /// Replay reads only through each superblock's durable cursor and leaves execution,
    /// indexing, and state restoration to the consumer.
    fn replay(&mut self, request: &ReplayPayload) -> Result<()> {
        let ReplayParams { superblock, tx } = &request.params;
        for superblock in self.ledger.iter_after(*superblock) {
            let complete = visit_blockstore(&superblock, 0, |entry| {
                if request.cancelled() || tx.is_closed() {
                    return Ok(false);
                }
                Ok(tx.blocking_send(entry).is_ok())
            })?;
            if !complete {
                return Ok(());
            }
        }
        Ok(())
    }

    /// Reads the original signed bytes at an indexed transaction span.
    fn transaction_entry(&mut self, superblock: &Superblock, span: Span) -> Result<Vec<u8>> {
        let entry = self.blockstore_entry(superblock, span)?;
        let BlockstoreEntry::Transaction(transaction) = entry else {
            error!(
                superblock = superblock.id,
                "ledger index points to invalid transaction entry"
            );
            return Err(LedgerError::Corruption(
                "index points to invalid transaction entry",
            ));
        };
        Ok(transaction)
    }

    /// Reads and decodes a complete execution entry.
    fn execution(&mut self, superblock: &Superblock, span: Span) -> Result<Execution> {
        self.buffers.read_executions(superblock, span)?;
        let header = self.decode_header()?;
        let header_size = wincode::serialized_size(&header).map_err(Into::<Error>::into)? as usize;

        let compressed = &self.buffers.executions[header_size..];
        let size = self
            .execution_decompressor
            .decompress_to_buffer(compressed, self.buffers.details.as_mut_slice())?;
        let details = self.buffers.decoder.decode(&self.buffers.details[..size])?;
        Ok(Execution { header, details })
    }

    /// Reads and decodes one blockstore entry at an indexed span.
    fn blockstore_entry(
        &mut self,
        superblock: &Superblock,
        span: Span,
    ) -> Result<DecodedBlockstoreEntry> {
        self.buffers.read_blockstore(superblock, span)?;
        let entry = blockstore::decode(self.buffers.blockstore.as_slice()).map_err(Error::from)?;
        self.transaction_decoder.decode_entry(entry)
    }

    /// Builds the block response requested by the caller.
    fn block_response(
        &mut self,
        superblock: &Superblock,
        request: &BlockPayload,
        span: Span,
    ) -> Result<BlockResponse> {
        let BlockParams { slot, details } = request.params;
        let block = self.block_entry(superblock, slot, span)?;
        if matches!(details, BlockDetails::None) {
            return Ok(BlockResponse::Bare(block));
        }
        let index = IndexReader::new(&superblock.index);
        let body = self.indexed_transactions(superblock, &index, slot, span, Some(request))?;
        match details {
            BlockDetails::Full => {
                let transactions = body
                    .into_iter()
                    .map(|entry| {
                        let execution = self.execution(superblock, entry.execution)?;
                        let transaction = entry.transaction;
                        Ok(TransactionResponse { transaction, execution })
                    })
                    .collect::<Result<_>>()?;
                Ok(BlockResponse::Full(FullBlockInfo { block, transactions }))
            }
            BlockDetails::Transactions => {
                let transactions = body.into_iter().map(|entry| entry.transaction).collect();
                Ok(BlockResponse::WithTransactions(BlockWithTransactions {
                    block,
                    transactions,
                }))
            }
            BlockDetails::Signatures => {
                let signatures = body.into_iter().map(|entry| entry.signature).collect();
                Ok(BlockResponse::WithSignatures(BlockWithSignatures {
                    block,
                    signatures,
                }))
            }
            BlockDetails::None => Ok(BlockResponse::Bare(block)),
        }
    }

    /// Reads and validates an indexed block boundary.
    fn block_entry(&mut self, superblock: &Superblock, slot: Slot, span: Span) -> Result<Block> {
        let BlockstoreEntry::Block(block) = self.blockstore_entry(superblock, span)? else {
            error!(slot, "ledger index points to invalid block entry");
            return Err(LedgerError::Corruption(
                "index points to invalid block entry",
            ));
        };
        Ok(block.payload)
    }

    /// Decodes the indexed transactions preceding a block boundary.
    fn indexed_transactions(
        &mut self,
        superblock: &Superblock,
        index: &IndexReader<'_>,
        slot: Slot,
        span: Span,
        request: Option<&BlockPayload>,
    ) -> Result<Vec<IndexedTransaction>> {
        // Slots are contiguous, so the previous block boundary is `slot - 1`
        // when this is not the first possible slot.
        let previous = match slot.checked_sub(1) {
            Some(slot) => index.block(slot)?,
            None => None,
        };
        let start = match previous {
            Some(previous) => previous.offset() + previous.size(),
            None => 0,
        };
        self.buffers.read_blockstore_range(superblock, start..span.offset())?;
        let blockstore = self.buffers.blockstore.as_slice();
        let mut cursor = Cursor::new(blockstore);
        let mut transactions = Vec::new();
        while cursor.position() < blockstore.len() && request.is_none_or(|r| !r.cancelled()) {
            use BlockstoreEntry::*;
            let entry = blockstore::decode(&mut cursor).map_err(Error::from)?;
            let transaction = match self.transaction_decoder.decode_entry(entry)? {
                Transaction(transaction) => transaction,
                Reset(_) | Checkpoint(_) => continue,
                _ => {
                    error!(slot, "ledger blockstore includes invalid block entries");
                    return Err(LedgerError::Corruption(
                        "blockstore includes invalid block entries",
                    ));
                }
            };
            let signature = signature(&transaction)?;
            let Some(spans) = index.transaction(&signature)? else {
                continue;
            };
            transactions.push(IndexedTransaction {
                transaction,
                signature,
                execution: spans.execution,
            });
        }
        Ok(transactions)
    }

    /// Reads the timestamp from a block boundary entry.
    fn blocktime(
        &mut self,
        superblock: &Superblock,
        index: &IndexReader<'_>,
        slot: Slot,
    ) -> Result<i64> {
        let Some(span) = index.block(slot)? else {
            return Ok(0);
        };
        let entry = self.blockstore_entry(superblock, span)?;
        let BlockstoreEntry::Block(block) = entry else {
            return Ok(0);
        };
        Ok(block.payload.time)
    }

    /// Reads only the fixed execution header.
    fn header(&mut self, superblock: &Superblock, span: Span) -> Result<ExecutionHeader> {
        self.buffers.read_executions(superblock, span)?;
        self.decode_header()
    }

    /// Decodes the execution header currently loaded in the executions buffer.
    fn decode_header(&self) -> Result<ExecutionHeader> {
        let header = wincode::deserialize(self.buffers.executions.as_slice())
            .map_err(Into::<Error>::into)?;
        Ok(header)
    }
}

/// Reusable read buffers owned by one reader task.
#[derive(Default)]
struct ReadBuffers {
    /// Blockstore-file scratch bytes.
    blockstore: Vec<u8>,
    /// Executions-file scratch bytes.
    executions: Vec<u8>,
    /// Bitcode decoder state for execution details.
    decoder: Buffer,
    /// Decompressed execution-detail payload.
    details: Vec<u8>,
}

impl ReadBuffers {
    /// Reads blockstore-file bytes at `span` into the reusable buffer.
    fn read_blockstore(&mut self, superblock: &Superblock, span: Span) -> Result<()> {
        self.blockstore.resize(span.size() as usize, 0);
        superblock.blockstore.read_exact_at(&mut self.blockstore, span.offset())?;
        Ok(())
    }

    /// Reads executions-file bytes at `span` into the reusable buffer.
    fn read_executions(&mut self, superblock: &Superblock, span: Span) -> Result<()> {
        self.executions.resize(span.size() as usize, 0);
        superblock.executions.read_exact_at(&mut self.executions, span.offset())?;
        Ok(())
    }

    /// Reads a byte range from the blockstore file into the reusable buffer.
    fn read_blockstore_range(&mut self, superblock: &Superblock, range: Range<u64>) -> Result<()> {
        self.blockstore.resize((range.end - range.start) as usize, 0);
        superblock.blockstore.read_exact_at(&mut self.blockstore, range.start)?;
        Ok(())
    }
}

pub(crate) fn signature(transaction: &[u8]) -> Result<Signature> {
    TransactionView::try_new_unsanitized(transaction)
        .map(|transaction| transaction.signatures()[0])
        .map_err(Into::into)
}

// SAFETY: `LedgerReader` is moved into one background thread and keeps its
// decoder and decompressor state on that thread for the reader lifetime.
unsafe impl Send for LedgerReader {}

impl Ledger {
    /// Reads the first signature of each transaction after the last block boundary.
    /// The sequencer uses these to restore the hash of an unfinished block before
    /// accepting new transactions.
    pub fn block_signatures(&self) -> Result<Vec<Signature>> {
        let superblock = self
            .superblock(self.meta.head())
            .ok_or(LedgerError::Corruption("active superblock missing"))?;
        // Publishing a block precedes indexing it. Start after the last indexed
        // boundary, then let the visitor account for any newer boundaries in the file.
        let slot = superblock.meta.range.end.load(Acquire);
        let offset = IndexReader::new(&superblock.index)
            .block_at_or_before(slot)?
            .map_or(0, |span| span.offset() + span.size());

        let mut signatures = Vec::new();
        let mut decoder = blockstore::TransactionDecoder::default();
        visit_blockstore(&superblock, offset, |entry| {
            match decoder.decode_entry(entry)? {
                DecodedBlockstoreEntry::Transaction(bytes) => signatures.push(signature(&bytes)?),
                DecodedBlockstoreEntry::Block(_) => signatures.clear(),
                _ => {}
            }
            Ok(true)
        })?;
        Ok(signatures)
    }
}

/// Reads sequentially without changing the shared file offset. Each scan can
/// advance independently, even when readers use the same open file.
struct BlockstoreScan<'a> {
    file: &'a File,
    offset: u64,
}

impl Read for BlockstoreScan<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let read = self.file.read_at(buf, self.offset)?;
        self.offset += read as u64;
        Ok(read)
    }
}

/// Visits published entries in one superblock until EOF or the visitor stops.
fn visit_blockstore(
    superblock: &Superblock,
    offset: u64,
    mut visit: impl FnMut(StoredBlockstoreEntry) -> Result<bool>,
) -> Result<bool> {
    let remaining = superblock.blockstore_len().checked_sub(offset).ok_or(
        LedgerError::Corruption("block index past the published cursor"),
    )?;
    if remaining == 0 {
        return Ok(true);
    }
    let scan = BlockstoreScan {
        file: &superblock.blockstore,
        offset,
    };
    let mut reader = BufReader::new(scan.take(remaining));
    while !reader.fill_buf()?.is_empty() {
        let entry = blockstore::decode(&mut reader).map_err(Error::from)?;
        if !visit(entry)? {
            return Ok(false);
        }
    }
    Ok(true)
}
