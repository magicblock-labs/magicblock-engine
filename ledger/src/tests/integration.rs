//! End-to-end tests over the append→seal→read pipeline.
//!
//! Each test drives real [`Event`]s through the [`LedgerAppender`] and reads
//! them back through the [`LedgerReader`] without starting the service pool.
//! Single-response readers run synchronously on the test thread; replay uses a
//! worker thread so the test can drain its bounded channel concurrently.
//! Transactions are genuine wincode-serialized Solana transactions so the
//! execution descriptors and the reader's block reconstruction exercise the
//! real codecs.
//!
//! The appender publishes data cursors and queues the index commit at a block
//! boundary, so every append batch here ends with a `Block`; that also mirrors
//! how a caller must frame writes.

use std::{
    env,
    process::Command,
    sync::{Arc, atomic::Ordering::Acquire},
    thread,
    time::Duration,
};

use agave_transaction_view::transaction_view::TransactionView;
use nucleus::{
    MB, Slot,
    ledger::{Block, Signed, SuperblockSeal},
    shutdown::ShutdownManager,
    testkit::{TempDir, init_tracing, tempdir, transaction},
};
use solana_pubkey::Pubkey;
use solana_signature::Signature;
use solana_transaction_error::{TransactionError, TransactionResult};
use tokio::sync::{mpsc, oneshot, watch};

use crate::{
    Ledger,
    appender::{LedgerAppender, SIZE_CHECK_FREQUENCY},
    indexer::{IndexerHandle, LedgerIndexer},
    reader::LedgerReader,
    request::{
        AccountSignature, AccountSignaturesParams, BlockDetails, BlockHistoryEntry, BlockParams,
        BlockRangeParams, BlockResponse, ReadRequest, ReplayParams, RequestPayload,
        TransactionResponse,
    },
    schema::{
        AccountIndex, Balances, Event, Execution, ExecutionDetails, ExecutionHeader,
        StoredBlockstoreEntry, TransactionEntry, signature_prefix,
    },
};

/// Fresh ledger on a throwaway directory; the `TempDir` must outlive the ledger.
///
/// `size_limit` gates retention: `u64::MAX` disables it, `0` forces `truncate`
/// to run at every block boundary (the whole ledger filesystem always counts as
/// "over budget").
fn ledger(size_limit: u64) -> (TempDir, Arc<Ledger>) {
    init_tracing();
    let dir = tempdir();
    let ledger = Arc::new(Ledger::new(dir.path().to_owned(), size_limit).unwrap());
    (dir, ledger)
}

/// Starts an index worker for an appender test.
fn indexer(ledger: &Arc<Ledger>) -> IndexerHandle {
    let (tx, rx) = flume::bounded(2_048);
    let indexer = LedgerIndexer::new(ledger.clone(), rx).unwrap();
    thread::spawn(move || indexer.run().unwrap());
    IndexerHandle::new(tx)
}

/// Feeds `events` through a freshly opened appender and runs it to completion.
///
/// The appender resumes from on-disk cursors, so successive calls model both
/// continued appends and a restart of the write side.
fn append(ledger: &Arc<Ledger>, events: Vec<Event>) {
    let (tx, rx) = flume::bounded(events.len() + 1);
    let (position, _) = watch::channel(ledger.published_position());
    for event in events {
        tx.send(event).unwrap();
    }
    tx.send(Event::Shutdown).unwrap();
    let indexer = indexer(ledger);
    let ledger = ledger.clone();
    thread::spawn(move || LedgerAppender::run(ledger, rx, position, indexer))
        .join()
        .unwrap()
        .unwrap();
}

/// Builds the compact account descriptor from a genuine transaction fixture.
fn account_index(payload: &Arc<Vec<u8>>) -> AccountIndex {
    let view = TransactionView::try_new_unsanitized(payload.clone()).unwrap();
    AccountIndex::new(view.static_account_keys())
}

/// After process exit before synchronization, the sealed block remains queryable
/// and the published but unindexed block can be replayed from the blockstore.
#[tokio::test]
async fn test_process_crash_recovers_buffered_block() {
    const CHILD_LEDGER: &str = "LEDGER_CRASH_TEST_DIR";
    const CRASH_EXIT_CODE: i32 = 77;

    if let Some(directory) = env::var_os(CHILD_LEDGER) {
        let ledger = Arc::new(Ledger::new(directory.into(), u64::MAX).unwrap());
        block_of(&ledger, 1, 1);
        append(&ledger, vec![seal(&ledger, 1)]);

        let (signature, payload) = transaction(&[Pubkey::new_unique()]);
        let [transaction, execution] = recorded(signature, payload, 2);
        let block = Event::Block(Signed {
            payload: Block::new(2, 200),
            signature: Signature::default(),
        });
        let (append_tx, append_rx) = flume::unbounded();
        for event in [transaction, execution, block] {
            append_tx.send(event).unwrap();
        }

        // Leave both channels open. The unpolled index queue fills with the
        // transaction, so the appender cannot proceed past the block publication.
        let (index_tx, _index_rx) = flume::bounded(1);
        let (position, mut published) = watch::channel(ledger.published_position());
        thread::spawn(move || {
            LedgerAppender::run(ledger, append_rx, position, IndexerHandle::new(index_tx)).unwrap();
        });
        tokio::time::timeout(Duration::from_secs(5), published.changed())
            .await
            .expect("buffered block cursor was not published")
            .expect("appender stopped before publishing the buffered block");
        std::process::exit(CRASH_EXIT_CODE);
    }

    let dir = tempdir();
    let status = Command::new(env::current_exe().unwrap())
        .args([
            "--exact",
            "tests::integration::test_process_crash_recovers_buffered_block",
            "--nocapture",
        ])
        .env(CHILD_LEDGER, dir.path())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(CRASH_EXIT_CODE));

    let ledger = Arc::new(Ledger::new(dir.path().to_owned(), u64::MAX).unwrap());
    assert!(read_block(&ledger, 1, BlockDetails::None).await.is_some());
    assert!(read_block(&ledger, 2, BlockDetails::None).await.is_none());
    let entries = replay(&ledger, 1).await;
    assert!(matches!(
        entries.as_slice(),
        [StoredBlockstoreEntry::Transaction(_), StoredBlockstoreEntry::Block(block)] if block.slot == 2
    ));
}

/// Execution metadata carrying a recognizable `fee`/`logs` for read assertions.
fn execution(signature: Signature, slot: Slot, result: TransactionResult<()>) -> Execution {
    Execution {
        header: ExecutionHeader { signature, result, slot },
        details: Some(ExecutionDetails {
            fee: slot * 1000,
            balances: Balances { pre: vec![1], post: vec![2] },
            logs: Arc::new(vec![format!("log for {slot}")]),
            cpi: None,
            compute_units: slot * 7,
            return_data: None,
        }),
    }
}

/// Builds a complete execution event from one transaction fixture.
fn executed(
    signature: Signature,
    payload: &Arc<Vec<u8>>,
    slot: Slot,
    result: TransactionResult<()>,
) -> Event {
    Event::Execution {
        execution: execution(signature, slot, result),
        accounts: account_index(payload),
    }
}

/// Queues a raw transaction fixture without applying the compression policy.
fn queued(signature: Signature, payload: Arc<Vec<u8>>) -> Event {
    Event::Transaction(TransactionEntry {
        signature,
        payload,
        try_compress: false,
    })
}

/// The `Transaction` + paired `Execution` events that record one transaction in
/// a block at `slot` (execution result `Ok`).
fn recorded(sig: Signature, payload: Arc<Vec<u8>>, slot: Slot) -> [Event; 2] {
    let execution = executed(sig, &payload, slot, Ok(()));
    [queued(sig, payload), execution]
}

/// Ends superblock `id` and rotates the writer to the next one.
fn seal(ledger: &Ledger, id: u64) -> Event {
    let (response, _) = oneshot::channel();
    Event::Superblock {
        seal: Signed {
            payload: SuperblockSeal {
                checksum: 0,
                id,
                transactions: ledger.meta.transactions.load(Acquire),
            },
            signature: Default::default(),
        },
        response,
    }
}

/// Serves one read request on a reader run synchronously on the test thread.
///
/// `wrap` is the `ReadRequest` variant to route `params` through — the variants
/// are tuple constructors, so `read(&ledger, sig, ReadRequest::Transaction)`
/// names the request and infers both the parameter and response types. The
/// reader terminates as soon as the single queued request is served.
async fn read<P, R>(
    ledger: &Arc<Ledger>,
    params: P,
    wrap: impl FnOnce(RequestPayload<P, R>) -> ReadRequest,
) -> R {
    let (payload, handle) = RequestPayload::new(params);
    let (tx, reader_rx) = flume::bounded(1);
    tx.send(wrap(payload)).unwrap();
    drop(tx);
    LedgerReader::new(ledger.clone(), reader_rx).unwrap().run();
    handle.recv().await.unwrap()
}

/// Reads a full transaction by signature.
async fn read_transaction(ledger: &Arc<Ledger>, sig: Signature) -> Option<TransactionResponse> {
    read(ledger, sig, ReadRequest::Transaction).await.unwrap()
}

/// Reads a block at the requested detail level.
async fn read_block(
    ledger: &Arc<Ledger>,
    slot: Slot,
    details: BlockDetails,
) -> Option<BlockResponse> {
    read(ledger, BlockParams { slot, details }, ReadRequest::Block).await.unwrap()
}

/// Signatures of the block at `slot`; panics if the read returns any other
/// variant or nothing.
async fn block_signatures(ledger: &Arc<Ledger>, slot: Slot) -> Vec<Signature> {
    match read_block(ledger, slot, BlockDetails::Signatures).await {
        Some(BlockResponse::WithSignatures(b)) => b.signatures,
        _ => panic!("expected signatures response for slot {slot}"),
    }
}

/// Streams every replayed blockstore entry after `superblock`.
///
/// The reader runs on its own thread while the test drains the channel, so a
/// small mpsc buffer never deadlocks the `blocking_send` in the replay loop.
async fn replay(ledger: &Arc<Ledger>, superblock: u64) -> Vec<StoredBlockstoreEntry> {
    let (tx, mut rx) = mpsc::channel(4);
    let (payload, handle) = RequestPayload::new(ReplayParams { superblock, tx });
    let (reader_tx, reader_rx) = flume::bounded(1);
    reader_tx.send(ReadRequest::Replay(payload)).unwrap();
    drop(reader_tx);
    let ledger = ledger.clone();
    let worker = thread::spawn(move || {
        LedgerReader::new(ledger, reader_rx).unwrap().run();
    });
    let mut entries = Vec::new();
    while let Some(entry) = rx.recv().await {
        entries.push(entry);
    }
    handle.recv().await.unwrap().unwrap();
    worker.join().unwrap();
    entries
}

/// Collects the bounded production block stream for assertions.
async fn block_range(ledger: &Arc<Ledger>, range: std::ops::Range<Slot>) -> Vec<BlockHistoryEntry> {
    let (tx, mut rx) = mpsc::channel(4);
    let (payload, handle) = RequestPayload::new(BlockRangeParams { range, tx });
    let (reader_tx, reader_rx) = flume::bounded(1);
    reader_tx.send(ReadRequest::BlockRange(payload)).unwrap();
    drop(reader_tx);
    let ledger = ledger.clone();
    let worker = thread::spawn(move || {
        LedgerReader::new(ledger, reader_rx).unwrap().run();
    });
    let mut blocks = Vec::new();
    while let Some(block) = rx.recv().await {
        blocks.push(block);
    }
    handle.recv().await.unwrap().unwrap();
    worker.join().unwrap();
    blocks
}

/// Appends one block at `slot` whose transactions touch `accounts` — one
/// single-account transaction per entry, each paired with its execution —
/// and returns their signatures in append order.
fn block_touching(ledger: &Arc<Ledger>, slot: Slot, accounts: &[Pubkey]) -> Vec<Signature> {
    let mut events = Vec::new();
    let mut signatures = Vec::new();
    for account in accounts {
        let (sig, payload) = transaction(&[*account]);
        events.extend(recorded(sig, payload, slot));
        signatures.push(sig);
    }
    events.push(Event::Block(Signed {
        payload: Block::new(slot, slot as i64 * 100),
        signature: Default::default(),
    }));
    append(ledger, events);
    signatures
}

/// [`block_touching`] with `count` transactions over distinct fresh accounts,
/// for tests that care about the block, not about who it touches.
fn block_of(ledger: &Arc<Ledger>, slot: Slot, count: usize) -> Vec<Signature> {
    let accounts: Vec<Pubkey> = (0..count).map(|_| Pubkey::new_unique()).collect();
    block_touching(ledger, slot, &accounts)
}

// A transaction and its execution written in one block come back whole through
// every read surface: full transaction bytes, decompressed execution details,
// and the cheap status header — the core append→index→read roundtrip.
#[tokio::test]
async fn test_transaction_roundtrip() {
    let (_dir, ledger) = ledger(u64::MAX);
    let account = Pubkey::new_unique();
    let (sig, bytes) = transaction(&[account; 256]);

    let events = vec![
        Event::Transaction(TransactionEntry {
            signature: sig,
            payload: bytes.clone(),
            try_compress: true,
        }),
        executed(sig, &bytes, 5, Ok(())),
        Event::Block(Signed {
            payload: Block::new(5, 500),
            signature: Default::default(),
        }),
    ];
    append(&ledger, events);
    assert!(matches!(
        replay(&ledger, 0).await.first(),
        Some(StoredBlockstoreEntry::CompressedTransaction(_))
    ));

    let response = read_transaction(&ledger, sig).await.expect("transaction present");
    assert_eq!(response.transaction, *bytes);
    assert_eq!(response.execution.header.slot, 5);
    let details = response.execution.details.expect("details decompressed");
    assert_eq!(details.fee, 5000);
    assert_eq!(details.logs.as_slice(), &["log for 5".to_string()]);

    let status = read(&ledger, sig, ReadRequest::TransactionStatus)
        .await
        .unwrap()
        .expect("status present");
    assert_eq!(status.slot, 5);
    assert!(status.result.is_ok());
    let history = read(
        &ledger,
        AccountSignaturesParams {
            pubkey: account,
            limit: 10,
            before: None,
            until: None,
        },
        ReadRequest::AccountSignatures,
    )
    .await
    .unwrap();
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].signature, sig);

    // An unknown signature resolves to nothing on both surfaces.
    let missing = Signature::from([9; 64]);
    assert!(read_transaction(&ledger, missing).await.is_none());
    let status = read(&ledger, missing, ReadRequest::TransactionStatus).await.unwrap();
    assert!(status.is_none(), "unknown signature has no status");
}

/// The ledger sends its own terminal event with no Keeper finalizer, even if a
/// caller still owns the append sender. The final cursor stays available after
/// the stream closes, and the join includes the index fence.
#[tokio::test]
async fn test_final_sync_commits_queued_index_work() {
    let dir = tempdir();
    let mut shutdown = ShutdownManager::default();
    let ledger = Ledger::init(dir.path(), u64::MAX, &mut shutdown).unwrap();
    let mut positions = ledger.subscribe_positions();
    let initial = *positions.borrow();
    let (sig, payload) = transaction(&[Pubkey::new_unique()]);
    for event in recorded(sig, payload, 7) {
        ledger.appender.send(event).unwrap();
    }

    let reason = tokio::time::timeout(Duration::from_secs(5), shutdown.terminate())
        .await
        .expect("the retained ledger handle must not prevent shutdown");
    assert_eq!(reason.exit_code(), 0, "{reason:?}");
    assert!(ledger.appender.is_disconnected());
    assert!(ledger.reader.is_disconnected());
    positions.changed().await.unwrap();
    assert!(*positions.borrow_and_update() > initial);
    assert!(positions.changed().await.is_err());
    assert!(read_transaction(&ledger, sig).await.is_some());
}

/// Proves large raw entries round-trip and decompression rejects truncated
/// frames and payloads above the existing private transaction size limit.
#[tokio::test]
async fn test_large_transaction_roundtrip() {
    let (_dir, ledger) = ledger(u64::MAX);
    let (sig, transaction) = transaction(&[Pubkey::new_unique()]);
    let mut payload = (*transaction).clone();
    payload.resize(10 * MB + 1, 0);
    let payload = Arc::new(payload);

    let events = vec![
        queued(sig, payload.clone()),
        Event::Block(Signed {
            payload: Block::new(1, 0),
            signature: Default::default(),
        }),
    ];
    append(&ledger, events);

    let entries = replay(&ledger, 0).await;
    match entries.first() {
        Some(StoredBlockstoreEntry::Transaction(transaction)) => {
            assert_eq!(transaction, payload.as_ref());
        }
        _ => panic!("expected replayed transaction entry"),
    }

    let frame = zstd::bulk::compress(&payload, -1).unwrap();
    let mut decoder = crate::schema::blockstore::TransactionDecoder::default();
    let mut decode_frame =
        |bytes| decoder.decode_entry(StoredBlockstoreEntry::CompressedTransaction(bytes));
    assert!(decode_frame(frame[..frame.len() - 1].to_vec()).is_err());
    assert!(matches!(
        decode_frame(frame).unwrap(),
        crate::schema::DecodedBlockstoreEntry::Transaction(bytes) if bytes == *payload
    ));
    let oversized = vec![0; agave_transaction_view::MAX_MAGICBLOCK_TRANSACTION_SIZE + 1];
    let frame = zstd::bulk::compress(&oversized, -1).unwrap();
    assert!(decode_frame(frame).is_err());
}

// Only paired transaction and execution records are indexed. An unpaired
// transaction remains in the raw blockstore but is absent from indexed queries;
// an execution without a pending transaction is dropped.
#[tokio::test]
async fn test_pending_requires_execution() {
    let (_dir, ledger) = ledger(u64::MAX);
    let (indexed, indexed_bytes) = transaction(&[Pubkey::new_unique()]);
    let (orphan, orphan_bytes) = transaction(&[Pubkey::new_unique()]);
    let stray = Signature::from([3; 64]);

    let events = vec![
        // Paired transaction: indexed and readable.
        queued(indexed, indexed_bytes.clone()),
        executed(indexed, &indexed_bytes, 1, Ok(())),
        // Transaction with no execution: written to the blockstore but never
        // indexed, so transaction and block lookups cannot resolve it.
        queued(orphan, orphan_bytes),
        // Execution with no pending transaction: dropped without error.
        Event::Execution {
            execution: execution(stray, 1, Ok(())),
            accounts: AccountIndex::new(&[]),
        },
        Event::Block(Signed {
            payload: Block::new(1, 0),
            signature: Default::default(),
        }),
    ];
    append(&ledger, events);

    assert!(read_transaction(&ledger, indexed).await.is_some());
    assert!(read_transaction(&ledger, orphan).await.is_none());
    assert!(read_transaction(&ledger, stray).await.is_none());
    assert_eq!(block_signatures(&ledger, 1).await, [indexed]);
    match read_block(&ledger, 1, BlockDetails::Transactions).await {
        Some(BlockResponse::WithTransactions(block)) => {
            assert_eq!(block.transactions.len(), 1, "unindexed record is omitted");
        }
        _ => panic!("expected transactions response"),
    }
}

// Block reads reconstruct exactly the transactions between the previous block
// boundary and this one, at every detail level — the reader derives the block's
// transaction range from the `slot - 1` boundary, so later blocks must not leak
// earlier blocks' transactions.
#[tokio::test]
async fn test_block_detail_levels_partition_transactions() {
    let (_dir, ledger) = ledger(u64::MAX);
    let first = block_of(&ledger, 1, 2);
    let second = block_of(&ledger, 2, 3);

    // Each block reports only its own transactions, in append order.
    assert_eq!(block_signatures(&ledger, 1).await, first);
    assert_eq!(block_signatures(&ledger, 2).await, second);

    // Transactions-only and Full carry the same count without bleed-through.
    match read_block(&ledger, 2, BlockDetails::Transactions).await {
        Some(BlockResponse::WithTransactions(b)) => assert_eq!(b.transactions.len(), 3),
        _ => panic!("expected transactions response"),
    }
    match read_block(&ledger, 2, BlockDetails::Full).await {
        Some(BlockResponse::Full(b)) => {
            assert_eq!(b.transactions.len(), 3);
            assert!(b.transactions.iter().all(|t| t.execution.details.is_some()));
        }
        _ => panic!("expected full response"),
    }

    // The bare boundary carries the block metadata only.
    match read_block(&ledger, 1, BlockDetails::None).await {
        Some(BlockResponse::Bare(block)) => assert_eq!(block.time, 100),
        _ => panic!("expected bare response"),
    }
}

// A sealed superblock stays readable after the writer rotates to a new segment,
// and retention evicts the oldest sealed superblock before removing its index
// and files in the background while preserving the active head and range.
#[tokio::test]
async fn test_superblock_rotation_and_retention() {
    // size_limit 0 makes every block boundary trigger a retention pass.
    let (dir, ledger) = ledger(0);
    assert_eq!(ledger.retained_range(), None);
    let old = block_of(&ledger, 1, 1);
    assert_eq!(ledger.retained_range(), Some(1..=1));
    // Seal superblock 1 and rotate to superblock 2.
    let events = vec![seal(&ledger, 1)];
    append(&ledger, events);
    assert_eq!(ledger.meta.head(), 2);

    assert_eq!(
        ledger.retained_range(),
        Some(1..=1),
        "empty head preserves the retained tip"
    );
    // The sealed superblock is still readable through the newer head.
    assert!(read_transaction(&ledger, old[0]).await.is_some());

    // Writing a block into the new head triggers truncation of superblock 1.
    let new = block_of(&ledger, SIZE_CHECK_FREQUENCY, 1);
    assert_eq!(ledger.meta.head(), 2, "active head is never purged");
    assert!(
        ledger.superblocks.read().get(&1).is_none(),
        "oldest sealed segment purged"
    );
    assert_eq!(
        ledger.retained_range(),
        Some(SIZE_CHECK_FREQUENCY..=SIZE_CHECK_FREQUENCY)
    );
    // Its transactions are gone; the head's remain.
    assert!(read_transaction(&ledger, old[0]).await.is_none());
    assert!(read_transaction(&ledger, new[0]).await.is_some());
    // Retention advances the retained range past the purged superblock's end.
    assert_eq!(ledger.meta.range.start.load(Acquire), 2);

    let purged = dir.path().join("superblock-000000001");
    assert!(
        !purged.exists(),
        "appender exit joins background truncation"
    );
}

// A single-block read resolves a slot living in an older sealed superblock, not
// only the active head: each segment's range must be pinned to its own slots so
// a newer segment does not shadow older ones, and the ledger-wide range must
// track the tip so in-range slots pass the guard and out-of-range ones do not.
#[tokio::test]
async fn test_block_read_across_superblocks() {
    let (_dir, ledger) = ledger(u64::MAX);
    let first = block_of(&ledger, 1, 1);
    let events = vec![seal(&ledger, 1)];
    append(&ledger, events);
    block_of(&ledger, 2, 1);

    assert_eq!(ledger.retained_range(), Some(1..=2));
    // Slot 1 lives in the sealed superblock; slot 2 in the head. Both resolve.
    assert_eq!(block_signatures(&ledger, 1).await, first);
    assert!(read_block(&ledger, 2, BlockDetails::None).await.is_some());
    // A slot past the retained tip is rejected by the ledger-wide range guard.
    assert!(read_block(&ledger, 9, BlockDetails::None).await.is_none());
}

/// Proves replay preserves seals and checkpoints in stream order through the
/// active head, while block queries skip intervening checkpoint records.
#[tokio::test]
async fn test_replay_streams_superblocks_through_active_head() {
    let (_dir, ledger) = ledger(u64::MAX);
    // Two sealed superblocks (slots 1 and 2), then an unsealed head (slot 3).
    block_of(&ledger, 1, 2);
    let events = vec![seal(&ledger, 1)];
    append(&ledger, events);
    block_of(&ledger, 2, 1);
    let events = vec![seal(&ledger, 2)];
    append(&ledger, events);
    block_of(&ledger, 3, 1);

    let checkpoint = Signed {
        payload: nucleus::ledger::Checkpoint(42),
        signature: Signature::default(),
    };
    append(&ledger, vec![Event::Checkpoint(checkpoint)]);
    let signatures = block_of(&ledger, 4, 1);
    assert_eq!(block_signatures(&ledger, 4).await, signatures);
    let blocks = block_range(&ledger, 3..5).await;
    assert_eq!(blocks.len(), 2);
    assert_eq!(
        blocks[1].signatures,
        signatures.iter().map(signature_prefix).collect::<Vec<_>>()
    );

    let entries = replay(&ledger, 0).await;
    use crate::schema::BlockstoreEntry::*;
    let shape: Vec<&str> = entries
        .iter()
        .map(|e| match e {
            Transaction(_) | CompressedTransaction(_) => "tx",
            Block(_) => "block",
            Superblock { .. } => "seal",
            Reset(_) => "reset",
            Checkpoint(_) => "checkpoint",
        })
        .collect();
    // Superblock 1 (two txns) and superblock 2 (one txn), each ending in its
    // block and seal, followed by two blocks separated by a checkpoint.
    assert_eq!(
        shape,
        [
            "tx",
            "tx",
            "block",
            "seal",
            "tx",
            "block",
            "seal",
            "tx",
            "block",
            "checkpoint",
            "tx",
            "block"
        ]
    );
}

// Ledger state survives reopening from disk: committed transactions remain
// readable and a reopened appender resumes at the persisted cursors, appending
// a new block without clobbering the old one.
#[tokio::test]
async fn test_reopen_resumes_state() {
    let dir = tempdir();
    let first = {
        let ledger = Arc::new(Ledger::new(dir.path().to_owned(), u64::MAX).unwrap());
        let sigs = block_of(&ledger, 1, 2);
        sigs[0]
    };

    // Reopen from the same directory.
    let ledger = Arc::new(Ledger::new(dir.path().to_owned(), u64::MAX).unwrap());
    assert!(
        read_transaction(&ledger, first).await.is_some(),
        "prior block survives reopen"
    );

    // A resumed appender writes a second block after the first.
    let second = block_of(&ledger, 2, 1)[0];
    assert!(
        read_transaction(&ledger, first).await.is_some(),
        "old block not clobbered"
    );
    assert!(read_transaction(&ledger, second).await.is_some());
    assert_eq!(ledger.meta.blocks.load(Acquire), 2);
}

/// Proves block-range scans preserve cross-superblock block and signature order.
///
/// The reader walks raw blockstore files without indexes, streaming blocks and
/// each block body in append order.
#[tokio::test]
async fn test_block_range_spans_superblocks() {
    let (_dir, ledger) = ledger(u64::MAX);
    // Slot 1 lands in superblock 1; the seal rotates slots 2 and 3 into
    // superblock 2, so any range over 1..=2 crosses the segment boundary.
    let first = block_of(&ledger, 1, 1);
    let events = vec![seal(&ledger, 1)];
    append(&ledger, events);
    let (ok, ok_bytes) = transaction(&[Pubkey::new_unique()]);
    let (failed, failed_bytes) = transaction(&[Pubkey::new_unique()]);
    let (unindexed, unindexed_bytes) = transaction(&[Pubkey::new_unique()]);
    let failure = Err(TransactionError::AccountNotFound);
    append(
        &ledger,
        vec![
            queued(ok, ok_bytes.clone()),
            executed(ok, &ok_bytes, 2, Ok(())),
            queued(failed, failed_bytes.clone()),
            executed(failed, &failed_bytes, 2, failure.clone()),
            queued(unindexed, unindexed_bytes),
            Event::Block(Signed {
                payload: Block::new(2, 200),
                signature: Default::default(),
            }),
        ],
    );
    let third = block_of(&ledger, 3, 1);

    let blocks = block_range(&ledger, 1..4).await;
    // The full range comes back once each in storage order across the boundary.
    assert_eq!(
        blocks.iter().map(|b| b.block.slot).collect::<Vec<_>>(),
        [1, 2, 3]
    );
    assert_eq!(blocks[0].signatures[0], signature_prefix(&first[0]));
    assert_eq!(
        blocks[1].signatures,
        [signature_prefix(&ok), signature_prefix(&failed), signature_prefix(&unindexed)],
        "raw scan includes transactions independently of execution indexes"
    );
    assert_eq!(blocks[2].signatures[0], signature_prefix(&third[0]));
    // A sub-range inside one segment returns only its blocks.
    let blocks = block_range(&ledger, 2..3).await;
    assert_eq!(blocks.iter().map(|b| b.block.slot).collect::<Vec<_>>(), [2]);
    // A tail past the retained tip yields the retained blocks without dropping
    // the boundary slot.
    let blocks = block_range(&ledger, 1..9).await;
    assert_eq!(
        blocks.iter().map(|b| b.block.slot).collect::<Vec<_>>(),
        [1, 2, 3]
    );
}

// The account index keeps one entry per touching transaction, excludes unrelated
// transactions, and account-signature history pages newest-superblock first with
// exclusive `before`/`until` cursors.
#[tokio::test]
async fn test_account_signatures_history_pagination_and_ordering() {
    let (_dir, ledger) = ledger(u64::MAX);
    let account = Pubkey::new_unique();

    // Two transactions touch `account` in superblock 1, plus a third that does
    // not — the unrelated transaction must stay out of the account's history.
    let sb1 = block_touching(&ledger, 1, &[account, account, Pubkey::new_unique()]);
    let events = vec![seal(&ledger, 1)];
    append(&ledger, events);
    let sb2 = block_touching(&ledger, 2, &[account, account]);

    let read_history = async |pubkey, limit, before, until| {
        let params = AccountSignaturesParams { pubkey, limit, before, until };
        read(&ledger, params, ReadRequest::AccountSignatures).await.unwrap()
    };
    let signatures = |history: &[AccountSignature]| {
        history.iter().map(|s| s.signature).collect::<Vec<Signature>>()
    };

    let expected = vec![sb2[1], sb2[0], sb1[1], sb1[0]];
    let full = read_history(account, 10, None, None).await;
    assert_eq!(signatures(&full), expected);
    assert!(full.iter().all(|s| s.blocktime == s.slot as i64 * 100));

    assert_eq!(
        signatures(&read_history(account, 2, None, None).await),
        expected[..2],
        "`limit` caps results"
    );
    assert!(
        read_history(Pubkey::new_unique(), 10, None, None).await.is_empty(),
        "unmentioned account has no history"
    );

    // Newest-superblock first, newest execution first within each superblock.
    assert_eq!(
        full.iter().map(|s| s.slot).collect::<Vec<_>>(),
        vec![2, 2, 1, 1],
        "newest account history first"
    );

    let history_signatures =
        async |before, until| signatures(&read_history(account, 10, before, until).await);

    // `before` is an exclusive upper bound. The newest cursor yields every
    // older signature across the superblock boundary in newest-to-oldest order.
    assert_eq!(history_signatures(Some(sb2[1]), None).await, expected[1..]);
    // The oldest cursor yields nothing, separating an exclusive bound from an
    // inclusive one.
    assert!(history_signatures(Some(sb1[0]), None).await.is_empty());

    // `until` stops at, and excludes, its signature: the first match yields
    // nothing, the last yields everything above it.
    assert!(history_signatures(None, Some(expected[0])).await.is_empty());
    assert_eq!(
        history_signatures(None, Some(expected[3])).await,
        expected[..3]
    );
}
