//! Signed boundary authentication through the real replication ingestion path.

use std::{
    io::{BufReader, Write},
    net::{TcpListener, TcpStream},
    time::Duration,
};

use engine::{Engine, testkit::TestEngine};
use ledger::schema::{Block, Checkpoint, Reset, Signed, StoredBlockstoreEntry, SuperblockSeal};
use solana_keypair::Keypair;
use solana_pubkey::Pubkey;
use v42_calculator_interface::builder::Expr;
use wincode::io::ReadError;

use crate::{
    ReplicationError, Result,
    client::{BlockEntry, Ingest, IngestExit, Metadata, ReplicationMessage},
};

/// Sends encoded records through real ingestion and waits for its outcome.
fn ingest(
    engine: &Engine,
    bytes: &[u8],
    case: &str,
) -> (Option<ReplicationMessage>, Result<IngestExit>) {
    let timeout = Duration::from_secs(4);
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let mut writer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (reader, _) = listener.accept().unwrap();
    reader.set_read_timeout(Some(timeout)).unwrap();
    writer.set_write_timeout(Some(timeout)).unwrap();
    let (rx, worker) = Ingest::spawn(
        BufReader::new(reader),
        engine.verifier(),
        engine.authority(),
    )
    .unwrap();
    writer.write_all(bytes).unwrap();
    drop(writer);
    let message = match rx.recv_timeout(timeout) {
        Ok(message) => Some(message),
        Err(flume::RecvTimeoutError::Disconnected) => None,
        Err(flume::RecvTimeoutError::Timeout) => panic!("{case}: ingestion timed out"),
    };
    drop(rx);
    (
        message,
        worker.join().unwrap_or_else(|_| panic!("{case}: ingestion panicked")),
    )
}

/// Proves ingestion preserves valid boundary records and rejects tampered
/// payloads and wrong-key signatures. A verified batch and its metadata must
/// stay buffered until the signed block boundary arrives.
#[tokio::test(flavor = "multi_thread")]
async fn requires_authenticated_boundaries() {
    let engine = TestEngine::new().await;
    let other = Keypair::new();
    for (scenario, signer, tamper) in [
        ("valid", engine.signer(), 0),
        ("tampered", engine.signer(), 1),
        ("wrong signer", &other, 0),
    ] {
        let mut block = Signed::new(Block::new(1, 100), signer);
        let mut seal = Signed::new(
            SuperblockSeal {
                id: 1,
                checksum: 2,
                transactions: 3,
            },
            signer,
        );
        let mut reset = Signed::new(
            Reset {
                slot: 1,
                rent: engine.rent().lamports_per_byte,
                features: engine.features().active().keys().copied().collect(),
            },
            signer,
        );
        let mut checkpoint = Signed::new(Checkpoint(2), signer);
        // Change payloads after signing, independently for each scenario.
        block.payload.slot += tamper;
        seal.payload.checksum += tamper;
        if tamper != 0 {
            reset.payload.features.push(Pubkey::new_unique());
        }
        checkpoint.payload.0 += tamper;
        for (kind, record) in [
            ("block", StoredBlockstoreEntry::Block(block)),
            ("superblock", StoredBlockstoreEntry::Superblock(seal)),
            ("reset", StoredBlockstoreEntry::Reset(reset)),
            ("checkpoint", StoredBlockstoreEntry::Checkpoint(checkpoint)),
        ] {
            let case = format!("{kind}, {scenario}");
            let bytes = wincode::serialize(&record).unwrap();
            let (message, result) = ingest(&engine, &bytes, &case);
            if scenario == "valid" {
                let accepted = match message {
                    Some(ReplicationMessage::Block { entries, boundary }) => {
                        assert!(entries.is_empty());
                        StoredBlockstoreEntry::Block(boundary)
                    }
                    Some(ReplicationMessage::Metadata(Metadata::Superblock(seal))) => {
                        StoredBlockstoreEntry::Superblock(seal)
                    }
                    Some(ReplicationMessage::Metadata(Metadata::Reset(reset))) => {
                        StoredBlockstoreEntry::Reset(reset)
                    }
                    Some(ReplicationMessage::Metadata(Metadata::Checkpoint(checkpoint))) => {
                        StoredBlockstoreEntry::Checkpoint(checkpoint)
                    }
                    _ => panic!("{case}: expected a boundary record"),
                };
                // Compare the whole encoded record, including the original signature.
                assert_eq!(wincode::serialize(&accepted).unwrap(), bytes, "{case}");
                assert!(matches!(result, Ok(IngestExit::Disconnected(_))), "{case}");
            } else {
                assert!(message.is_none(), "{case}: invalid record reached Control");
                assert!(
                    matches!(result,
                        Err(ReplicationError::InvalidSignature(actual)) if actual == kind
                    ),
                    "{case}: expected signature rejection"
                );
            }
        }
    }
    // A full batch must not escape on its own, even after it has been verified.
    const TRANSACTIONS: usize = 128;
    let program = Pubkey::new_unique();
    let mut bytes = Vec::new();
    for value in 0..TRANSACTIONS {
        let (_, transaction) = keeper::testkit::signed_view(
            &engine,
            None,
            Expr::lit(value as i64).compose(program, &[]),
        );
        let record = StoredBlockstoreEntry::Transaction(transaction.inner_data().as_ref().clone());
        wincode::serialize_into(&mut bytes, &record).unwrap();
    }
    let checkpoint = Signed::new(Checkpoint(7), engine.signer());
    wincode::serialize_into(&mut bytes, &StoredBlockstoreEntry::Checkpoint(checkpoint)).unwrap();
    let boundary = Signed::new(Block::new(1, 100), engine.signer());
    wincode::serialize_into(&mut bytes, &StoredBlockstoreEntry::Block(boundary)).unwrap();

    let truncated = &bytes[..bytes.len() - 1];
    let (message, result) = ingest(&engine, truncated, "truncated block");
    assert!(
        message.is_none(),
        "neither transactions nor their metadata may escape"
    );
    // Wincode reports EOF on a short socket read as ReadSizeLimit.
    assert!(matches!(
        result,
        Ok(IngestExit::Disconnected(ReadError::ReadSizeLimit(_)))
    ));

    let (message, _) = ingest(&engine, &bytes, "complete block");
    let Some(ReplicationMessage::Block { entries, boundary: received }) = message else {
        panic!("the complete block must be handed off together");
    };
    assert_eq!(received.payload, boundary.payload);
    assert!(matches!(entries.as_slice(), [
        BlockEntry::Transactions(transactions),
        BlockEntry::Metadata(Metadata::Checkpoint(_)),
    ] if transactions.len() == TRANSACTIONS));

    engine.close().await;
}
