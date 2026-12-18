//! Full-stack, byte-exact replication invariants over real engines and loopback TCP.
//!
//! Followers must match the leader's cursor and seal checksums, not just state.
//! Mutations are non-idempotent so duplicate application is observable.

#![cfg(test)]

use std::{
    io::Cursor,
    net::{Ipv4Addr, SocketAddr, TcpListener},
    os::unix::fs::FileExt,
    sync::Arc,
    time::Duration,
};

use engine::testkit::{Pacing, TestEngine};
use keeper::testkit::{
    Dirs, WireVersion, keeper_builder, load_v42_data, patterned_bytes, sign_versioned_instructions,
    v42_builder, v42_padded_value,
};
use ledger::{
    request::{BlockDetails, BlockParams, BlockResponse},
    schema::{DecodedBlockstoreEntry, StoredBlockstoreEntry, blockstore},
};
use nucleus::{
    KB, Slot,
    config::Authority,
    ledger::{BlockstorePosition, Reset, Signed},
    shutdown::{Service, ShutdownManager, ShutdownReason, ShutdownTrigger},
};
use replicator::{ReplicationClient, ReplicationDispatcher, ReplicationError};
use solana_account::{AccountBuilder, AccountMode, ReadableAccount};
use solana_keypair::{Keypair, Signer};
use solana_pubkey::Pubkey;
use solana_sysvar::rent::Rent;
use tokio::{sync::watch, time};
use v42_calculator_interface::builder::Expr as E;

/// Bound for every asynchronous replication assertion.
const TIMEOUT: Duration = Duration::from_secs(4);

type AccountSeed = (Pubkey, i64, AccountMode);

/// Returns an unused loopback address, released immediately after discovery.
fn loopback_addr() -> SocketAddr {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    listener.local_addr().unwrap()
}

/// Truncates one sealed superblock and waits for its storage cleanup.
fn truncate(ledger: &ledger::LedgerHandle) {
    if let Some(worker) = ledger.truncate().unwrap() {
        worker.join().expect("truncation worker panicked").unwrap();
    }
}

/// Starts a seeded engine with frequent checkpoints, exercising their ordering
/// through catch-up, live replication, reconnects, and snapshot recovery.
async fn engine(authority: Authority, accounts: &[AccountSeed], pacing: Pacing) -> TestEngine {
    let dirs = Dirs::default();
    let mut builder = keeper_builder(&dirs);
    builder.authority = authority;
    builder.blockstore.checkpoint = 2;
    for &(key, value, mode) in accounts {
        builder.possibly_missing_accounts.insert(key, v42_builder(value, mode).build());
    }
    TestEngine::from_builder(dirs, builder, pacing).await
}

/// Starts a leader and follower with distinct local identities and direct trust.
async fn engines(
    leader_accounts: &[AccountSeed],
    follower_accounts: &[AccountSeed],
) -> (TestEngine, TestEngine) {
    let leader_authority: Authority = Keypair::new().into();
    let follower_authority = Authority {
        local: Arc::new(Keypair::new()),
        remote: Some(leader_authority.local.pubkey()),
    };
    let leader = engine(leader_authority, leader_accounts, Pacing::External).await;
    let follower = engine(follower_authority, follower_accounts, Pacing::External).await;
    {
        let _guard = leader.barrier().await.unwrap();
        keeper::testkit::seal_and_archive(&leader).await;
    }
    let addr = loopback_addr();
    let mut server = dispatcher(addr, &leader, &[follower.signer().pubkey()]).await;
    let follower = restart_from_snapshot(addr, follower).await;
    server.terminate().await;
    (leader, follower)
}

/// Starts a leader-side dispatcher at an already selected address.
async fn dispatcher(addr: SocketAddr, leader: &TestEngine, allowed: &[Pubkey]) -> ShutdownManager {
    let mut shutdown = ShutdownManager::default();
    let engine = (*leader).clone();
    ReplicationDispatcher::spawn(addr, engine, Arc::from(allowed), &mut shutdown)
        .await
        .unwrap();
    shutdown
}

/// Registers a replication client with the follower lifecycle manager.
fn replicate(addr: SocketAddr, follower: &mut TestEngine) {
    let engine = follower.external().clone();
    ReplicationClient::spawn(addr, engine, follower.shutdown()).unwrap();
}

/// Subscribes before starting replication so the first published position cannot be missed.
fn stream(addr: SocketAddr, follower: &mut TestEngine) -> watch::Receiver<BlockstorePosition> {
    let positions = follower.ledger().subscribe_positions();
    replicate(addr, follower);
    positions
}

/// Stages a snapshot through replication and installs it on restart.
async fn restart_from_snapshot(addr: SocketAddr, mut follower: TestEngine) -> TestEngine {
    replicate(addr, &mut follower);
    assert!(matches!(
        time::timeout(TIMEOUT, follower.shutdown().wait()).await.unwrap().unwrap(),
        ShutdownTrigger::ServiceExited(Service::ReplicationClient)
    ));
    let reason = follower.shutdown().terminate().await;
    assert!(
        matches!(reason, ShutdownReason::RestartRequired),
        "{reason:?}"
    );
    let (dirs, authority) = follower.close().await;
    TestEngine::with(dirs, authority).await
}

/// Applies a non-idempotent mutation so duplicate replication changes the result.
/// Calls must be separated by a block advance to produce distinct signatures.
async fn increment(engine: &TestEngine, state: Pubkey) {
    let ix = (E::acc(1) + E::lit(1)).compose(state, &[state]);
    engine.execute(&[ix]).await.expect("increment commits");
}

/// Proves an authenticated checkpoint mismatch stops the follower before later
/// transactions and leaves the rejected record out of its ledger.
#[tokio::test(flavor = "multi_thread")]
async fn checkpoint_mismatch_stops_replication() {
    let state = Pubkey::new_unique();
    let seed = [(state, 0, AccountMode::Delegated)];
    let (mut leader, mut follower) = engines(&seed, &seed).await;
    leader.advance(1).await;
    let expected = leader.sync().await;
    let addr = loopback_addr();
    let mut dispatcher = dispatcher(addr, &leader, &[follower.signer().pubkey()]).await;
    let mut positions = stream(addr, &mut follower);

    await_replication(&mut positions, &follower, expected, state, 0).await;

    // A leader-only write is absent from the follower's execution stream.
    {
        let _guard = leader.barrier().await.unwrap();
        keeper::testkit::store_v42(&leader, 7, AccountMode::Delegated);
        // SAFETY: the execution barrier is held through sampling and append.
        unsafe { leader.checkpoint(None) }.unwrap();
    }
    leader.execute(&[E::lit(99).compose(state, &[])]).await.unwrap();
    leader.advance(1).await;
    leader.sync().await;
    assert!(matches!(
        time::timeout(TIMEOUT, follower.shutdown().wait()).await.unwrap().unwrap(),
        ShutdownTrigger::ServiceExited(Service::ReplicationClient)
    ));
    let reason = follower.shutdown().terminate().await;
    let ShutdownReason::Error(error) = reason else {
        panic!("checkpoint mismatch must stop replication: {reason:?}");
    };
    assert!(matches!(
        error.downcast_ref::<ReplicationError>(),
        Some(ReplicationError::State(
            keeper::error::KeeperError::CheckpointMismatch
        ))
    ));
    assert_eq!(
        load_v42_data(&follower, state),
        Some(0),
        "later work is not applied"
    );
    assert_eq!(
        follower.superblocks().position(),
        expected,
        "bad checkpoint is not appended"
    );

    follower.close().await;
    dispatcher.terminate().await;
    leader.close().await;
}

/// Commits one increment and publishes its enclosing block cursor.
async fn commit_increment(engine: &mut TestEngine, state: Pubkey) -> BlockstorePosition {
    increment(engine, state).await;
    engine.advance(1).await;
    engine.sync().await
}

/// Waits for the exact cursor, flushes the follower, and verifies state and position.
async fn await_replication(
    positions: &mut watch::Receiver<BlockstorePosition>,
    follower: &TestEngine,
    expected: BlockstorePosition,
    state: Pubkey,
    value: i64,
) {
    await_position(positions, expected).await;
    follower.sync().await;
    assert_eq!(load_v42_data(follower, state), Some(value));
    assert_eq!(follower.superblocks().position(), expected);
}

/// Waits for ledger publication, which can precede the sequencer's slot update.
async fn await_position(
    positions: &mut watch::Receiver<BlockstorePosition>,
    expected: BlockstorePosition,
) {
    time::timeout(TIMEOUT, async {
        loop {
            positions.changed().await.expect("position stream is open");
            let observed = *positions.borrow_and_update();
            if observed < expected {
                continue;
            }
            assert_eq!(observed, expected, "follower advanced past the leader");
            return;
        }
    })
    .await
    .expect("replication reaches the synced cursor in time");
}

/// Loads the serialized transactions committed in `slot`, preserving ledger order.
async fn block_transactions(engine: &TestEngine, slot: Slot) -> Vec<Vec<u8>> {
    let response = engine
        .blocks()
        .get(BlockParams {
            slot,
            details: BlockDetails::Transactions,
        })
        .await
        .expect("block read succeeds")
        .expect("committed block exists");
    let BlockResponse::WithTransactions(block) = response else {
        panic!("transaction detail request returns transactions");
    };
    block.transactions
}

/// Signs a compressible standard transaction that ends with the last assignment.
fn padded_transaction(
    engine: &TestEngine,
    state: Pubkey,
    values: impl Iterator<Item = i64>,
) -> Vec<u8> {
    let instructions: Vec<_> = values.map(|value| v42_padded_value(state, value, 16)).collect();
    let (_, transaction) = sign_versioned_instructions(
        engine.signer(),
        WireVersion::Legacy,
        &instructions,
        engine.blockhash(),
    );
    transaction
}

/// Reads only the published blockstore prefix, excluding preallocated padding.
fn blockstore_bytes(engine: &TestEngine, position: BlockstorePosition) -> Vec<u8> {
    let segment = engine
        .ledger()
        .iter()
        .find(|segment| segment.id == position.superblock)
        .unwrap();
    let mut bytes = vec![0; position.offset as usize];
    segment.blockstore.read_exact_at(&mut bytes, 0).unwrap();
    bytes
}

/// Captures a slot and synchronizes its block before reading its transaction body.
async fn commit_block(engine: &mut TestEngine) -> (Slot, BlockstorePosition) {
    let slot = engine.blocks().current_slot();
    engine.advance(1).await;
    (slot, engine.sync().await)
}

/// Large standard and private transactions survive retained catch-up and live replay.
/// Read-only creation and delegated replacement reproduce the same durable state.
#[tokio::test(flavor = "multi_thread")]
async fn replays_large_transactions_during_catch_up_and_live_streaming() {
    const BATCHED_INSTRUCTIONS: i64 = 32;
    const CREATE_DATA_LEN: usize = 64 * KB + 1;
    const UPDATE_DATA_LEN: usize = 128 * KB + 1;
    const ACCOUNT_SLOT: Slot = 42;

    let state = Pubkey::new_unique();
    let seed = [(state, 0, AccountMode::Delegated)];
    let (mut leader, mut follower) = engines(&seed, &seed).await;
    let account = Pubkey::new_unique();
    let owner = Pubkey::new_unique();
    let lamports = Rent::default().minimum_balance(UPDATE_DATA_LEN);

    // Persist a standard client transaction and a large private create before
    // connecting, forcing both frames through retained-ledger catch-up.
    let client_transaction = padded_transaction(&leader, state, 0..BATCHED_INSTRUCTIONS);
    let client_transaction_len = client_transaction.len();
    assert!(client_transaction_len > 4 * KB);
    assert!(client_transaction_len < u16::MAX as usize);
    leader
        .execute(client_transaction)
        .await
        .expect("large client transaction commits");

    let created = AccountBuilder::default()
        .lamports(lamports)
        .owner(owner)
        .mode(AccountMode::Mirrored)
        .slot(ACCOUNT_SLOT)
        .data(patterned_bytes(CREATE_DATA_LEN, 1));
    leader
        .account(account)
        .await
        .unwrap()
        .materialize(created, None)
        .await
        .expect("large account creation commits");

    let (catch_up_slot, expected) = commit_block(&mut leader).await;
    let transactions = block_transactions(&leader, catch_up_slot).await;
    assert_eq!(transactions.len(), 2);
    assert_eq!(transactions[0].len(), client_transaction_len);
    assert!(transactions[1].len() > 64 * KB);

    let addr = loopback_addr();
    let follower_identity = follower.signer().pubkey();
    let mut dispatcher = dispatcher(addr, &leader, &[follower_identity]).await;
    let mut positions = stream(addr, &mut follower);
    await_replication(
        &mut positions,
        &follower,
        expected,
        state,
        BATCHED_INSTRUCTIONS - 1,
    )
    .await;
    assert_eq!(follower.get_account(account), leader.get_account(account));

    // Grow and replace the same account while connected, exercising the live
    // tail with a different multi-chunk payload and advancing account slot.
    let updated = AccountBuilder::default()
        .lamports(lamports)
        .owner(owner)
        .mode(AccountMode::Delegated)
        .slot(ACCOUNT_SLOT + 1)
        .data(patterned_bytes(UPDATE_DATA_LEN, 2));
    leader
        .account(account)
        .await
        .unwrap()
        .materialize(updated, None)
        .await
        .expect("large account update commits");

    let (live_slot, expected) = commit_block(&mut leader).await;
    let transactions = block_transactions(&leader, live_slot).await;
    assert_eq!(transactions.len(), 1);
    assert!(transactions[0].len() > 64 * KB);

    await_replication(
        &mut positions,
        &follower,
        expected,
        state,
        BATCHED_INSTRUCTIONS - 1,
    )
    .await;
    assert_eq!(follower.get_account(account), leader.get_account(account));

    follower.close().await;
    dispatcher.terminate().await;
    leader.close().await;
}

/// Proves a large catch-up block and its live successor preserve transaction order.
#[tokio::test(flavor = "multi_thread")]
async fn preserves_transaction_order_across_block_handoffs() {
    const CATCH_UP_TRANSACTIONS: i64 = 129;

    let state = Pubkey::new_unique();
    let seed = [(state, 0, AccountMode::Delegated)];
    let (mut leader, mut follower) = engines(&seed, &seed).await;

    // Distinct assignments make any cross-batch reordering observable in final state.
    for value in 1..=CATCH_UP_TRANSACTIONS {
        let instruction = E::lit(value).compose(state, &[]);
        leader.schedule(&[instruction]).await;
    }
    let (catch_up_slot, expected) = commit_block(&mut leader).await;
    let expected_transactions = block_transactions(&leader, catch_up_slot).await;
    assert_eq!(
        expected_transactions.len(),
        CATCH_UP_TRANSACTIONS as usize,
        "the full catch-up block is retained"
    );

    let addr = loopback_addr();
    let follower_identity = follower.signer().pubkey();
    let mut dispatcher = dispatcher(addr, &leader, &[follower_identity]).await;
    let mut positions = stream(addr, &mut follower);
    await_replication(
        &mut positions,
        &follower,
        expected,
        state,
        CATCH_UP_TRANSACTIONS,
    )
    .await;
    assert_eq!(
        block_transactions(&follower, catch_up_slot).await,
        expected_transactions,
        "the follower retains byte-exact ledger order"
    );

    // A following live transaction must remain behind the catch-up block fence.
    let live_value = CATCH_UP_TRANSACTIONS + 1;
    let instruction = E::lit(live_value).compose(state, &[]);
    leader.schedule(&[instruction]).await;
    let (live_slot, expected) = commit_block(&mut leader).await;
    await_replication(&mut positions, &follower, expected, state, live_value).await;
    assert_eq!(
        block_transactions(&follower, live_slot).await,
        block_transactions(&leader, live_slot).await,
        "the live tail starts in the block after the catch-up fence"
    );
    assert_eq!(
        follower.ledger().transactions(),
        leader.ledger().transactions()
    );

    follower.close().await;
    dispatcher.terminate().await;
    leader.close().await;
}

/// An internally paced leader advances a follower whose delegated state survives restart.
#[test]
fn internally_paced_replication_persists_across_restart() {
    // An established transfer must not occupy the host's only blocking slot at shutdown.
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap()
        .block_on(internal_pacing_restart());
}

async fn internal_pacing_restart() {
    let state = Pubkey::new_unique();
    let volatile = Pubkey::new_unique();
    let seed = [(state, 0, AccountMode::Delegated), (volatile, 7, AccountMode::Mirrored)];
    let leader_authority: Authority = Keypair::new().into();
    let follower_authority = Authority {
        local: Arc::new(Keypair::new()),
        remote: Some(leader_authority.local.pubkey()),
    };
    let mut leader = engine(leader_authority, &seed, Pacing::Internal).await;
    let mut follower = engine(follower_authority, &seed, Pacing::External).await;

    let mut snapshots = leader.accounts().subscribe_snapshots().await;
    if !leader
        .ledger()
        .iter()
        .any(|segment| segment.directory.join(nucleus::ledger::ACCOUNTSDB_SNAPSHOT_FILE).is_file())
    {
        time::timeout(TIMEOUT, snapshots.recv()).await.unwrap().unwrap();
    }
    leader.superblocks().sync().await.unwrap();
    let addr = loopback_addr();
    let follower_identity = follower.signer().pubkey();
    let source = leader.clone();
    ReplicationDispatcher::spawn(
        addr,
        source.clone(),
        Arc::from([follower_identity]),
        leader.shutdown(),
    )
    .await
    .unwrap();
    follower = restart_from_snapshot(addr, follower).await;
    let initial = follower.superblocks().position();
    let mut positions = stream(addr, &mut follower);
    let observed = time::timeout(TIMEOUT, async {
        loop {
            positions.changed().await.expect("position stream is open");
            let observed = *positions.borrow_and_update();
            if observed > initial {
                return observed;
            }
        }
    })
    .await
    .expect("follower observes an internally paced block in time");

    let (dirs, follower_authority) = follower.close().await;
    let mut follower = TestEngine::with(dirs, follower_authority).await;
    assert!(follower.get_account(volatile).is_none());
    assert_eq!(load_v42_data(&follower, state), Some(0));
    assert!(follower.superblocks().position() >= observed);

    // Wait for a new block after reconnect so the stream is established at shutdown.
    let mut final_blocks = follower.blocks().subscribe().await;
    replicate(addr, &mut follower);
    time::timeout(TIMEOUT, final_blocks.recv()).await.unwrap().unwrap();
    let barrier = source.barrier().await.unwrap();
    let last_slot = source.blocks().latest().slot;
    {
        let shutdown = leader.shutdown().terminate();
        tokio::pin!(shutdown);
        // Keep the sequencer parked until the manager has signalled it to stop ticking.
        assert!(time::timeout(Duration::from_millis(100), shutdown.as_mut()).await.is_err());
        drop(barrier);
        assert_eq!(
            time::timeout(TIMEOUT, shutdown).await.unwrap().exit_code(),
            0
        );
    }
    let final_block = source.blocks().latest();
    let received = time::timeout(TIMEOUT, async {
        loop {
            let block = final_blocks.recv().await.unwrap();
            if block.slot >= final_block.slot {
                break block;
            }
        }
    })
    .await
    .expect("the established stream receives the final leader block");
    assert_eq!(received, final_block);
    assert_eq!(final_block.slot, last_slot + 1);
    follower.close().await;
}

/// Catches up across sealed superblocks, resumes from the durable cursor without
/// re-applying, and drops volatile state on reset.
#[tokio::test(flavor = "multi_thread")]
async fn streams_and_resumes_without_duplicate_application() {
    let state = Pubkey::new_unique();
    // Only reset may remove the read-only account; delegated state must survive it.
    let volatile = Pubkey::new_unique();
    let seed = [(state, 0, AccountMode::Delegated), (volatile, 7, AccountMode::Mirrored)];
    let (mut leader, mut follower) = engines(&seed, &seed).await;

    // Catch-up streams across two sealed superblocks and the live tail.
    for _ in 0..2 {
        increment(&leader, state).await;
        leader.seal_and_archive().await;
    }
    let expected = commit_increment(&mut leader, state).await;

    let upstream = loopback_addr();
    let follower_identity = follower.signer().pubkey();

    // A valid follower signature is still rejected until its local identity is allowed.
    let initial = follower.superblocks().position();
    let mut denied_dispatcher = dispatcher(upstream, &leader, &[]).await;
    let mut rejected = ShutdownManager::default();
    ReplicationClient::spawn(upstream, follower.external().clone(), &mut rejected).unwrap();
    assert!(matches!(
        time::timeout(TIMEOUT, rejected.wait()).await.unwrap().unwrap(),
        ShutdownTrigger::ServiceExited(Service::ReplicationClient)
    ));
    assert_eq!(follower.superblocks().position(), initial);
    rejected.terminate().await;
    denied_dispatcher.terminate().await;

    let mut first_dispatcher = dispatcher(upstream, &leader, &[follower_identity]).await;
    let mut positions = stream(upstream, &mut follower);

    // Replay must reproduce the leader's seals and block height, not just state.
    await_replication(&mut positions, &follower, expected, state, 3).await;
    assert_eq!(
        follower.superblocks().sealed(),
        leader.superblocks().sealed()
    );
    assert_eq!(
        follower.blocks().latest().slot,
        leader.blocks().latest().slot
    );

    let expected = commit_increment(&mut leader, state).await;
    await_replication(&mut positions, &follower, expected, state, 4).await;

    // Resume after an outage from the durable cursor. Exactly-once application
    // yields 5; applying the same entry twice would yield 6.
    first_dispatcher.terminate().await;
    let expected = commit_increment(&mut leader, state).await;
    let mut second_dispatcher = dispatcher(upstream, &leader, &[follower_identity]).await;
    await_replication(&mut positions, &follower, expected, state, 5).await;

    // The live follower must switch rent before executing the minimally funded
    // materialization, even though its SVM workers were started at the old rate.
    let extra_feature = Pubkey::new_unique();
    let mut rent = leader.rent();
    rent.lamports_per_byte = 5080;
    {
        let _guard = leader.barrier().await.unwrap();
        leader
            .append_reset(Signed::new(
                Reset {
                    slot: leader.blocks().current_slot(),
                    rent: rent.lamports_per_byte,
                    features: leader
                        .features()
                        .active()
                        .keys()
                        .copied()
                        .chain([extra_feature])
                        .collect(),
                },
                leader.signer(),
            ))
            .unwrap();
    }

    // Account creation debits the sponsor on both nodes before reset replenishes it.
    let authority = leader.authority();
    let authority_before = leader.get_account(authority).expect("leader sponsor exists").lamports();
    let sponsored = Pubkey::new_unique();
    leader
        .account(sponsored)
        .await
        .unwrap()
        .materialize(
            v42_builder(0, AccountMode::Delegated).lamports(rent.minimum_balance(8)),
            None,
        )
        .await
        .expect("sponsored account creation commits");
    let authority_after = leader.get_account(authority).expect("leader sponsor remains").lamports();
    assert!(
        authority_after < authority_before,
        "account creation debits the leader sponsor"
    );
    leader.advance(1).await;
    let expected = leader.sync().await;
    await_replication(&mut positions, &follower, expected, state, 5).await;
    assert_eq!(follower.rent(), rent);
    assert!(
        follower.features().is_active(&extra_feature),
        "reset communicates active feature membership"
    );
    assert_eq!(
        follower
            .get_account(sponsored)
            .expect("rent-sensitive account replicated")
            .lamports(),
        rent.minimum_balance(8),
        "the follower must execute the materialization, not merely adopt the reset rent"
    );
    assert_eq!(
        follower.get_account(authority).expect("follower sponsor remains").lamports(),
        authority_after,
        "sponsor debit replicates to the follower"
    );

    // Reset discards volatile accounts, retains delegated state, and replenishes the sponsor.
    let rent = leader.rent();
    {
        let _guard = leader.barrier().await.unwrap();
        leader.reset(rent).expect("leader reset records");
    }
    assert_eq!(
        leader
            .get_account(authority)
            .expect("leader sponsor exists after reset")
            .lamports(),
        authority_before,
        "reset replenishes the leader sponsor"
    );
    let expected = leader.sync().await;
    await_replication(&mut positions, &follower, expected, state, 5).await;
    assert!(follower.get_account(volatile).is_none());
    assert!(
        !follower.features().is_active(&extra_feature),
        "startup reset restores Engine defaults"
    );
    assert_eq!(
        follower
            .get_account(authority)
            .expect("follower sponsor exists after reset")
            .lamports(),
        authority_before,
        "reset replenishes the follower sponsor"
    );

    follower.close().await;
    second_dispatcher.terminate().await;
    leader.close().await;
}

/// Proves a real leader restart resumes from the exact mixed-format cursor
/// and applies non-idempotent transactions exactly once.
#[tokio::test(flavor = "multi_thread")]
async fn resumes_after_leader_restart() {
    let state = Pubkey::new_unique();
    let seed = [(state, 0, AccountMode::Delegated)];
    let (mut leader, mut follower) = engines(&seed, &seed).await;

    let addr = loopback_addr();
    let follower_identity = follower.signer().pubkey();
    let mut first_dispatcher = dispatcher(addr, &leader, &[follower_identity]).await;
    let mut positions = stream(addr, &mut follower);

    // End at zero so the increment still detects duplicate or missing execution.
    let padded = padded_transaction(&leader, state, -31..1);
    leader.execute(padded.clone()).await.expect("padded transaction commits");
    let expected = commit_increment(&mut leader, state).await;
    await_replication(&mut positions, &follower, expected, state, 1).await;

    let bytes = blockstore_bytes(&leader, expected);
    let mut records = Cursor::new(&bytes);
    let entry = blockstore::decode(&mut records).unwrap();
    assert!(matches!(
        entry,
        StoredBlockstoreEntry::CompressedTransaction(_)
    ));
    assert!(matches!(
        blockstore::TransactionDecoder::default().decode_entry(entry).unwrap(),
        DecodedBlockstoreEntry::Transaction(bytes) if bytes == padded
    ));
    assert!(matches!(
        blockstore::decode(&mut records).unwrap(),
        StoredBlockstoreEntry::Transaction(_)
    ));
    assert_eq!(blockstore_bytes(&follower, expected), bytes);

    // Take the dispatcher down, then commit an update the follower cannot see.
    first_dispatcher.terminate().await;
    let expected = commit_increment(&mut leader, state).await;

    // Restart the leader; the reopened engine must durably reload the update.
    let (dirs, authority) = leader.close().await;
    let mut leader = TestEngine::with(dirs, authority).await;
    assert_eq!(
        load_v42_data(&leader, state),
        Some(2),
        "reopened leader durably reloaded the update"
    );

    // Replication resumes on the same address; the still-active follower
    // reconnects from its durable cursor and recovers the pre-restart update.
    let mut second_dispatcher = dispatcher(addr, &leader, &[follower_identity]).await;
    await_replication(&mut positions, &follower, expected, state, 2).await;

    // The reopened leader keeps producing: a new update streams live over the
    // resumed connection, proving block production continues from the durable
    // slot rather than restarting and stalling the follower.
    let expected = commit_increment(&mut leader, state).await;
    await_replication(&mut positions, &follower, expected, state, 3).await;
    assert_eq!(
        blockstore_bytes(&follower, expected),
        blockstore_bytes(&leader, expected)
    );

    follower.close().await;
    second_dispatcher.terminate().await;
    leader.close().await;
}

/// A follower stops without waiting for a block boundary and resumes a durable prefix exactly once.
#[tokio::test(flavor = "multi_thread")]
async fn restart_before_block_boundary_resumes_durable_prefix() {
    let state = Pubkey::new_unique();
    let seed = [(state, 0, AccountMode::Delegated)];
    let (mut leader, mut follower) = engines(&seed, &seed).await;
    let addr = loopback_addr();
    let follower_identity = follower.signer().pubkey();
    let mut first_dispatcher = dispatcher(addr, &leader, &[follower_identity]).await;
    let mut positions = stream(addr, &mut follower);
    leader.advance(1).await;
    let closed = leader.sync().await;
    await_replication(&mut positions, &follower, closed, state, 0).await;
    let open_slot = follower.blocks().current_slot();

    let add = |value| (E::acc(1) + E::lit(value)).compose(state, &[state]);
    let (_, first_transaction) = sign_versioned_instructions(
        leader.signer(),
        WireVersion::Legacy,
        &[add(1)],
        leader.blockhash(),
    );
    leader.execute(first_transaction.clone()).await.unwrap();
    let prefix = leader.sync().await;
    leader.schedule(&[add(2)]).await;
    assert!(leader.sync().await > prefix);

    let (dirs, authority) = time::timeout(TIMEOUT, follower.close())
        .await
        .expect("shutdown does not wait for the leader to close the block");
    // Join the old stream without relying on more writes from the manually paced source.
    first_dispatcher.terminate().await;
    let follower = TestEngine::with(dirs, authority).await;
    assert_eq!(follower.superblocks().position(), closed);
    assert_eq!(follower.blocks().current_slot(), open_slot);
    assert_eq!(load_v42_data(&follower, state), Some(0));

    // Bypass replication's block buffer to model an already-applied durable prefix.
    follower.execute(first_transaction).await.unwrap();
    assert_eq!(follower.sync().await, prefix);
    let (dirs, authority) = follower.close().await;
    let mut follower = TestEngine::with(dirs, authority).await;
    assert_eq!(follower.superblocks().position(), prefix);
    assert_eq!(follower.blocks().current_slot(), open_slot);
    assert_eq!(load_v42_data(&follower, state), Some(1));

    let addr = loopback_addr();
    let mut second_dispatcher = dispatcher(addr, &leader, &[follower_identity]).await;
    let mut positions = stream(addr, &mut follower);
    leader.advance(1).await;
    let expected = leader.sync().await;
    await_replication(&mut positions, &follower, expected, state, 3).await;
    assert_eq!(
        follower.blocks().latest().hash,
        leader.blocks().latest().hash
    );
    assert_eq!(
        follower.ledger().transactions(),
        leader.ledger().transactions()
    );
    assert_eq!(
        blockstore_bytes(&follower, expected),
        blockstore_bytes(&leader, expected)
    );

    follower.close().await;
    second_dispatcher.terminate().await;
    leader.close().await;
}

/// A cold follower prefers the newest snapshot even while its cursor is retained,
/// then streams every durable ledger entry committed after that snapshot.
#[tokio::test(flavor = "multi_thread")]
async fn restores_the_newest_snapshot_then_streams_its_tail() {
    let state = Pubkey::new_unique();
    let seed = [(state, 0, AccountMode::Delegated)];
    // The empty follower can acquire `state` only through snapshot restoration.
    let (mut leader, installed) = engines(&seed, &[]).await;
    let (_, authority) = installed.close().await;
    let follower = engine(authority, &[], Pacing::External).await;
    let set = |value| E::lit(value).compose(state, &[]);

    // Distinct values distinguish the newest snapshot from its streamed tail.
    for value in [10, 20] {
        leader.execute(&[set(value)]).await.unwrap();
        leader.seal_and_archive().await;
    }
    leader.execute(&[set(30)]).await.unwrap();
    leader.advance(1).await;
    let expected = leader.sync().await;
    assert!(
        leader.ledger().cursor(follower.superblocks().position().superblock).is_some(),
        "the cold follower could otherwise stream retained history"
    );

    let addr = loopback_addr();
    let follower_identity = follower.signer().pubkey();
    let mut dispatcher = dispatcher(addr, &leader, &[follower_identity]).await;
    let mut follower = restart_from_snapshot(addr, follower).await;
    assert_eq!(
        load_v42_data(&follower, state),
        Some(20),
        "restart restores the newest completed snapshot, not the post-snapshot tail"
    );

    let mut positions = stream(addr, &mut follower);
    await_replication(&mut positions, &follower, expected, state, 30).await;

    follower.close().await;
    dispatcher.terminate().await;
    leader.close().await;
}

/// Replicated state is itself replicable: a follower seals and archives from
/// replicated blocks alone, and its reconstruction serves a further follower
/// both as a live stream and as a snapshot bootstrap.
#[tokio::test(flavor = "multi_thread")]
async fn cascades_replication_through_a_follower() {
    let state = Pubkey::new_unique();
    let seed = [(state, 0, AccountMode::Delegated)];
    let shared = Arc::new(Keypair::new());
    let leader_authority: Authority = shared.clone().into();
    let middle_authority = Authority {
        local: shared.clone(),
        remote: Some(shared.pubkey()),
    };
    let tail_authority = Authority {
        local: Arc::new(Keypair::new()),
        remote: Some(shared.pubkey()),
    };
    let mut leader = engine(leader_authority, &seed, Pacing::External).await;
    let mut middle = engine(middle_authority, &seed, Pacing::External).await;
    let tail = engine(tail_authority, &[], Pacing::External).await;

    let leader_addr = loopback_addr();
    let middle_addr = loopback_addr();
    let middle_identity = middle.signer().pubkey();
    let tail_identity = tail.signer().pubkey();
    {
        let _guard = leader.barrier().await.unwrap();
        keeper::testkit::seal_and_archive(&leader).await;
    }
    let mut leader_dispatcher = dispatcher(leader_addr, &leader, &[middle_identity]).await;
    middle = restart_from_snapshot(leader_addr, middle).await;
    let mut middle_positions = stream(leader_addr, &mut middle);
    let mut middle_dispatcher = dispatcher(middle_addr, &middle, &[tail_identity]).await;
    let tail = restart_from_snapshot(middle_addr, tail).await;

    // Subscribe before the boundary because this seal is driven by replication,
    // outside the testkit's race-free seal-and-archive helper.
    let mut archives = middle.accounts().subscribe_snapshots().await;

    // Cross the seal live rather than during handshake catch-up.
    increment(&leader, state).await;
    leader.seal_and_archive().await;
    let expected = leader.sync().await;
    await_replication(&mut middle_positions, &middle, expected, state, 1).await;
    assert_eq!(
        middle.superblocks().sealed(),
        leader.superblocks().sealed(),
        "middle sealed the replicated boundary to the leader's checksum"
    );
    time::timeout(TIMEOUT, archives.recv())
        .await
        .expect("middle archives its replicated seal in time")
        .unwrap();

    // Keep the archive behind live state so restore and streaming are distinguishable.
    let expected = commit_increment(&mut leader, state).await;
    await_replication(&mut middle_positions, &middle, expected, state, 2).await;

    // The successor archive must become the only answer to the tail's cursor.
    truncate(middle.ledger()); // initial segment
    truncate(middle.ledger()); // tail's installed snapshot segment
    assert!(
        middle.ledger().cursor(tail.superblocks().position().superblock).is_none(),
        "tail cursor was retained away"
    );

    let mut tail = restart_from_snapshot(middle_addr, tail).await;
    assert_eq!(
        load_v42_data(&tail, state),
        Some(1),
        "tail restores the middle's own archive, not the state streamed past it"
    );

    let mut tail_positions = stream(middle_addr, &mut tail);
    await_replication(&mut tail_positions, &tail, expected, state, 2).await;

    // Both hops cross the next seal live.
    increment(&leader, state).await;
    leader.seal_and_archive().await;
    let expected = leader.sync().await;
    await_replication(&mut middle_positions, &middle, expected, state, 3).await;
    await_replication(&mut tail_positions, &tail, expected, state, 3).await;
    assert_eq!(middle.superblocks().sealed(), leader.superblocks().sealed());
    assert_eq!(tail.superblocks().sealed(), leader.superblocks().sealed());

    tail.close().await;
    middle.close().await;
    middle_dispatcher.terminate().await;
    leader_dispatcher.terminate().await;
    leader.close().await;
}
