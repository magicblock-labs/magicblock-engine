//! Startup recovery through Keeper snapshot restoration and Engine ledger replay.
//! Covers clean restart without re-execution, reconstruction from an older snapshot,
//! and refusal to start when replay diverges at a seal or checksum checkpoint.
#![cfg(test)]

use std::{path::PathBuf, time::Duration};

use engine::{EngineError, ReplayError, testkit::TestEngine};
use keeper::testkit::{corrupt, load_v42_data, signed_view, store_v42, v42_padded_value};
use ledger::testkit::{discard_head_index, inspect_published};
use nucleus::ledger::ACCOUNTSDB_SNAPSHOT_FILE;
use solana_account::AccountMode;
use solana_pubkey::Pubkey;
use solana_signature::Signature;
use solana_transaction::TransactionError;
use tokio::time;
use v42_calculator_interface::builder::Expr as E;

/// Commits `K = value` through a full transaction and seals the following
/// superblock, returning its archived snapshot path.
async fn commit_and_seal(te: &mut TestEngine, key: Pubkey, value: i64) -> PathBuf {
    te.execute(&[E::lit(value).compose(key, &[])]).await.unwrap();
    te.seal_and_archive().await
}

/// Verifies startup rejects the original bytes without repeating their state change.
async fn assert_rejected_transaction(
    te: &TestEngine,
    key: Pubkey,
    signature: Signature,
    transaction: Vec<u8>,
    value: i64,
    duplicate_error: TransactionError,
) {
    let status = te
        .transactions()
        .status(signature)
        .await
        .expect("status lookup succeeds")
        .expect("terminal status is restored");
    assert!(
        status.result.is_ok(),
        "successful terminal status is available"
    );

    let result = te
        .transaction(transaction)
        .expect("persisted transaction remains valid")
        .execute()
        .await
        .expect("duplicate submission returns a terminal status");
    assert_eq!(result, Err(duplicate_error));
    assert_eq!(
        load_v42_data(te, key),
        Some(value),
        "duplicate transaction was not executed again"
    );
}

/// Proves snapshot-tail replay verifies fresh checkpoints, rebuilds state, and
/// refreshes processed signatures and preserves epochs at the recovered slot.
///
/// Dropping superblock 2's archive forces the restore back onto snapshot 1, so
/// re-executing B crosses superblock 2's sealed checksum before C is rebuilt
/// from the unindexed head. C must then remain deduplicated after replay.
#[tokio::test(flavor = "multi_thread")]
async fn replay_rebuilds_state_after_counter_lag() {
    let mut te = TestEngine::new().await;
    let key = store_v42(&te, 0, AccountMode::Delegated);

    // A: K = 10 sealed into superblock 1, whose snapshot the restore lands on.
    let s1 = commit_and_seal(&mut te, key, 10).await;
    assert!(s1.exists(), "archived accountsdb snapshot exists on disk");
    assert!(
        s1.ends_with(ACCOUNTSDB_SNAPSHOT_FILE),
        "archive is the compressed accountsdb tarball"
    );
    // B: K = 20 sealed into superblock 2; C increments K and lives only in the
    // ledger's unsealed head, past every archived snapshot.
    let (sealed_signature, sealed) = signed_view(&te, None, v42_padded_value(key, 20, 40));
    te.execute(sealed.inner_data().as_ref().clone()).await.unwrap();
    let s2 = te.seal_and_archive().await;
    let (signature, transaction) =
        signed_view(&te, None, (E::acc(0) + E::lit(1)).compose(key, &[]));
    let transaction = transaction.inner_data().as_ref().clone();
    te.execute(transaction.clone()).await.expect("C commits");
    {
        let _guard = te.barrier().await.unwrap();
        // SAFETY: the execution barrier is held through sampling and append.
        unsafe { te.checkpoint(None) }.unwrap();
    }
    te.advance(2).await;
    te.sync().await;
    assert!(te.transactions().get(signature).await.unwrap().is_some());
    let expected_clock = te.clock(te.blocks().latest());
    assert!(expected_clock.epoch > 0);
    let (dirs, authority) = te.close().await;

    let ledger = dirs.ledger.path();
    discard_head_index(ledger).unwrap();
    let published = inspect_published(ledger, &[sealed_signature, signature].into()).unwrap();
    let [sealed, tail] = published.transactions.as_slice() else {
        panic!("expected the sealed and tail writes: {published:?}");
    };
    assert_eq!(sealed.signature, sealed_signature);
    assert!(sealed.superblock < published.head);
    assert_eq!(sealed.result, Some(Ok(())));
    assert_eq!(tail.signature, signature);
    assert_eq!(tail.superblock, published.head);
    assert_eq!(tail.result, Some(Ok(())));

    // Lag only accountsdb's durable checkpoint in the closed store, preserving
    // valid account content and its checksum.
    corrupt(dirs.accounts.path(), 32, 2);

    // Drop the newest archive so recovery falls back to snapshot 1 (K = 10) and
    // replays both a sealed successor and the unsealed ledger head.
    std::fs::remove_file(&s2).unwrap();

    let te2 = TestEngine::with(dirs, authority).await;
    assert!(te2.transactions().get(sealed_signature).await.unwrap().is_some());
    assert!(te2.transactions().get(signature).await.unwrap().is_none());
    assert_eq!(te2.clock(te2.blocks().latest()), expected_clock);
    let stored: solana_sysvar::clock::Clock = te2
        .get_account(solana_sdk_ids::sysvar::clock::ID)
        .unwrap()
        .deserialize_data()
        .unwrap();
    assert_eq!(stored, expected_clock);
    assert_eq!(
        load_v42_data(&te2, key),
        Some(21),
        "both post-snapshot mutations were rebuilt purely from ledger replay"
    );
    assert_rejected_transaction(
        &te2,
        key,
        signature,
        transaction,
        21,
        TransactionError::AlreadyProcessed,
    )
    .await;
    // The temporary replay sequencer must hand off to a working live one.
    te2.execute(&[E::lit(1).compose(key, &[])])
        .await
        .expect("engine is live after replay");

    te2.close().await;
}

/// Proves an unlogged mutation fails replay at either a full seal or a lightweight
/// checkpoint, including a checkpoint in the unsealed tail after the last snapshot.
#[tokio::test(flavor = "multi_thread")]
async fn replay_aborts_on_checksum_mismatch() {
    for checkpoint in [false, true] {
        let mut te = TestEngine::new().await;
        let key = store_v42(&te, 0, AccountMode::Delegated);
        commit_and_seal(&mut te, key, 10).await;
        // Direct store: lands in persisted state (and superblock 2's checksum)
        // without a ledger entry.
        store_v42(&te, 7, AccountMode::Delegated);
        let s2 = if checkpoint {
            let _guard = te.barrier().await.unwrap();
            // SAFETY: the execution barrier is held through sampling and append.
            unsafe { te.checkpoint(None) }.unwrap();
            None
        } else {
            Some(commit_and_seal(&mut te, key, 20).await)
        };
        te.execute(&[E::lit(30).compose(key, &[])]).await.unwrap();
        te.advance(1).await;
        let (dirs, authority) = te.close().await;

        corrupt(dirs.accounts.path(), 8, 0xABAB_ABAB_ABAB_ABAB);
        if let Some(s2) = s2 {
            std::fs::remove_file(s2).unwrap();
        }

        // This watchdog covers snapshot extraction as well as replay.
        let result = time::timeout(
            Duration::from_secs(30),
            TestEngine::try_with(dirs, authority),
        )
        .await
        .expect("replay aborts in time");
        let error = result.err().expect("diverged checksum refuses startup");
        assert!(
            matches!(error, EngineError::Replay(ReplayError::StateMismatch)),
            "unexpected startup error: {error:?}"
        );
    }
}

/// Proves a clean restart restores processed signatures and the same slot-based
/// epoch without re-execution.
///
/// Persisted state reopens as-is with the clean-shutdown volatile dump. A failed
/// execution still counts on both durable sides without writing accounts. The
/// exact successful transaction remains terminal and is rejected on resubmission.
#[tokio::test(flavor = "multi_thread")]
async fn clean_restart_reopens_persisted_and_volatile_state() {
    let mut te = TestEngine::new().await;
    let key = store_v42(&te, 0, AccountMode::Delegated);
    commit_and_seal(&mut te, key, 10).await;
    te.execute(&[E::lit(20).compose(key, &[])]).await.unwrap();
    let failed = (E::lit(i64::MIN) - E::lit(1)).compose(key, &[]);
    assert!(
        te.execute(&[failed]).await.is_err(),
        "overflow execution fails"
    );
    assert_eq!(
        load_v42_data(&te, key),
        Some(20),
        "failed execution writes no state"
    );
    let (signature, transaction) =
        signed_view(&te, None, (E::acc(0) + E::lit(1)).compose(key, &[]));
    let transaction = transaction.inner_data().as_ref().clone();
    te.execute(transaction.clone()).await.expect("increment commits");
    te.advance(1).await;
    let direct = store_v42(&te, 7, AccountMode::Delegated);
    let volatile = store_v42(&te, 8, AccountMode::Mirrored);
    let expected_clock = te.clock(te.blocks().latest());
    assert!(expected_clock.epoch > 0);
    let (dirs, authority) = te.close().await;

    let te2 = TestEngine::with(dirs, authority).await;
    assert_eq!(te2.clock(te2.blocks().latest()), expected_clock);
    let stored: solana_sysvar::clock::Clock = te2
        .get_account(solana_sdk_ids::sysvar::clock::ID)
        .unwrap()
        .deserialize_data()
        .unwrap();
    assert_eq!(stored, expected_clock);
    assert_eq!(
        load_v42_data(&te2, key),
        Some(21),
        "persisted tip state reopened as-is"
    );
    assert_rejected_transaction(
        &te2,
        key,
        signature,
        transaction,
        21,
        TransactionError::BlockhashNotFound,
    )
    .await;
    assert_eq!(
        load_v42_data(&te2, direct),
        Some(7),
        "ledger-invisible account intact, so no snapshot was restored"
    );
    assert_eq!(
        load_v42_data(&te2, volatile),
        Some(8),
        "clean shutdown restores volatile state"
    );

    te2.close().await;
}
