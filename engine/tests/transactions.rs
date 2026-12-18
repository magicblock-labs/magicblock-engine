//! Engine transaction submission: request-owned execution results, simulation
//! without account commits, and queue-only scheduling. Also covers retained
//! receipts, signature observers, duplicate admission, and client wire formats.
#![cfg(test)]

use std::{sync::Arc, time::Duration};

use agave_transaction_view::MAX_STANDARD_TRANSACTION_SIZE;
use engine::{
    feed::{AccountSelector, Interest, Memcmp, TransactionCandidates, TransactionInterest, Update},
    testkit::TestEngine,
};
use keeper::testkit::{
    V42_ID, WireVersion, decode_v42, load_v42_data, load_v42_lamports, sign_versioned_instructions,
    signed_view, store_v42, v42_padded_value, v42_sum,
};
use nucleus::KB;
use solana_account::{AccountMode, ReadableAccount};
use solana_instruction_error::InstructionError;
use solana_packet::PACKET_DATA_SIZE;
use solana_transaction::TransactionError;
use tokio::{sync::oneshot::error::TryRecvError, time};
use v42_calculator_interface::builder::{Expr as E, transfer};

// The Engine accepts the same standard wire formats produced by Solana clients
// on either side of the canonical packet boundary. The wide form reads every
// supplied account, while the batched form independently exercises instruction
// framing instead of relying on one large payload.
#[tokio::test(flavor = "multi_thread")]
async fn client_transaction_formats_execute_below_and_above_packet_limit() {
    const WIDE_OPERANDS: usize = 32;
    const V1_WIDE_OPERANDS: usize = 96 - 3; // payer, output, and program
    const BATCHED_INSTRUCTIONS: usize = 32;
    const BATCHED_TERMS: usize = 16;
    const FOUR_KIB: usize = 4 * KB;

    let te = TestEngine::new().await;
    let operands: Vec<_> = (0..V1_WIDE_OPERANDS)
        .map(|_| store_v42(&te, 1, AccountMode::Delegated))
        .collect();

    for version in [WireVersion::Legacy, WireVersion::V0, WireVersion::V1] {
        let output = store_v42(&te, 0, AccountMode::Magic);
        let (_, small) = sign_versioned_instructions(
            te.signer(),
            version,
            [E::lit(42).compose(output, &[])],
            te.blockhash(),
        );
        assert!(small.len() < PACKET_DATA_SIZE,);
        te.execute(small).await.expect("small v42 transaction succeeds");
        assert_eq!(load_v42_data(&te, output), Some(42));

        let wide_operands = match version {
            WireVersion::Legacy | WireVersion::V0 => &operands[..WIDE_OPERANDS],
            WireVersion::V1 => operands.as_slice(),
        };
        let output = store_v42(&te, 0, AccountMode::Magic);
        let (_, wide) = sign_versioned_instructions(
            te.signer(),
            version,
            [v42_sum(output, wide_operands)],
            te.blockhash(),
        );
        assert!(wide.len() > PACKET_DATA_SIZE);
        assert!(wide.len() < MAX_STANDARD_TRANSACTION_SIZE);
        te.execute(wide).await.expect("wide v42 transaction succeeds");
        assert_eq!(load_v42_data(&te, output), Some(wide_operands.len() as i64));

        let output = store_v42(&te, 0, AccountMode::Magic);
        let instructions: Vec<_> = (0..BATCHED_INSTRUCTIONS)
            .map(|value| v42_padded_value(output, value as i64, BATCHED_TERMS))
            .collect();
        let (_, batched) =
            sign_versioned_instructions(te.signer(), version, &instructions, te.blockhash());
        assert!(batched.len() > FOUR_KIB);
        assert!(batched.len() < MAX_STANDARD_TRANSACTION_SIZE);
        te.execute(batched).await.expect("batched v42 transaction succeeds");
        assert_eq!(
            load_v42_data(&te, output),
            Some((BATCHED_INSTRUCTIONS - 1) as i64)
        );
    }

    te.close().await;
}

// Simulation runs against live state through the dedicated simulation channel
// but must not commit; execution of the same transfer does.
#[tokio::test(flavor = "multi_thread")]
async fn simulate_does_not_commit_execute_does() {
    let te = TestEngine::new().await;
    let source = store_v42(&te, 0, AccountMode::Delegated);
    let recipient = store_v42(&te, 0, AccountMode::Magic);
    let source_before = load_v42_lamports(&te, source).expect("source exists");
    let recipient_before = load_v42_lamports(&te, recipient).expect("recipient exists");
    let ixs = [transfer(source, recipient, 42)];

    // The record's post-execution account copy proves simulation actually ran
    // the program, not merely that the channel round-tripped.
    let record = te.simulate(&ixs).await.expect("simulation resolves");
    let executed = record.result.expect("simulated transaction processes");
    assert!(executed.was_successful(), "simulated execution succeeds");
    let (_, simulated_source) = executed
        .loaded_transaction
        .accounts
        .iter()
        .find(|(key, _)| *key == source)
        .expect("simulation loaded the source account");
    assert_eq!(
        simulated_source.lamports(),
        source_before - 42,
        "simulation debited its source copy"
    );
    let (_, simulated_recipient) = executed
        .loaded_transaction
        .accounts
        .iter()
        .find(|(key, _)| *key == recipient)
        .expect("simulation loaded the recipient account");
    assert_eq!(
        simulated_recipient.lamports(),
        recipient_before + 42,
        "simulation credited its recipient copy"
    );
    assert_eq!(
        load_v42_lamports(&te, source).expect("source remains"),
        source_before,
        "simulation leaves the live source untouched"
    );
    assert_eq!(
        load_v42_lamports(&te, recipient).expect("recipient remains"),
        recipient_before,
        "simulation leaves the live recipient untouched"
    );

    assert!(te.execute(&ixs).await.is_ok(), "execution resolves");
    assert_eq!(
        load_v42_lamports(&te, source).expect("source remains"),
        source_before - 42,
        "execution commits the source debit"
    );
    assert_eq!(
        load_v42_lamports(&te, recipient).expect("recipient remains"),
        recipient_before + 42,
        "execution commits the recipient credit"
    );

    te.close().await;
}

/// Proves live and retained metadata agree, and overlapping sparse selectors
/// receive each exact image before the slot marker even when drained late.
#[tokio::test(flavor = "multi_thread")]
async fn processed_transaction_details_roundtrip() {
    let mut te = TestEngine::new().await;
    let slot = te.blocks().current_slot();
    let output = store_v42(&te, 0, AccountMode::Delegated);
    let other = store_v42(&te, 0, AccountMode::Delegated);
    let (selected_signature, selected) = signed_view(&te, None, E::lit(-2).compose(other, &[]));
    let mut feed = te.open_feed().unwrap();
    let generation = feed
        .replace_interest(Interest {
            accounts: vec![
                AccountSelector {
                    id: 1,
                    accounts: vec![output, output],
                    owners: vec![V42_ID],
                    data_size: Some(8),
                    memcmp: vec![Memcmp { offset: 1, bytes: vec![0] }],
                },
                AccountSelector {
                    id: 2,
                    accounts: vec![],
                    owners: vec![V42_ID],
                    data_size: Some(8),
                    memcmp: vec![Memcmp { offset: 7, bytes: vec![0] }],
                },
                AccountSelector {
                    id: 3,
                    accounts: vec![output],
                    owners: vec![],
                    data_size: None,
                    memcmp: vec![Memcmp {
                        offset: usize::MAX,
                        bytes: vec![0],
                    }],
                },
            ],
            transactions: TransactionInterest {
                succeeded: TransactionCandidates::Any {
                    signatures: vec![selected_signature],
                    accounts: vec![output],
                },
                failed: TransactionCandidates::None,
            },
            slots: true,
        })
        .unwrap();
    let mut expected = Vec::new();

    // Negative images don't match the owner selector. Of these two successful
    // transactions, only the explicitly subscribed signature enters the feed.
    let (miss_signature, miss) = signed_view(&te, None, E::lit(-1).compose(other, &[]));
    te.execute(miss).await.unwrap();
    te.execute(selected).await.unwrap();
    assert!(matches!(
        feed.recv().await.unwrap().unwrap().update,
        Update::Transaction { execution, .. }
            if execution.header.signature == selected_signature
    ));

    let mut logs = te.transactions().subscribe_logs(output).await;
    for value in [7, 42, 99] {
        let ix = E::lit(value).cpi().compose(output, &[]);
        let (signature, transaction) = signed_view(&te, None, ix.clone());
        let bytes = transaction.inner_data().as_ref().clone();

        te.execute(&[ix]).await.expect("processed transaction succeeds");
        expected.push((signature, bytes, value));
    }

    te.advance(1).await;
    te.sync().await;
    assert!(te.transactions().get(miss_signature).await.unwrap().is_some());

    for (signature, bytes, value) in expected {
        let event = feed.recv().await.unwrap().unwrap();
        assert_eq!(event.generation, generation);
        let Update::Transaction { view, execution } = event.update else {
            panic!("expected the public transaction before its account write");
        };
        assert_eq!(view.data(), bytes.as_slice());
        let observed =
            logs.try_recv().expect("the keyed log observer also received the transaction");
        assert!(Arc::ptr_eq(
            view.inner_data(),
            observed.transaction.inner_data()
        ));
        assert_eq!(execution.header.signature, signature);
        assert_eq!(execution.header.slot, slot);
        assert!(execution.header.result.is_ok());
        let Update::Account {
            slot: write_slot,
            pubkey,
            image,
            selector_ids,
        } = feed.recv().await.unwrap().unwrap().update
        else {
            panic!("expected one account event for both selectors");
        };
        assert_eq!(write_slot, slot);
        assert_eq!(pubkey, output);
        assert_eq!(decode_v42(&image), value);
        assert_eq!(selector_ids.as_slice(), &[1, 2]);
        let response = te
            .transactions()
            .get(signature)
            .await
            .expect("ledger read succeeds")
            .expect("processed transaction is retained");
        assert_eq!(response.transaction, bytes);
        assert_eq!(response.execution.header.signature, signature);
        assert_eq!(response.execution.header.slot, slot);
        assert!(response.execution.header.result.is_ok());

        let details = response.execution.details.expect("execution details retained");
        assert_eq!(
            details.compute_units,
            execution.details.as_ref().unwrap().compute_units
        );
        assert_eq!(
            details.fee, 0,
            "the engine does not charge transaction fees"
        );
        assert!(
            !details.balances.pre.is_empty(),
            "native balances were recorded"
        );
        assert_eq!(
            details.balances.pre, details.balances.post,
            "the calculator changes account data, not lamports"
        );
        assert!(details.logs.iter().any(|line| line.contains("v42:")));
        assert!(details.compute_units > 0);
        assert!(
            details
                .cpi
                .as_ref()
                .is_some_and(|groups| groups.iter().any(|group| !group.0.is_empty())),
            "the nested expression retains its CPI trace"
        );
        let returned = details.return_data.expect("CPI return data retained");
        assert_eq!(returned.program, v42_calculator_interface::ID.to_bytes());
        assert_eq!(returned.data.as_slice(), &value.to_le_bytes());
    }

    assert!(matches!(
        feed.recv().await.unwrap().unwrap().update,
        Update::SlotClosed(block) if block.slot == slot
    ));
    te.close().await;
}

/// Proves a committed failure reaches both its caller and signature observers,
/// including late observers, without changing the output account.
#[tokio::test(flavor = "multi_thread")]
async fn failed_execution_surfaces_error_result() {
    let mut te = TestEngine::new().await;
    let output = store_v42(&te, 5, AccountMode::Magic);
    let mut feed = te.open_feed().unwrap();
    feed.replace_interest(Interest {
        accounts: vec![AccountSelector {
            id: 1,
            accounts: vec![output],
            owners: vec![],
            data_size: None,
            memcmp: vec![],
        }],
        transactions: TransactionInterest {
            failed: TransactionCandidates::All,
            ..Default::default()
        },
        slots: true,
    })
    .unwrap();
    // MIN - 1 overflows the program's checked_sub before any write.
    let ixs = [(E::lit(i64::MIN) - E::lit(1)).compose(output, &[])];
    let (signature, transaction) = signed_view(&te, None, ixs[0].clone());
    let observer = te.transactions().subscribe_signature(signature).await;

    let error = te.execute(transaction).await.expect_err("overflow yields an error result");
    assert_eq!(observer.await.unwrap().result, Err(error.clone()));
    let late = te.transactions().subscribe_signature(signature).await;
    assert_eq!(late.await.unwrap().result, Err(error.clone()));
    // CalcError::Arithmetic = 6; its discriminants are stable for tests.
    assert_eq!(
        error,
        TransactionError::InstructionError(0, InstructionError::Custom(6)),
        "the program's own failure is surfaced, not a substitute"
    );
    assert_eq!(
        load_v42_data(&te, output),
        Some(5),
        "failed execution commits no writes"
    );

    te.execute(&[E::lit(1).compose(store_v42(&te, 0, AccountMode::Magic), &[])])
        .await
        .unwrap();
    te.advance(1).await;
    let Update::Transaction { execution, .. } = feed.recv().await.unwrap().unwrap().update else {
        panic!("the failed transaction still reaches the feed");
    };
    assert_eq!(execution.header.signature, signature);
    assert_eq!(execution.header.result, Err(error));
    assert!(
        matches!(
            feed.recv().await.unwrap().unwrap().update,
            Update::SlotClosed(_)
        ),
        "failed execution must not publish an account image"
    );

    te.close().await;
}

/// Proves scheduling acknowledges queueing before admission and repeated bytes
/// execute once without consuming signature observers registered around resends.
/// The same barrier also holds simulation until execution is allowed to resume.
/// Later writes prove that stalling one WebSocket does not block other feeds.
#[tokio::test(flavor = "multi_thread")]
async fn schedule_is_fire_and_forget() {
    let te = TestEngine::new().await;
    let output = store_v42(&te, 0, AccountMode::Magic);
    let mut updates = te.accounts().subscribe(output).await;
    let (signature, transaction) =
        signed_view(&te, None, (E::acc(0) + E::lit(7)).compose(output, &[]));
    let mut first = te.transactions().subscribe_signature(signature).await;
    let barrier = te.barrier().await.unwrap();
    {
        let simulation = te
            .transaction(transaction.inner_data().as_ref().clone())
            .unwrap()
            .simulate(true);
        tokio::pin!(simulation);
        // Poll the request into the simulator queue; it must not run across this boundary.
        assert!(time::timeout(Duration::from_millis(50), &mut simulation).await.is_err());
    }
    for _ in 0..3 {
        te.transaction(transaction.inner_data().as_ref().clone())
            .unwrap()
            .schedule()
            .await
            .unwrap();
    }
    let second = te.transactions().subscribe_signature(signature).await;
    te.transaction(transaction.inner_data().as_ref().clone())
        .unwrap()
        .schedule()
        .await
        .unwrap();
    // Queue acknowledgement must not wait for admission behind this barrier.
    assert!(matches!(first.try_recv(), Err(TryRecvError::Empty)));
    drop(barrier);
    let txn = transaction.inner_data().as_ref().clone();
    let simulation = te.transaction(txn).unwrap().simulate(true);
    assert!(simulation.await.unwrap().is_ok());
    assert_eq!(first.await.unwrap().result, Ok(()));
    assert_eq!(second.await.unwrap().result, Ok(()));
    assert_eq!(
        te.transaction(transaction).unwrap().execute().await.unwrap(),
        Err(TransactionError::AlreadyProcessed)
    );
    let late = te.transactions().subscribe_signature(signature).await;
    assert_eq!(late.await.unwrap().result, Ok(()));

    let account = updates.recv().await.expect("scheduled write reaches the subscriber");
    assert_eq!(
        decode_v42(&account),
        7,
        "scheduled transaction commits the write"
    );
    assert_eq!(
        load_v42_data(&te, output),
        Some(7),
        "duplicates never repeat the increment"
    );

    let mut feed = te.open_feed().unwrap();
    feed.replace_interest(Interest {
        accounts: vec![AccountSelector {
            id: 1,
            accounts: vec![output],
            owners: vec![],
            data_size: None,
            memcmp: vec![],
        }],
        ..Default::default()
    })
    .unwrap();
    let mut stalled = te.accounts().subscribe(output).await;
    for value in 8..80 {
        te.execute(&[E::lit(value).compose(output, &[])]).await.unwrap();
        let websocket = updates.recv().await.unwrap();
        assert_eq!(decode_v42(&websocket), value);
        let Update::Account { image, .. } = feed.recv().await.unwrap().unwrap().update else {
            panic!("expected an account update while another receiver is stalled");
        };
        assert_eq!(decode_v42(&image), value);
        assert!(Arc::ptr_eq(&websocket.data_clone(), &image.data_clone()));
    }
    // More writes than the stalled receiver's queue capacity did not gap either
    // healthy stream. The stalled receiver gets its buffered prefix and closes.
    for value in 8..72 {
        assert_eq!(decode_v42(&stalled.recv().await.unwrap()), value);
    }
    assert!(stalled.recv().await.is_none());
    te.close().await;
}
