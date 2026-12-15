//! Subscription fanout primitives, transaction-append dedup

use super::{TestKeeper, signed_tx};
use crate::{
    ExecutionRecord, Keeper, ResolvedTransaction, TransactionStatus,
    error::KeeperError,
    feed::{AccountSelector, Error as FeedError, Interest, TransactionInterest, Update},
    subscriptions::{Multicast, Signatures, Subscription, Unicast},
};
use nucleus::{
    ledger::Block,
    testkit::{V42_ID, signed_view},
};
use solana_account::AccountSharedData;
use solana_hash::Hash;
use solana_instruction::Instruction;
use solana_keypair::Keypair;
use solana_pubkey::Pubkey;
use solana_signature::Signature;
use solana_transaction_error::TransactionError;

/// Proves unicast exclusivity and nonblocking delivery, persistent fanout,
/// terminal fanout, slow multicast receiver removal, and native feed bounds.
#[tokio::test]
async fn subscribers_send_semantics() {
    let unicast = Unicast::new(Subscription::Transactions);
    let mut unicast_rx = unicast.subscribe().unwrap();
    assert!(unicast.subscribe().is_err());
    // Both sends complete before the consumer drains either notification.
    unicast.send(|| 1);
    unicast.send(|| 2);
    assert_eq!(unicast_rx.recv().await, Some(1));
    assert_eq!(unicast_rx.recv().await, Some(2));

    drop(unicast_rx);
    assert!(unicast.subscribe().is_err());

    let multicast = Multicast::new(1, Subscription::Accounts);
    multicast.send(&1, &9);
    assert!(multicast.is_empty());
    let mut first = multicast.subscribe(1).await;
    let mut second = multicast.subscribe(1).await;
    multicast.send(&1, &10);
    assert_eq!(first.recv().await, Some(10));
    assert_eq!(second.recv().await, Some(10));
    multicast.send(&1, &11);
    multicast.send(&1, &12);
    assert_eq!(first.recv().await, Some(11));
    assert_eq!(first.recv().await, None);
    assert_eq!(second.recv().await, Some(11));
    assert_eq!(second.recv().await, None);

    // Overflow removed the last receivers. Registration must reopen
    // delivery, and pruning a different key must not hide the remaining one.
    let mut healthy = multicast.subscribe(2).await;
    let closed = multicast.subscribe(3).await;
    drop(closed);
    multicast.send(&3, &0);
    assert!(!multicast.is_empty());
    multicast.send(&2, &13);
    assert_eq!(healthy.recv().await, Some(13));
    drop(healthy);
    multicast.send(&2, &0);
    assert!(multicast.is_empty());

    let signatures = Signatures::default();
    let signature = Signature::from([1; 64]);
    signatures.send(&signature, &TransactionStatus { slot: 19, result: Ok(()) });
    let first = signatures.subscribe(signature).await;
    let closed = signatures.subscribe(signature).await;
    drop(closed);
    signatures.cleanup().await;
    assert!(matches!(
        first.try_recv(),
        Err(oneshot::TryRecvError::Empty)
    ));
    let second = signatures.subscribe(signature).await;
    signatures.send(&signature, &TransactionStatus { slot: 20, result: Ok(()) });
    assert_eq!(first.await.unwrap().slot, 20);
    assert_eq!(second.await.unwrap().slot, 20);
    let third = signatures.subscribe(signature).await;
    signatures.send(&signature, &TransactionStatus { slot: 21, result: Ok(()) });
    assert_eq!(third.await.unwrap().slot, 21);
    let closed = signatures.subscribe(signature).await;
    drop(closed);
    signatures.cleanup().await;
    signatures.cleanup().await;
    let reopened = signatures.subscribe(signature).await;
    signatures.send(&signature, &TransactionStatus { slot: 22, result: Ok(()) });
    assert_eq!(reopened.await.unwrap().slot, 22);

    let keeper = TestKeeper::new().await;
    check_feed(&keeper).await;
    keeper.close().await;
}

/// Checks generation cutover, overflow isolation at production capacity, and shutdown draining.
async fn check_feed(keeper: &Keeper) {
    const CAPACITY: u64 = 8_192;

    let slots = || Interest {
        slots: true,
        ..Default::default()
    };
    let mut feed = keeper.open_feed().unwrap();
    assert!(keeper.subscriptions.feed.publisher().is_none());
    assert!(matches!(
        keeper.open_feed(),
        Err(KeeperError::Feed(FeedError::AlreadyRegistered))
    ));
    let first = feed.replace_interest(slots()).unwrap();
    let previous = keeper.subscriptions.feed.publisher();
    assert!(matches!(
        feed.replace_interest(Interest {
            accounts: vec![AccountSelector {
                id: 9,
                accounts: vec![],
                owners: vec![],
                data_size: Some(1),
                memcmp: vec![],
            }],
            ..Default::default()
        }),
        Err(KeeperError::Feed(FeedError::UnkeyedSelector(9)))
    ));
    let second = feed.replace_interest(slots()).unwrap();
    assert_eq!(second, first + 1);
    keeper
        .subscriptions
        .feed
        .publisher()
        .as_deref()
        .unwrap()
        .publish_slot(Block::new(1, 0));
    // Simulate an executor that saw the previous table and published later.
    previous.as_deref().unwrap().publish_slot(Block::new(2, 0));
    drop(previous);
    assert_eq!(feed.recv().await.unwrap().unwrap().generation, second);
    assert_eq!(feed.recv().await.unwrap().unwrap().generation, first);
    let retired = keeper.subscriptions.feed.publisher();
    drop(feed);

    let key = Pubkey::new_unique();
    let mut websocket = keeper.accounts().subscribe(key).await;
    let mut feed = keeper.open_feed().unwrap();
    feed.replace_interest(Interest {
        accounts: vec![AccountSelector {
            id: 1,
            accounts: vec![key],
            owners: vec![],
            data_size: None,
            memcmp: vec![],
        }],
        ..slots()
    })
    .unwrap();
    // A producer holding the dropped registration cannot reach its replacement.
    retired.as_deref().unwrap().publish_slot(Block::new(0, 0));
    drop(retired);
    let publication = keeper.subscriptions.feed.publisher();
    let publisher = publication.as_deref().unwrap();
    for slot in 1..=CAPACITY {
        publisher.publish_slot(Block::new(slot, 0));
    }
    // A full queue still delivers. One dequeue makes room for exactly one more event.
    assert!(matches!(
        feed.recv().await.unwrap().unwrap().update,
        Update::SlotClosed(Block { slot: 1, .. })
    ));
    publisher.publish_slot(Block::new(CAPACITY + 1, 0));
    // The first write overflows native delivery; both must reach the keyed receiver.
    for lamports in [1, 2] {
        let account = AccountSharedData::new(lamports, 0, &V42_ID);
        let mut entry = (key, account.clone());
        keeper.subscriptions.publish_accounts(
            &mut [&mut entry],
            CAPACITY + 1,
            Some(publisher),
            false,
        );
        assert_eq!(websocket.try_recv().unwrap(), account);
    }
    assert!(matches!(
        feed.recv().await,
        Err(KeeperError::Feed(FeedError::Overflow))
    ));
    assert!(keeper.subscriptions.feed.publisher().is_none());
    assert!(matches!(
        keeper.open_feed(),
        Err(KeeperError::Feed(FeedError::AlreadyRegistered))
    ));
    assert!(matches!(
        feed.replace_interest(slots()),
        Err(KeeperError::Feed(FeedError::Closed))
    ));
    assert!(feed.recv().await.unwrap().is_none());
    drop(publication);
    drop(feed);

    let mut feed = keeper.open_feed().unwrap();
    feed.replace_interest(slots()).unwrap();
    let publication = keeper.subscriptions.feed.publisher();
    let publisher = publication.as_deref().unwrap();
    publisher.publish_slot(Block::new(99, 0));
    publisher.publish_slot(Block::new(100, 0));
    feed.replace_interest(Interest::default()).unwrap();
    assert!(keeper.subscriptions.feed.publisher().is_none());
    keeper.subscriptions.feed.shutdown();
    assert!(matches!(
        feed.replace_interest(slots()),
        Err(KeeperError::Feed(FeedError::Closed))
    ));
    // Normal shutdown keeps queued events even after interest has been cleared.
    for expected in [99, 100] {
        assert!(matches!(
            feed.recv().await.unwrap().unwrap().update,
            Update::SlotClosed(Block { slot, .. }) if slot == expected
        ));
    }
    assert!(feed.recv().await.unwrap().is_none());
    drop(feed);
    assert!(matches!(
        keeper.open_feed(),
        Err(KeeperError::Feed(FeedError::Closed))
    ));
}

/// Proves admission rejections reserve signatures without publishing execution
/// status or consuming any observer, including observers of invalid blockhashes.
#[tokio::test]
async fn append_dedup_and_status_sentinel() {
    let keeper = TestKeeper::new().await;
    let (signature, txn) = signed_tx();
    let original = keeper.transactions().subscribe_signature(signature).await;

    // First append writes to the ledger; the duplicate is dropped.
    assert!(
        keeper.transactions().append(&txn).await.unwrap().is_ok(),
        "first append is accepted"
    );
    let duplicate = keeper.transactions().subscribe_signature(signature).await;
    assert_eq!(
        keeper.transactions().append(&txn).await.unwrap(),
        Err(TransactionError::AlreadyProcessed)
    );
    assert!(matches!(
        duplicate.try_recv(),
        Err(oneshot::TryRecvError::Empty)
    ));
    assert!(matches!(
        original.try_recv(),
        Err(oneshot::TryRecvError::Empty)
    ));

    // The sentinel makes status() return None from the cache.
    assert!(keeper.transactions().status(signature).await.unwrap().is_none());

    let payer = Keypair::new();
    let (signature, view) = signed_view(
        &payer,
        [Instruction::new_with_bytes(V42_ID, &[], vec![])],
        Hash::new_from_array([1; 32]),
    );
    let txn =
        ResolvedTransaction::try_new(view, Some(Default::default()), &Default::default()).unwrap();
    let rejected = keeper.transactions().subscribe_signature(signature).await;
    assert_eq!(
        keeper.transactions().append(&txn).await.unwrap(),
        Err(TransactionError::BlockhashNotFound)
    );
    assert!(matches!(
        rejected.try_recv(),
        Err(oneshot::TryRecvError::Empty)
    ));
    assert!(keeper.transactions().status(signature).await.unwrap().is_none());
    assert_eq!(
        keeper.transactions().append(&txn).await.unwrap(),
        Err(TransactionError::AlreadyProcessed)
    );

    let mut feed = keeper.open_feed().unwrap();
    feed.replace_interest(Interest {
        transactions: TransactionInterest::ALL,
        ..Default::default()
    })
    .unwrap();
    keeper
        .transactions()
        .commit_replay(
            &txn,
            ExecutionRecord {
                result: Err(TransactionError::AccountNotFound),
                balances: None,
                slot: keeper.blocks().current_slot(),
            },
        )
        .unwrap();
    keeper.close().await;
    assert!(
        feed.recv().await.unwrap().is_none(),
        "replay did not publish a transaction"
    );
}
