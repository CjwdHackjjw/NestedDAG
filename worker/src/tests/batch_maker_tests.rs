// Copyright(C) Facebook, Inc. and its affiliates.
use super::*;
use crate::common::{committee, transaction};
use tokio::sync::mpsc::channel;

#[tokio::test]
async fn make_batch() {
    let (tx_transaction, rx_transaction) = channel(1);
    let (tx_message, mut rx_message) = channel(1);
    let dummy_addresses = vec![(PublicKey::default(), "127.0.0.1:0".parse().unwrap())];

    // Spawn a `BatchMaker` instance.
    BatchMaker::spawn(
        /* max_batch_size */ 200,
        /* max_batch_delay */ 1_000_000, // Ensure the timer is not triggered.
        Vec::new(),
        &committee(),
        PublicKey::default(),
        rx_transaction,
        tx_message,
        /* workers_addresses */ dummy_addresses,
    );

    // Send enough transactions to seal a batch.
    tx_transaction.send(transaction()).await.unwrap();
    tx_transaction.send(transaction()).await.unwrap();

    // Ensure the batch is as expected.
    let expected_batch = vec![transaction(), transaction()];
    let batch = rx_message.recv().await.unwrap();
    match bincode::deserialize(&batch).unwrap() {
        WorkerMessage::Batch(batch) => assert_eq!(batch, expected_batch),
        _ => panic!("Unexpected message"),
    }
}

#[tokio::test]
async fn batch_timeout() {
    let (tx_transaction, rx_transaction) = channel(1);
    let (tx_message, mut rx_message) = channel(1);
    let dummy_addresses = vec![(PublicKey::default(), "127.0.0.1:0".parse().unwrap())];

    // Spawn a `BatchMaker` instance.
    BatchMaker::spawn(
        /* max_batch_size */ 200,
        /* max_batch_delay */ 50, // Ensure the timer is triggered.
        Vec::new(),
        &committee(),
        PublicKey::default(),
        rx_transaction,
        tx_message,
        /* workers_addresses */ dummy_addresses,
    );

    // Do not send enough transactions to seal a batch..
    tx_transaction.send(transaction()).await.unwrap();

    // Ensure the batch is as expected.
    let expected_batch = vec![transaction()];
    let batch = rx_message.recv().await.unwrap();
    match bincode::deserialize(&batch).unwrap() {
        WorkerMessage::Batch(batch) => assert_eq!(batch, expected_batch),
        _ => panic!("Unexpected message"),
    }
}

#[tokio::test]
async fn partition_broadcasts_in_group_without_replaying_batches() {
    use futures::StreamExt;
    use tokio::net::TcpListener;
    use tokio_util::codec::{Framed, LengthDelimitedCodec};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let same_group = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let keys: Vec<_> = committee().authorities.keys().copied().collect();
    let own_group_peer = keys[1];
    let cross_group_peer = keys[2];
    let origin = Instant::now();
    let (_tx, rx_transaction) = channel(1);
    let (tx_batch, mut rx_batch) = channel(2);
    let mut maker = BatchMaker {
        batch_size: 200,
        max_batch_delay: 50,
        rx_transaction,
        tx_batch,
        workers_addresses: vec![
            (own_group_peer, same_group.local_addr().unwrap()),
            (cross_group_peer, listener.local_addr().unwrap()),
        ],
        current_batch: vec![transaction()],
        current_batch_size: transaction().len(),
        network: SimpleSender::new(),
        partition_windows: vec![(
            origin,
            origin + Duration::from_secs(60),
            [own_group_peer].iter().copied().collect(),
        )],
    };
    maker.seal().await;
    let local = rx_batch.recv().await.unwrap();
    assert!(matches!(
        bincode::deserialize::<WorkerMessage>(&local).unwrap(),
        WorkerMessage::Batch(_)
    ));
    let (stream, _) = tokio::time::timeout(Duration::from_secs(2), same_group.accept())
        .await
        .unwrap()
        .unwrap();
    let mut framed = Framed::new(stream, LengthDelimitedCodec::new());
    let received = tokio::time::timeout(Duration::from_secs(2), framed.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(received.as_ref(), local.as_slice());
    assert!(
        tokio::time::timeout(Duration::from_millis(30), listener.accept())
            .await
            .is_err()
    );

    maker.partition_windows[0].1 = Instant::now();
    maker.current_batch = vec![transaction(), transaction()];
    maker.current_batch_size = transaction().len() * 2;
    maker.seal().await;
    let expected = rx_batch.recv().await.unwrap();
    let (stream, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut framed = Framed::new(stream, LengthDelimitedCodec::new());
    let received = tokio::time::timeout(Duration::from_secs(2), framed.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(received.as_ref(), expected.as_slice());
    assert!(
        tokio::time::timeout(Duration::from_millis(30), framed.next())
            .await
            .is_err()
    );
}
