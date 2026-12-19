// Copyright(C) Facebook, Inc. and its affiliates.
use super::*;
use crate::common::{keys, transaction};
use tokio::net::TcpListener;
use tokio_util::codec::{Framed, LengthDelimitedCodec};
use tokio::sync::mpsc::channel;

#[tokio::test]
async fn partition_broadcasts_only_to_own_group() {
    let mut authorities: Vec<_> = keys().into_iter().map(|(key, _)| key).collect();
    authorities.sort_unstable();
    let same = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let other = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (tx_transaction, rx_transaction) = channel(1);
    let (tx_batch, mut rx_batch) = channel(1);

    BatchMaker::spawn(
        transaction().len(),
        60_000,
        rx_transaction,
        tx_batch,
        vec![
            (authorities[1], same.local_addr().unwrap()),
            (authorities[2], other.local_addr().unwrap()),
        ],
        true,
        std::iter::once(PARTITION_EFFECT).collect(),
        std::iter::once(0).collect(),
        std::iter::once(60_000).collect(),
        std::iter::once(2).collect(),
        authorities.clone(),
        authorities[0],
    );

    tx_transaction.send(transaction()).await.unwrap();
    let local = tokio::time::timeout(Duration::from_secs(2), rx_batch.recv())
        .await.unwrap().unwrap();
    let (stream, _) = tokio::time::timeout(Duration::from_secs(2), same.accept())
        .await.unwrap().unwrap();
    let mut framed = Framed::new(stream, LengthDelimitedCodec::new());
    let received = tokio::time::timeout(Duration::from_secs(2), framed.next())
        .await.unwrap().unwrap().unwrap();
    assert_eq!(received.as_ref(), local.as_slice());
    assert!(tokio::time::timeout(Duration::from_millis(30), other.accept()).await.is_err());
}

#[tokio::test]
async fn make_batch() {
    let (tx_transaction, rx_transaction) = channel(1);
    let (tx_message, mut rx_message) = channel(1);
    let dummy_addresses = vec![(PublicKey::default(), "127.0.0.1:0".parse().unwrap())];

    // Spawn a `BatchMaker` instance.
    BatchMaker::spawn(
        /* max_batch_size */ 200,
        /* max_batch_delay */ 1_000_000, // Ensure the timer is not triggered.
        rx_transaction,
        tx_message,
        dummy_addresses,
        false,
        VecDeque::new(),
        VecDeque::new(),
        VecDeque::new(),
        VecDeque::new(),
        Vec::new(),
        PublicKey::default(),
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
        rx_transaction,
        tx_message,
        dummy_addresses,
        false,
        VecDeque::new(),
        VecDeque::new(),
        VecDeque::new(),
        VecDeque::new(),
        Vec::new(),
        PublicKey::default(),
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
