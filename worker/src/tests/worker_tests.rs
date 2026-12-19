// Copyright(C) Facebook, Inc. and its affiliates.
use super::*;
use crate::common::{batch_digest, committee_with_base_port, keys, listener, test_store, transaction};
use network::{ReliableSender, SimpleSender};
use primary::{PrimaryWorkerMessage, WorkerPrimaryMessage};

#[tokio::test]
async fn handle_clients_transactions() {
    let (name, _) = keys().pop().unwrap();
    let id = 0;
    let committee = committee_with_base_port(11_000);
    let parameters = Parameters {
        batch_size: 200, // Two transactions.
        ..Parameters::default()
    };

    // Create a new test store.
    let store = test_store("worker_transactions");

    // Spawn a `Worker` instance.
    Worker::spawn(name, id, committee.clone(), parameters, store);

    // Spawn a network listener to receive our batch's digest.
    let primary_address = committee.primary(&name).unwrap().worker_to_primary;
    let expected = bincode::serialize(&WorkerPrimaryMessage::OurBatch(batch_digest(), id)).unwrap();
    let handle = listener(primary_address, Some(Bytes::from(expected)));

    // Spawn enough workers' listeners to acknowledge our batches.
    for (_, addresses) in committee.others_workers(&name, &id) {
        let address = addresses.worker_to_worker;
        let _ = listener(address, /* expected */ None);
    }

    // Send enough transactions to create a batch.
    let mut network = SimpleSender::new();
    let address = committee.worker(&name, &id).unwrap().transactions;
    network.send(address, Bytes::from(transaction())).await;
    network.send(address, Bytes::from(transaction())).await;

    // Ensure the primary received the batch's digest (ie. it did not panic).
    assert!(handle.await.is_ok());

    let worker_address = committee.worker(&name, &id).unwrap().primary_to_worker;
    let message = PrimaryWorkerMessage::Synchronize(Vec::new(), name);
    let mut reliable = ReliableSender::new();
    let ack = reliable
        .send(
            worker_address,
            Bytes::from(bincode::serialize(&message).unwrap()),
        )
        .await;
    let ack = tokio::time::timeout(std::time::Duration::from_secs(2), ack)
        .await
        .expect("Worker did not acknowledge synchronization")
        .unwrap();
    assert_eq!(ack, Bytes::from_static(b"Ack"));
}
