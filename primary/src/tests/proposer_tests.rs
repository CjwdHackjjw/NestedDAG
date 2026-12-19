// Copyright(C) Facebook, Inc. and its affiliates.
use super::*;
use crate::aggregators::CertificatesAggregator;
use crate::common::{certificate, committee, headers, keys};
use tokio::sync::mpsc::channel;

#[tokio::test]
async fn propose_empty() {
    let (name, secret) = keys().pop().unwrap();
    let signature_service = SignatureService::new(secret);

    let (_tx_parents, rx_parents) = channel(1);
    let (_tx_our_digests, rx_our_digests) = channel(1);
    let (tx_headers, mut rx_headers) = channel(1);
    let (tx_timeout, _rx_timeout) = channel(1);
    let (_tx_timeout_cert, rx_timeout_cert) = channel(1);
    let (tx_no_vote, _rx_no_vote) = channel(1);

    // Spawn the proposer.
    Proposer::spawn(
        name,
        committee(),
        signature_service,
        /* header_size */ 1_000,
        /* max_header_delay */ 20,
        /* rx_core */ rx_parents,
        /* rx_workers */ rx_our_digests,
        /* tx_core */ tx_headers,
        tx_timeout,
        rx_timeout_cert,
        tx_no_vote,
        channel(1).1,
    );

    // Ensure the proposer makes a correct empty header.
    let header = rx_headers.recv().await.unwrap();
    assert_eq!(header.round, 1);
    assert!(header.payload.is_empty());
    assert!(header.verify(&committee()).is_ok());
}

#[tokio::test]
async fn propose_payload() {
    let (name, secret) = keys().pop().unwrap();
    let signature_service = SignatureService::new(secret);

    let (_tx_parents, rx_parents) = channel(1);
    let (tx_our_digests, rx_our_digests) = channel(1);
    let (tx_headers, mut rx_headers) = channel(1);
    let (tx_timeout, _rx_timeout) = channel(1);
    let (_tx_timeout_cert, rx_timeout_cert) = channel(1);
    let (tx_no_vote, _rx_no_vote) = channel(1);

    // Spawn the proposer.
    Proposer::spawn(
        name,
        committee(),
        signature_service,
        /* header_size */ 32,
        /* max_header_delay */ 1_000_000, // Ensure it is not triggered.
        /* rx_core */ rx_parents,
        /* rx_workers */ rx_our_digests,
        /* tx_core */ tx_headers,
        tx_timeout,
        rx_timeout_cert,
        tx_no_vote,
        channel(1).1,
    );

    // Send enough digests for the header payload.
    let digest = Digest(name.0);
    let worker_id = 0;
    tx_our_digests
        .send((digest.clone(), worker_id))
        .await
        .unwrap();

    // Ensure the proposer makes a correct header from the provided payload.
    let header = rx_headers.recv().await.unwrap();
    assert_eq!(header.round, 1);
    assert_eq!(header.payload.get(&digest), Some(&worker_id));
    assert!(header.verify(&committee()).is_ok());
}

#[tokio::test]
async fn late_leader_parent_unblocks_next_header() {
    let committee = committee();
    let (name, secret) = keys().pop().unwrap();
    let (tx_parents, rx_parents) = channel(2);
    let (tx_payload, rx_payload) = channel(1);
    let (tx_headers, mut rx_headers) = channel(1);
    Proposer::spawn(
        name,
        committee.clone(),
        SignatureService::new(secret),
        32,
        60_000,
        rx_parents,
        rx_payload,
        tx_headers,
        channel(1).0,
        channel(1).1,
        channel(1).0,
        channel(1).1,
    );

    tx_payload.send((Digest(name.0), 0)).await.unwrap();
    let first = tokio::time::timeout(Duration::from_secs(2), rx_headers.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.round, 1);

    let mut parents: Vec<_> = headers().iter().map(certificate).collect();
    let leader = committee.leader(1);
    parents.sort_by_key(|cert| cert.origin() == leader);
    let expected_parents = parents.iter().map(|cert| cert.digest()).collect();
    let mut aggregator = CertificatesAggregator::new();
    for parent in parents {
        if let Some(update) = aggregator.append(parent, &committee).unwrap() {
            tx_parents.send((update, 1)).await.unwrap();
        }
    }
    tx_payload.send((Digest::default(), 0)).await.unwrap();

    let header = tokio::time::timeout(Duration::from_secs(2), rx_headers.recv())
        .await
        .expect("late leader should unblock round 2 without a timeout certificate")
        .unwrap();
    assert_eq!(header.round, 2);
    assert_eq!(header.parents, expected_parents);
}
