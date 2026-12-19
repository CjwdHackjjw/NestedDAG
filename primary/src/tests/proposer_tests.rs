// Copyright(C) Facebook, Inc. and its affiliates.
use super::*;
use crate::common::{committee, keys};
use tokio::sync::mpsc::channel;

#[tokio::test]
async fn new_safety_round_proposes_without_previous_certificate() {
    let committee = committee();
    let (name, secret) = keys().pop().unwrap();
    let (tx_parents, rx_parents) = watch::channel(Arc::new(ParentUpdate::genesis(&committee)));
    let (_tx_workers, rx_workers) = channel(1);
    let (tx_headers, mut rx_headers) = channel(10);
    Proposer::spawn(
        name,
        committee.clone(),
        SignatureService::new(secret),
        1000,
        10,
        2,
        rx_parents,
        rx_workers,
        tx_headers,
    );
    let first = tokio::time::timeout(Duration::from_secs(2), rx_headers.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.height(), (1, 1));

    // 自身仍没有 (1,1) 的证书，其他作者已达到 quorum。
    let certificates: Vec<_> = committee
        .authorities
        .keys()
        .map(|author| {
            Arc::new(Certificate {
                header: Header {
                    author: *author,
                    round: if *author == name { 0 } else { 1 },
                    safety_round: if *author == name { 0 } else { 1 },
                    ..Header::default()
                },
                ..Certificate::default()
            })
        })
        .collect();

    // 同一安全轮内推进提案轮仍需自身证书。
    tx_parents
        .send(Arc::new(ParentUpdate {
            certificates: certificates.clone(),
            safety_round: 1,
            proposal_round: 2,
            own_recovery: vec![],
        }))
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(200), rx_headers.recv())
            .await
            .is_err()
    );

    // 跨安全轮不再等待自身上一提案的证书。
    tx_parents
        .send(Arc::new(ParentUpdate {
            certificates,
            safety_round: 2,
            proposal_round: 1,
            own_recovery: vec![],
        }))
        .unwrap();
    let second = tokio::time::timeout(Duration::from_secs(2), rx_headers.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second.height(), (2, 1));
}

#[tokio::test]
async fn first_layer_uses_only_current_parent_snapshot() {
    let committee = committee();
    let leader = committee.leader(1);
    let (name, secret) = keys().pop().unwrap();
    let genesis = ParentUpdate::genesis(&committee);
    let (tx_parents, rx_parents) = watch::channel(Arc::new(genesis));
    let (tx_workers, rx_workers) = channel(1);
    let (tx_headers, mut rx_headers) = channel(1);
    Proposer::spawn(
        name,
        committee.clone(),
        SignatureService::new(secret),
        32,
        60_000,
        2,
        rx_parents,
        rx_workers,
        tx_headers,
    );

    let at = |author, safety_round, round| {
        Arc::new(Certificate {
            header: Header {
                author,
                safety_round,
                round,
                ..Header::default()
            },
            ..Certificate::default()
        })
    };
    let newer = at(leader, 2, 1);
    let certificates = committee
        .authorities
        .keys()
        .map(|author| {
            if *author == leader {
                Arc::clone(&newer)
            } else {
                at(*author, 1, 1)
            }
        })
        .collect();
    tx_parents
        .send(Arc::new(ParentUpdate {
            certificates,
            safety_round: 2,
            proposal_round: 1,
            own_recovery: vec![],
        }))
        .unwrap();
    tx_workers.send((Digest([3; 32]), 0)).await.unwrap();
    let header = tokio::time::timeout(Duration::from_secs(2), rx_headers.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(header.height(), (2, 1));
    assert!(header.parents.contains(&newer.digest()));
}

#[tokio::test]
async fn first_and_fast_proposals_include_own_recovery_parents() {
    let committee = committee();
    let (name, secret) = keys().pop().unwrap();
    let (tx_parents, rx_parents) = watch::channel(Arc::new(ParentUpdate::genesis(&committee)));
    let (tx_workers, rx_workers) = channel(1);
    let (tx_headers, mut rx_headers) = channel(1);
    Proposer::spawn(
        name,
        committee.clone(),
        SignatureService::new(secret),
        32,
        60_000,
        2,
        rx_parents,
        rx_workers,
        tx_headers,
    );

    let at = |author, safety_round, round| {
        let header = Header {
            author,
            safety_round,
            round,
            ..Header::default()
        };
        Arc::new(Certificate {
            header: Header {
                id: header.digest(),
                ..header
            },
            ..Certificate::default()
        })
    };
    let old = at(name, 1, 2);
    for (proposal_round, parent_round) in [(1, 2), (2, 3)] {
        let certificates = committee
            .authorities
            .keys()
            .map(|author| at(*author, parent_round, 1))
            .collect();
        tx_parents
            .send(Arc::new(ParentUpdate {
                certificates,
                safety_round: 3,
                proposal_round,
                        own_recovery: vec![Arc::clone(&old)],
            }))
            .unwrap();
        tx_workers
            .send((Digest([proposal_round as u8; 32]), 0))
            .await
            .unwrap();
        let header = tokio::time::timeout(Duration::from_secs(2), rx_headers.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(header.height(), (3, proposal_round));
        assert!(header.parents.contains(&old.digest()));
    }
}

#[tokio::test]
async fn propose_empty() {
    let (name, secret) = keys().pop().unwrap();
    let signature_service = SignatureService::new(secret);

    let (_tx_parents, rx_parents) = watch::channel(Arc::new(ParentUpdate::genesis(&committee())));
    let (_tx_our_digests, rx_our_digests) = channel(1);
    let (tx_headers, mut rx_headers) = channel(1);

    // Spawn the proposer.
    Proposer::spawn(
        name,
        committee(),
        signature_service,
        /* header_size */ 1_000,
        /* max_header_delay */ 20,
        /* proposal_threshold */ 2,
        /* rx_core */ rx_parents,
        /* rx_workers */ rx_our_digests,
        /* tx_core */ tx_headers,
    );

    // Ensure the proposer makes a correct empty header.
    let header = rx_headers.recv().await.unwrap();
    assert_eq!(header.round, 1);
    assert!(header.payload.is_empty());
    assert!(header.verify(&committee()).is_ok());
}

#[tokio::test]
async fn fast_proposal_waits_for_nonempty_payload_threshold() {
    let committee = committee();
    let (name, secret) = keys().pop().unwrap();
    let (tx_parents, rx_parents) = watch::channel(Arc::new(ParentUpdate::genesis(&committee)));
    let (tx_workers, rx_workers) = channel(4);
    let (tx_headers, mut rx_headers) = channel(4);
    Proposer::spawn(
        name,
        committee.clone(),
        SignatureService::new(secret),
        64,
        10,
        2,
        rx_parents,
        rx_workers,
        tx_headers,
    );

    let first = tokio::time::timeout(Duration::from_secs(1), rx_headers.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.height(), (1, 1));

    let certificates: Vec<_> = committee
        .authorities
        .keys()
        .map(|author| {
            Arc::new(Certificate {
                header: Header {
                    author: *author,
                    round: 1,
                    safety_round: 1,
                    ..Header::default()
                },
                ..Certificate::default()
            })
        })
        .collect();
    tx_parents
        .send(Arc::new(ParentUpdate {
            certificates,
            safety_round: 1,
            proposal_round: 2,
            own_recovery: vec![],
        }))
        .unwrap();

    assert!(
        tokio::time::timeout(Duration::from_millis(50), rx_headers.recv())
            .await
            .is_err()
    );

    let digest = Digest([1; 32]);
    tx_workers.send((digest.clone(), 0)).await.unwrap();
    tx_workers.send((digest.clone(), 0)).await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(50), rx_headers.recv())
            .await
            .is_err()
    );

    let other_digest = Digest([2; 32]);
    tx_workers.send((other_digest.clone(), 0)).await.unwrap();
    let second = tokio::time::timeout(Duration::from_secs(1), rx_headers.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second.height(), (1, 2));
    assert_eq!(second.payload.len(), 2);
    assert_eq!(second.payload.get(&digest), Some(&0));
    assert_eq!(second.payload.get(&other_digest), Some(&0));
}

#[tokio::test]
async fn propose_payload() {
    let (name, secret) = keys().pop().unwrap();
    let signature_service = SignatureService::new(secret);

    let (_tx_parents, rx_parents) = watch::channel(Arc::new(ParentUpdate::genesis(&committee())));
    let (tx_our_digests, rx_our_digests) = channel(1);
    let (tx_headers, mut rx_headers) = channel(1);

    // Spawn the proposer.
    Proposer::spawn(
        name,
        committee(),
        signature_service,
        /* header_size */ 32,
        /* max_header_delay */ 1_000_000, // Ensure it is not triggered.
        /* proposal_threshold */ 2,
        /* rx_core */ rx_parents,
        /* rx_workers */ rx_our_digests,
        /* tx_core */ tx_headers,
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
