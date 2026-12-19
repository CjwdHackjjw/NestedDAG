// Copyright(C) Facebook, Inc. and its affiliates.
use super::*;
use crate::common::{
    certificate, committee, committee_with_base_port, header, headers, keys, listener, votes,
};
use std::fs;
use tokio::sync::mpsc::channel;

fn parent_channel() -> (
    watch::Sender<Arc<ParentUpdate>>,
    watch::Receiver<Arc<ParentUpdate>>,
) {
    watch::channel(Arc::new(ParentUpdate::genesis(&committee())))
}

fn test_core(path: &str, tx_consensus: Sender<ConsensusMessage>) -> Core {
    let committee = committee();
    let (name, secret) = keys().pop().unwrap();
    let store = Store::new(path).unwrap();
    let synchronizer = Synchronizer::new(
        name,
        &committee,
        store.clone(),
        channel(10).0,
        channel(10).0,
    );
    Core {
        name,
        committee,
        store,
        synchronizer,
        signature_service: SignatureService::new(secret),
        consensus_round: Arc::new(AtomicU64::new(0)),
        gc_depth: 50,
        proposal_threshold: 2,
        recovery_window: 2,
        rx_primaries: channel(1).1,
        rx_header_waiter: channel(1).1,
        rx_certificate_waiter: channel(1).1,
        rx_proposer: channel(1).1,
        tx_consensus,
        tx_proposer: parent_channel().0,
        gc_round: 0,
        last_voted: HashMap::new(),
        processing: HashMap::new(),
        pending_proposals: HashMap::new(),
        first_layer_leaders: HashMap::new(),
        own_recovery: HashMap::new(),
        highest_certificates: HashMap::new(),
        proposal_round: 1,
        safety_round: 1,
        pending_consensus: HashMap::new(),
        consensus_ready: HashMap::new(),
        network: ReliableSender::new(),
        cancel_handlers: HashMap::new(),
        mode: Mode::PartialSync,
        timeout_delay: 5000,
        proposal_timeout_delay: 5000,
        header_supports: HashMap::new(),
        header_quorums: HashSet::new(),
        timer_round: None,
        timed_out_round: None,
        leader_timer: Box::pin(sleep(Duration::from_secs(60))),
        proposal_timer: Box::pin(sleep(Duration::from_secs(5))),
        proposal_timed_out: false,
    }
}

#[tokio::test(start_paused = true)]
async fn proposal_round_requires_timeout_and_certificates() {
    let mut core = test_core(".db_test_proposal_round_timeout", channel(1).0);
    core.reset_safety_round_timers();
    let deadline = core.proposal_timer.deadline();
    assert_eq!(deadline, core.leader_timer.deadline());
    tokio::time::advance(Duration::from_secs(5)).await;
    let mut certificates = headers().into_iter().map(|header| Arc::new(certificate(&header)));
    let first = certificates.find(|certificate| certificate.origin() != core.name).unwrap();
    let own = Arc::new(certificate(&header()));
    assert_eq!(own.origin(), core.name);
    core.proposal_timed_out = true;
    core.highest_certificates.insert(first.origin(), first);
    core.advance_rounds();
    assert_eq!((core.safety_round, core.proposal_round), (1, 1));

    core.highest_certificates.insert(own.origin(), own);
    core.proposal_timed_out = false;
    core.advance_rounds();
    assert_eq!((core.safety_round, core.proposal_round), (1, 1));

    core.proposal_timed_out = true;
    core.proposal_threshold = core.committee.proposal_threshold(false);
    assert_eq!(core.proposal_threshold as usize, core.committee.size());
    core.advance_rounds();
    assert_eq!((core.safety_round, core.proposal_round), (1, 1));

    let name = core.name;
    core.highest_certificates.retain(|author, _| *author == name);
    core.proposal_threshold = core.committee.proposal_threshold(true);
    core.advance_rounds();
    assert_eq!((core.safety_round, core.proposal_round), (1, 2));
    assert!(core.proposal_timed_out);
    assert_eq!(core.proposal_timer.deadline(), deadline);
    assert_eq!(core.leader_timer.deadline(), deadline);

    for header in headers() {
        core.highest_certificates
            .insert(header.author, Arc::new(certificate(&header)));
    }
    core.timed_out_round = Some(1);
    core.advance_rounds();
    assert_eq!((core.safety_round, core.proposal_round), (2, 1));
    assert!(!core.proposal_timed_out);
    assert_eq!(core.timer_round, Some(2));
    assert_eq!(core.proposal_timer.deadline(), deadline + Duration::from_secs(5));
    assert_eq!(core.leader_timer.deadline(), core.proposal_timer.deadline());
}

#[tokio::test(start_paused = true)]
async fn proposal_timer_publishes_next_round_without_another_certificate() {
    assert_proposal_timer_publishes_next_round(Mode::PartialSync, ".db_test_proposal_timer_update")
        .await;
    assert_proposal_timer_publishes_next_round(Mode::Async, ".db_test_async_proposal_timer_update")
        .await;
}

async fn assert_proposal_timer_publishes_next_round(mode: Mode, path: &str) {
    let mut core = test_core(path, channel(1).0);
    core.mode = mode;
    let (tx_parents, mut rx_parents) = parent_channel();
    core.tx_proposer = tx_parents;
    let other = headers()
        .into_iter()
        .find(|header| header.author != core.name)
        .unwrap();
    for header in [header(), other] {
        core.highest_certificates
            .insert(header.author, Arc::new(certificate(&header)));
    }
    core.proposal_timeout_delay = 6_500;
    let deadline = Instant::now() + Duration::from_millis(6_500);
    let task = tokio::spawn(async move { core.run().await });

    assert!(tokio::time::timeout(Duration::from_secs(6), rx_parents.changed())
        .await
        .is_err());
    assert!(Instant::now() < deadline);
    assert_eq!(rx_parents.borrow_and_update().proposal_round, 1);

    let update = tokio::time::timeout(
        Duration::from_secs(6),
        rx_parents.wait_for(|update| update.proposal_round == 2),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(update.safety_round, 1);
    assert!(Instant::now() >= deadline);
    task.abort();
}

#[tokio::test]
async fn header_quorum_counts_distinct_first_layer_authors() {
    let committee = committee();
    let (name, secret) = keys().pop().unwrap();
    let store = Store::new(".db_test_header_quorum").unwrap();
    let (tx_consensus, mut rx_consensus) = channel(10);
    let synchronizer = Synchronizer::new(
        name,
        &committee,
        store.clone(),
        channel(10).0,
        channel(10).0,
    );
    let mut core = Core {
        name,
        committee: committee.clone(),
        store,
        synchronizer,
        signature_service: SignatureService::new(secret),
        consensus_round: Arc::new(AtomicU64::new(0)),
        gc_depth: 50,
        proposal_threshold: 2,
        recovery_window: 2,
        rx_primaries: channel(1).1,
        rx_header_waiter: channel(1).1,
        rx_certificate_waiter: channel(1).1,
        rx_proposer: channel(1).1,
        tx_consensus,
        tx_proposer: parent_channel().0,
        gc_round: 0,
        last_voted: HashMap::new(),
        processing: HashMap::new(),
        pending_proposals: HashMap::new(),
        first_layer_leaders: HashMap::new(),
        own_recovery: HashMap::new(),
        highest_certificates: HashMap::new(),
        proposal_round: 1,
        safety_round: 1,
        pending_consensus: HashMap::new(),
        consensus_ready: HashMap::new(),
        network: ReliableSender::new(),
        cancel_handlers: HashMap::new(),
        mode: Mode::PartialSync,
        timeout_delay: 5000,
        proposal_timeout_delay: 5000,
        header_supports: HashMap::new(),
        header_quorums: HashSet::new(),
        timer_round: None,
        timed_out_round: None,
        leader_timer: Box::pin(sleep(Duration::from_secs(60))),
        proposal_timer: Box::pin(sleep(Duration::from_secs(5))),
        proposal_timed_out: false,
    };
    let parents: Vec<_> = headers().iter().map(certificate).collect();
    let mut header = Header {
        author: name,
        round: 1,
        safety_round: 2,
        parents: parents.iter().map(|parent| parent.digest()).collect(),
        ..Header::default()
    };
    core.mode = Mode::Async;
    core.observe_header_support(&header, &parents).await;
    assert!(core.header_supports.is_empty());
    core.mode = Mode::PartialSync;
    header.round = 2;
    core.observe_header_support(&header, &parents).await;
    assert!(core.header_supports.is_empty());
    header.round = 1;
    for _ in 0..4 {
        core.observe_header_support(&header, &parents).await;
    }
    assert!(rx_consensus.try_recv().is_err());
    for author in committee
        .authorities
        .keys()
        .filter(|author| **author != name)
        .take(2)
    {
        header.author = *author;
        core.observe_header_support(&header, &parents).await;
    }
    match rx_consensus.try_recv().unwrap() {
        ConsensusMessage::HeaderQuorum { safety_round } => assert_eq!(safety_round, 1),
        other => panic!("Unexpected message: {:?}", other),
    }
    core.observe_header_support(&header, &parents).await;
    assert!(rx_consensus.try_recv().is_err());
}

#[tokio::test]
async fn header_position_must_strictly_increase() {
    let committee = committee();
    let (name, secret) = keys().pop().unwrap();
    let store = Store::new(".db_test_header_position").unwrap();
    let synchronizer = Synchronizer::new(
        name,
        &committee,
        store.clone(),
        channel(10).0,
        channel(10).0,
    );
    let mut core = Core {
        name,
        committee: committee.clone(),
        store,
        synchronizer,
        signature_service: SignatureService::new(secret),
        consensus_round: Arc::new(AtomicU64::new(0)),
        gc_depth: 50,
        proposal_threshold: 2,
        recovery_window: 2,
        rx_primaries: channel(1).1,
        rx_header_waiter: channel(1).1,
        rx_certificate_waiter: channel(1).1,
        rx_proposer: channel(1).1,
        tx_consensus: channel(1).0,
        tx_proposer: parent_channel().0,
        gc_round: 0,
        last_voted: HashMap::new(),
        processing: HashMap::new(),
        pending_proposals: HashMap::new(),
        first_layer_leaders: HashMap::new(),
        own_recovery: HashMap::new(),
        highest_certificates: HashMap::new(),
        proposal_round: 1,
        safety_round: 1,
        pending_consensus: HashMap::new(),
        consensus_ready: HashMap::new(),
        network: ReliableSender::new(),
        cancel_handlers: HashMap::new(),
        mode: Mode::Async,
        timeout_delay: 5000,
        proposal_timeout_delay: 5000,
        header_supports: HashMap::new(),
        header_quorums: HashSet::new(),
        timer_round: None,
        timed_out_round: None,
        leader_timer: Box::pin(sleep(Duration::from_secs(60))),
        proposal_timer: Box::pin(sleep(Duration::from_secs(5))),
        proposal_timed_out: false,
    };

    let author = committee
        .authorities
        .keys()
        .cloned()
        .find(|key| *key != name)
        .unwrap();
    let at = |safety_round, round, payload: u8| {
        let header = Header {
            author,
            round,
            safety_round,
            payload: [(Digest([payload; 32]), 0)].iter().cloned().collect(),
            ..Header::default()
        };
        Header {
            id: header.digest(),
            ..header
        }
    };
    let seen = |core: &Core, header: &Header| {
        core.highest_certificates
            .get(&header.author)
            .map_or(true, |certificate| header.height() > certificate.height())
    };

    // 首次出现：无已知最高提案，允许投票。
    let first = at(3, 2, 1);
    assert!(seen(&core, &first));
    core.highest_certificates
        .insert(author, Arc::new(certificate(&first)));
    // 同一位置再次提案（内容不同）：高度严格更大才允许。
    let equivocation = at(3, 2, 2);
    assert!(!seen(&core, &equivocation));
    // 更低高度：拒绝。
    assert!(!seen(&core, &at(3, 1, 3)));
    assert!(!seen(&core, &at(2, 5, 3)));
    // 更高安全轮：允许。
    assert!(seen(&core, &at(4, 1, 4)));
    // 同安全轮更高提案轮：允许。
    assert!(seen(&core, &at(3, 3, 5)));
}

#[tokio::test]
async fn recovery_parents_use_the_same_author_and_do_not_count_toward_quorum() {
    let committee = committee();
    let (name, secret) = keys().pop().unwrap();
    let path = ".db_test_recovery_parents";
    let _ = fs::remove_dir_all(path);
    let mut store = Store::new(path).unwrap();
    let (_tx_messages, rx_messages) = channel(1);
    let (_tx_headers, rx_headers) = channel(4);
    let (tx_consensus, _rx_consensus) = channel(4);
    let (tx_parents, _rx_parents) = parent_channel();
    let (tx_sync, _rx_sync) = channel(4);
    let synchronizer = Synchronizer::new(name, &committee, store.clone(), tx_sync, channel(4).0);
    Core::spawn(
        name,
        committee.clone(),
        store.clone(),
        synchronizer,
        SignatureService::new(secret),
        Arc::new(AtomicU64::new(0)),
        50,
        2,
        2,
        5000,
        5000,
        "async".to_string(),
        rx_messages,
        channel(1).1,
        channel(1).1,
        rx_headers,
        tx_consensus,
        tx_parents,
    );

    let mut signers: Vec<_> = keys()
        .into_iter()
        .map(|(author, secret)| (author, SignatureService::new(secret)))
        .collect();
    let genesis = Certificate::genesis(&committee);
    let genesis_parents: std::collections::BTreeSet<_> =
        genesis.iter().map(|c| c.digest()).collect();
    let mut parents = Vec::new();
    for (author, signer) in &mut signers {
        for round in 1..=3 {
            let parent = certificate(
                &Header::new(
                    *author,
                    1,
                    round,
                    Default::default(),
                    genesis_parents.clone(),
                    signer,
                )
                .await,
            );
            store
                .write(
                    parent.digest().to_vec(),
                    bincode::serialize(&parent).unwrap(),
                )
                .await;
            parents.push(parent);
        }
    }
    let boundary = |author, round| {
        parents
            .iter()
            .find(|c| c.origin() == author && c.safety_round() == round)
            .unwrap()
            .digest()
    };
    let other = signers
        .iter()
        .find(|(author, _)| *author != name)
        .unwrap()
        .0;
    let signer = &mut signers
        .iter_mut()
        .find(|(author, _)| *author == name)
        .unwrap()
        .1;
    let recent: Vec<_> = parents
        .iter()
        .filter(|c| c.safety_round() == 3 && c.origin() != name)
        .map(|c| c.digest())
        .collect();
    for (old, recent_count, accepted) in [
        (boundary(name, 2), 3, true),
        (boundary(name, 2), 2, false),
        (boundary(other, 2), 3, false),
        (boundary(name, 1), 3, false),
    ] {
        let parent_digests = recent
            .iter()
            .take(recent_count)
            .cloned()
            .chain([old])
            .collect();
        let header = Header::new(name, 1, 4, Default::default(), parent_digests, signer).await;
        let id = header.id.clone();
        _tx_headers.send(header).await.unwrap();
        if accepted {
            tokio::time::timeout(Duration::from_secs(2), store.notify_read(id.to_vec()))
                .await
                .unwrap()
                .unwrap();
        } else {
            assert!(tokio::time::timeout(
                Duration::from_millis(100),
                store.notify_read(id.to_vec())
            )
            .await
            .is_err());
        }
    }
}

#[tokio::test]
async fn certificate_updates_proposer_before_history_but_delivers_parents_first() {
    let path = ".db_test_certificate_history";
    let _ = fs::remove_dir_all(path);
    let (tx_consensus, mut rx_consensus) = channel(20);
    let mut core = test_core(path, tx_consensus);
    core.mode = Mode::Async;
    let mut store = core.store.clone();
    let (tx_proposer, mut rx_proposer) = parent_channel();
    core.tx_proposer = tx_proposer;
    let (tx_sync_headers, _rx_sync_headers) = channel(20);
    let (tx_sync_certificates, mut rx_sync_certificates) = channel(20);
    core.synchronizer = Synchronizer::new(
        core.name,
        &core.committee,
        store.clone(),
        tx_sync_headers,
        tx_sync_certificates,
    );
    for c in Certificate::genesis(&core.committee) {
        core.consensus_ready.insert(c.digest(), 0);
        core.highest_certificates.insert(c.origin(), Arc::new(c));
    }
    let parent = certificate(&headers()[0]);
    let child = Certificate {
        header: Header {
            round: 1,
            safety_round: 2,
            parents: [parent.digest()].iter().cloned().collect(),
            ..parent.header.clone()
        },
        ..parent.clone()
    };
    // 隔离证书交付阶段：header 验证及网络投票由已有测试覆盖。
    for c in [&parent, &child] {
        core.processing
            .entry(c.height())
            .or_default()
            .insert(c.header.id.clone());
    }
    core.process_certificate(child.clone()).await.unwrap();
    assert_eq!(rx_sync_certificates.try_recv().unwrap(), child);
    assert!(store.read(child.digest().to_vec()).await.unwrap().is_some());
    assert!(rx_proposer.has_changed().unwrap());
    rx_proposer.borrow_and_update();
    assert!(rx_consensus.try_recv().is_err());

    // 提前入库模式仍需等待父证书先交付共识。
    store
        .write(
            parent.digest().to_vec(),
            bincode::serialize(&parent).unwrap(),
        )
        .await;
    core.process_certificate(child.clone()).await.unwrap();
    assert!(!rx_proposer.has_changed().unwrap());
    assert!(rx_consensus.try_recv().is_err());
    assert!(core.pending_consensus.contains_key(&child.digest()));
    core.process_certificate(parent.clone()).await.unwrap();
    assert!(core.pending_consensus.is_empty());
    for expected in [&parent, &child] {
        match rx_consensus.try_recv().unwrap() {
            ConsensusMessage::Certificate(actual) => assert_eq!(&actual, expected),
            other => panic!("Unexpected message: {:?}", other),
        }
    }
    assert!(store.read(child.digest().to_vec()).await.unwrap().is_some());
    assert_eq!(
        core.highest_certificates
            .get(&child.origin())
            .unwrap()
            .as_ref(),
        &child
    );
    {
        let snapshot = rx_proposer.borrow_and_update();
        let shared = snapshot
            .certificates
            .iter()
            .find(|c| c.origin() == child.origin())
            .unwrap();
        assert!(Arc::ptr_eq(
            shared,
            core.highest_certificates.get(&child.origin()).unwrap()
        ));
    }
    core.process_certificate(child).await.unwrap();
    assert!(rx_consensus.try_recv().is_err());
    assert!(!rx_proposer.has_changed().unwrap());

    core.gc_round = parent.safety_round() + 1;
    core.processing.clear();
    core.consensus_ready.clear();
    assert!(matches!(
        core.process_header(&parent.header).await,
        Err(DagError::TooOld(..))
    ));
    assert!(matches!(
        core.process_certificate(parent).await,
        Err(DagError::TooOld(..))
    ));
    assert!(core.processing.is_empty());
    assert!(core.consensus_ready.is_empty());
    assert!(rx_consensus.try_recv().is_err());
    assert!(!rx_proposer.has_changed().unwrap());
}

#[tokio::test]
async fn process_header() {
    let mut keys = keys();
    let _ = keys.pop().unwrap(); // Skip the header' author.
    let (name, secret) = keys.pop().unwrap();
    let mut signature_service = SignatureService::new(secret);

    let committee = committee_with_base_port(13_000);

    let (tx_sync_headers, _rx_sync_headers) = channel(1);
    let (tx_sync_certificates, _rx_sync_certificates) = channel(1);
    let (tx_primary_messages, rx_primary_messages) = channel(1);
    let (_tx_headers_loopback, rx_headers_loopback) = channel(1);
    let (_tx_certificates_loopback, rx_certificates_loopback) = channel(1);
    let (_tx_headers, rx_headers) = channel(1);
    let (tx_consensus, _rx_consensus) = channel(1);
    let (tx_parents, _rx_parents) = parent_channel();

    // Create a new test store.
    let path = ".db_test_process_header";
    let _ = fs::remove_dir_all(path);
    let mut store = Store::new(path).unwrap();

    // Make the vote we expect to receive.
    let expected = Vote::new(&header(), &name, &mut signature_service).await;

    // Spawn a listener to receive the vote.
    let address = committee
        .primary(&header().author)
        .unwrap()
        .primary_to_primary;
    let handle = listener(address);

    // Make a synchronizer for the core.
    let synchronizer = Synchronizer::new(
        name,
        &committee,
        store.clone(),
        /* tx_header_waiter */ tx_sync_headers,
        /* tx_certificate_waiter */ tx_sync_certificates,
    );

    // Spawn the core.
    Core::spawn(
        name,
        committee,
        store.clone(),
        synchronizer,
        signature_service,
        /* consensus_round */ Arc::new(AtomicU64::new(0)),
        /* gc_depth */ 50,
        /* proposal_threshold */ 2,
        /* recovery_window */ 2,
        /* timeout_delay */ 5000,
        /* proposal_timeout_delay */ 5000,
        /* consensus_mode */ "async".to_string(),
        /* rx_primaries */ rx_primary_messages,
        /* rx_header_waiter */ rx_headers_loopback,
        /* rx_certificate_waiter */ rx_certificates_loopback,
        /* rx_proposer */ rx_headers,
        tx_consensus,
        /* tx_proposer */ tx_parents,
    );

    // Send a header to the core.
    tx_primary_messages
        .send(PrimaryMessage::Header(header()))
        .await
        .unwrap();

    // Ensure the listener correctly received the vote.
    let received = handle.await.unwrap();
    match bincode::deserialize(&received).unwrap() {
        PrimaryMessage::Vote(x) => assert_eq!(x, expected),
        x => panic!("Unexpected message: {:?}", x),
    }

    // Ensure the header is correctly stored.
    let stored = store
        .read(header().id.to_vec())
        .await
        .unwrap()
        .map(|x| bincode::deserialize(&x).unwrap());
    assert_eq!(stored, Some(header()));
}

#[tokio::test]
async fn process_header_missing_parent() {
    let (name, secret) = keys().pop().unwrap();
    let signature_service = SignatureService::new(secret);

    let (tx_sync_headers, _rx_sync_headers) = channel(1);
    let (tx_sync_certificates, _rx_sync_certificates) = channel(1);
    let (tx_primary_messages, rx_primary_messages) = channel(1);
    let (_tx_headers_loopback, rx_headers_loopback) = channel(1);
    let (_tx_certificates_loopback, rx_certificates_loopback) = channel(1);
    let (_tx_headers, rx_headers) = channel(1);
    let (tx_consensus, _rx_consensus) = channel(1);
    let (tx_parents, _rx_parents) = parent_channel();

    // Create a new test store.
    let path = ".db_test_process_header_missing_parent";
    let _ = fs::remove_dir_all(path);
    let mut store = Store::new(path).unwrap();

    // Make a synchronizer for the core.
    let synchronizer = Synchronizer::new(
        name,
        &committee(),
        store.clone(),
        /* tx_header_waiter */ tx_sync_headers,
        /* tx_certificate_waiter */ tx_sync_certificates,
    );

    // Spawn the core.
    Core::spawn(
        name,
        committee(),
        store.clone(),
        synchronizer,
        signature_service,
        /* consensus_round */ Arc::new(AtomicU64::new(0)),
        /* gc_depth */ 50,
        /* proposal_threshold */ 2,
        /* recovery_window */ 2,
        /* timeout_delay */ 5000,
        /* proposal_timeout_delay */ 5000,
        /* consensus_mode */ "async".to_string(),
        /* rx_primaries */ rx_primary_messages,
        /* rx_header_waiter */ rx_headers_loopback,
        /* rx_certificate_waiter */ rx_certificates_loopback,
        /* rx_proposer */ rx_headers,
        tx_consensus,
        /* tx_proposer */ tx_parents,
    );

    // Send a header to the core.
    let header = Header {
        parents: [Digest::default()].iter().cloned().collect(),
        ..header()
    };
    let id = header.id.clone();
    tx_primary_messages
        .send(PrimaryMessage::Header(header))
        .await
        .unwrap();

    // Ensure the header is not stored.
    assert!(store.read(id.to_vec()).await.unwrap().is_none());
}

#[tokio::test]
async fn process_header_missing_payload() {
    let (name, secret) = keys().pop().unwrap();
    let signature_service = SignatureService::new(secret);

    let (tx_sync_headers, _rx_sync_headers) = channel(1);
    let (tx_sync_certificates, _rx_sync_certificates) = channel(1);
    let (tx_primary_messages, rx_primary_messages) = channel(1);
    let (_tx_headers_loopback, rx_headers_loopback) = channel(1);
    let (_tx_certificates_loopback, rx_certificates_loopback) = channel(1);
    let (_tx_headers, rx_headers) = channel(1);
    let (tx_consensus, _rx_consensus) = channel(1);
    let (tx_parents, _rx_parents) = parent_channel();

    // Create a new test store.
    let path = ".db_test_process_header_missing_payload";
    let _ = fs::remove_dir_all(path);
    let mut store = Store::new(path).unwrap();

    // Make a synchronizer for the core.
    let synchronizer = Synchronizer::new(
        name,
        &committee(),
        store.clone(),
        /* tx_header_waiter */ tx_sync_headers,
        /* tx_certificate_waiter */ tx_sync_certificates,
    );

    // Spawn the core.
    Core::spawn(
        name,
        committee(),
        store.clone(),
        synchronizer,
        signature_service,
        /* consensus_round */ Arc::new(AtomicU64::new(0)),
        /* gc_depth */ 50,
        /* proposal_threshold */ 2,
        /* recovery_window */ 2,
        /* timeout_delay */ 5000,
        /* proposal_timeout_delay */ 5000,
        /* consensus_mode */ "async".to_string(),
        /* rx_primaries */ rx_primary_messages,
        /* rx_header_waiter */ rx_headers_loopback,
        /* rx_certificate_waiter */ rx_certificates_loopback,
        /* rx_proposer */ rx_headers,
        tx_consensus,
        /* tx_proposer */ tx_parents,
    );

    // Send a header to the core.
    let header = Header {
        payload: [(Digest::default(), 0)].iter().cloned().collect(),
        ..header()
    };
    let id = header.id.clone();
    tx_primary_messages
        .send(PrimaryMessage::Header(header))
        .await
        .unwrap();

    // Ensure the header is not stored.
    assert!(store.read(id.to_vec()).await.unwrap().is_none());
}

#[tokio::test]
async fn collects_votes_for_fast_and_first_layer_proposals_independently() {
    let (name, secret) = keys().pop().unwrap();
    let signature_service = SignatureService::new(secret);

    let committee = committee_with_base_port(13_100);

    let (tx_sync_headers, _rx_sync_headers) = channel(1);
    let (tx_sync_certificates, _rx_sync_certificates) = channel(1);
    let (tx_primary_messages, rx_primary_messages) = channel(1);
    let (_tx_headers_loopback, rx_headers_loopback) = channel(1);
    let (_tx_certificates_loopback, rx_certificates_loopback) = channel(1);
    let (tx_headers, rx_headers) = channel(1);
    let (tx_consensus, mut rx_consensus) = channel(4);
    let (tx_parents, mut rx_parents) = parent_channel();

    let path = ".db_test_process_vote";
    let _ = fs::remove_dir_all(path);
    let store = Store::new(path).unwrap();

    // Make a synchronizer for the core.
    let synchronizer = Synchronizer::new(
        name,
        &committee,
        store.clone(),
        /* tx_header_waiter */ tx_sync_headers,
        /* tx_certificate_waiter */ tx_sync_certificates,
    );

    // Spawn the core.
    Core::spawn(
        name,
        committee.clone(),
        store.clone(),
        synchronizer,
        signature_service,
        /* consensus_round */ Arc::new(AtomicU64::new(0)),
        /* gc_depth */ 50,
        /* proposal_threshold */ 2,
        /* recovery_window */ 2,
        /* timeout_delay */ 5000,
        /* proposal_timeout_delay */ 5000,
        /* consensus_mode */ "async".to_string(),
        /* rx_primaries */ rx_primary_messages,
        /* rx_header_waiter */ rx_headers_loopback,
        /* rx_certificate_waiter */ rx_certificates_loopback,
        /* rx_proposer */ rx_headers,
        tx_consensus,
        /* tx_proposer */ tx_parents,
    );

    let parents: Vec<_> = headers().iter().map(certificate).collect();
    for parent in &parents {
        tx_primary_messages
            .send(PrimaryMessage::Certificate(parent.clone()))
            .await
            .unwrap();
        let message = tokio::time::timeout(Duration::from_secs(2), rx_consensus.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(message, ConsensusMessage::Certificate(c) if c == *parent));
    }

    let (_, secret) = keys().pop().unwrap();
    let mut signer = SignatureService::new(secret);
    let references: std::collections::BTreeSet<_> = parents.iter().map(|c| c.digest()).collect();
    let fast = Header::new(
        name,
        2,
        1,
        Default::default(),
        references.clone(),
        &mut signer,
    )
    .await;
    let first = Header::new(name, 1, 2, Default::default(), references, &mut signer).await;
    let mut store = store;
    for proposal in [&fast, &first] {
        tx_headers.send(proposal.clone()).await.unwrap();
        tokio::time::timeout(
            Duration::from_secs(2),
            store.notify_read(proposal.id.to_vec()),
        )
        .await
        .unwrap()
        .unwrap();
    }

    for proposal in [&first, &fast] {
        for vote in votes(proposal)
            .into_iter()
            .filter(|vote| vote.author != name)
            .take((committee.certificate_threshold(proposal.round) - 1) as usize)
        {
            tx_primary_messages
                .send(PrimaryMessage::Vote(vote))
                .await
                .unwrap();
        }
        let message = tokio::time::timeout(Duration::from_secs(2), rx_consensus.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(message, ConsensusMessage::Certificate(c) if c.header.id == proposal.id && c.verify(&committee).is_ok())
        );
    }
    let snapshot = rx_parents.borrow_and_update();
    assert!(snapshot
        .certificates
        .iter()
        .any(|c| c.header.id == first.id));
    assert!(snapshot.own_recovery.iter().any(|c| c.header.id == fast.id));
}

#[tokio::test]
async fn process_certificates() {
    let (name, secret) = keys().pop().unwrap();
    let signature_service = SignatureService::new(secret);

    let (tx_sync_headers, _rx_sync_headers) = channel(1);
    let (tx_sync_certificates, _rx_sync_certificates) = channel(1);
    let (tx_primary_messages, rx_primary_messages) = channel(3);
    let (_tx_headers_loopback, rx_headers_loopback) = channel(1);
    let (_tx_certificates_loopback, rx_certificates_loopback) = channel(1);
    let (_tx_headers, rx_headers) = channel(1);
    let (tx_consensus, mut rx_consensus) = channel(3);
    let (tx_parents, mut rx_parents) = parent_channel();

    // Create a new test store.
    let path = ".db_test_process_certificates";
    let _ = fs::remove_dir_all(path);
    let mut store = Store::new(path).unwrap();

    // Make a synchronizer for the core.
    let synchronizer = Synchronizer::new(
        name,
        &committee(),
        store.clone(),
        /* tx_header_waiter */ tx_sync_headers,
        /* tx_certificate_waiter */ tx_sync_certificates,
    );

    // Spawn the core.
    Core::spawn(
        name,
        committee(),
        store.clone(),
        synchronizer,
        signature_service,
        /* consensus_round */ Arc::new(AtomicU64::new(0)),
        /* gc_depth */ 50,
        /* proposal_threshold */ 2,
        /* recovery_window */ 2,
        /* timeout_delay */ 5000,
        /* proposal_timeout_delay */ 5000,
        /* consensus_mode */ "async".to_string(),
        /* rx_primaries */ rx_primary_messages,
        /* rx_header_waiter */ rx_headers_loopback,
        /* rx_certificate_waiter */ rx_certificates_loopback,
        /* rx_proposer */ rx_headers,
        tx_consensus,
        /* tx_proposer */ tx_parents,
    );

    // Send enough certificates to the core.
    let certificates: Vec<_> = headers()
        .iter()
        .take(3)
        .map(|header| certificate(header))
        .collect();

    for x in certificates.clone() {
        tx_primary_messages
            .send(PrimaryMessage::Certificate(x))
            .await
            .unwrap();
    }

    // Ensure the core sends the certificates to the consensus.
    for x in certificates.clone() {
        let received = rx_consensus.recv().await.unwrap();
        match received {
            ConsensusMessage::Certificate(received) => assert_eq!(received, x),
            other => panic!("Unexpected consensus message: {:?}", other),
        }
    }

    // 不消费中间快照也不阻塞 Core；最后的快照保留所有作者的最高证书。
    let received = Arc::clone(&rx_parents.borrow_and_update());
    for certificate in &certificates {
        assert!(received
            .certificates
            .iter()
            .any(|c| c.as_ref() == certificate));
    }
    assert_eq!(received.safety_round, 2);
    assert_eq!(received.proposal_round, 1);

    // Ensure the certificates are stored.
    for x in &certificates {
        let stored = store.read(x.digest().to_vec()).await.unwrap();
        let serialized = bincode::serialize(x).unwrap();
        assert_eq!(stored, Some(serialized));
    }
}
