// Copyright(C) Facebook, Inc. and its affiliates.
use super::*;
use config::{Authority, PrimaryAddresses};
use crypto::{generate_keypair, SecretKey};
use primary::{Certificate, Header};
use rand::rngs::StdRng;
use rand::SeedableRng as _;
use std::collections::{BTreeSet, VecDeque};
use tokio::sync::mpsc::channel;
use tokio::time::Duration;

// Fixture
fn keys() -> Vec<(PublicKey, SecretKey)> {
    let mut rng = StdRng::from_seed([0; 32]);
    (0..4).map(|_| generate_keypair(&mut rng)).collect()
}

// Fixture
pub fn mock_committee() -> Committee {
    Committee {
        authorities: keys()
            .iter()
            .map(|(id, _)| {
                (
                    *id,
                    Authority {
                        stake: 1,
                        primary: PrimaryAddresses {
                            primary_to_primary: "0.0.0.0:0".parse().unwrap(),
                            worker_to_primary: "0.0.0.0:0".parse().unwrap(),
                        },
                        workers: HashMap::default(),
                    },
                )
            })
            .collect(),
    }
}

/// 测试中 seed 固定为 0，锚点作者即排序后的第一个节点。
fn sorted_keys() -> Vec<PublicKey> {
    let mut keys: Vec<_> = keys().into_iter().map(|(x, _)| x).collect();
    keys.sort();
    keys
}

fn genesis() -> BTreeSet<Digest> {
    Certificate::genesis(&mock_committee()).iter().map(|x| x.digest()).collect()
}

// Fixture
fn mock_certificate(
    origin: PublicKey,
    safety_round: Round,
    round: Round,
    parents: BTreeSet<Digest>,
) -> (Digest, Certificate) {
    let certificate = Certificate {
        header: Header {
            author: origin,
            round,
            safety_round,
            parents,
            ..Header::default()
        },
        ..Certificate::default()
    };
    (certificate.digest(), certificate)
}

/// 为 `nodes` 中每个节点生成一层 (safety_round, 1) 证书，全部引用 `parents`。
fn make_layer(
    safety_round: Round,
    parents: &BTreeSet<Digest>,
    nodes: &[PublicKey],
) -> (Vec<Certificate>, BTreeSet<Digest>) {
    let mut certificates = Vec::new();
    let mut digests = BTreeSet::new();
    for name in nodes {
        let (digest, certificate) = mock_certificate(*name, safety_round, 1, parents.clone());
        certificates.push(certificate);
        digests.insert(digest);
    }
    (certificates, digests)
}

fn spawn_consensus_mode(mode: &str) -> (Sender<ConsensusMessage>, Receiver<Certificate>) {
    let (tx_waiter, rx_waiter) = channel(100);
    let (tx_primary, mut rx_primary) = channel(100);
    let (tx_output, rx_output) = channel(100);
    Consensus::spawn(mock_committee(), /* gc_depth */ 50, mode.to_string(), rx_waiter, tx_primary, tx_output);
    tokio::spawn(async move { while rx_primary.recv().await.is_some() {} });
    (tx_waiter, rx_output)
}

fn spawn_consensus() -> (Sender<ConsensusMessage>, Receiver<Certificate>) {
    spawn_consensus_mode("partial_sync")
}

async fn feed(tx: &Sender<ConsensusMessage>, certificates: VecDeque<Certificate>) {
    for certificate in certificates {
        tx.send(ConsensusMessage::Certificate(certificate)).await.unwrap();
    }
}

async fn expect(rx: &mut Receiver<Certificate>, expected: &[(Round, usize)]) {
    for (safety_round, count) in expected {
        for _ in 0..*count {
            let certificate = rx.recv().await.unwrap();
            assert_eq!(certificate.safety_round(), *safety_round);
        }
    }
}

#[tokio::test]
async fn commits_late_own_certificate_through_later_anchor() {
    let committee = mock_committee();
    let (tx, mut rx) = spawn_consensus();
    let mut parents = genesis();
    for round in 1..=2 {
        let (digest, anchor) = mock_certificate(committee.leader(round as usize), round, 1, parents);
        tx.send(ConsensusMessage::Certificate(anchor)).await.unwrap();
        tx.send(ConsensusMessage::HeaderQuorum {
            safety_round: round,
        })
        .await
        .unwrap();
        let output = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await.unwrap().unwrap();
        assert_eq!(output.digest(), digest);
        parents = std::iter::once(digest).collect();
    }

    let author = committee.leader(3);
    let (late_digest, late) = mock_certificate(author, 1, 2, genesis());
    tx.send(ConsensusMessage::Certificate(late)).await.unwrap();
    parents.insert(late_digest.clone());
    let (anchor_digest, anchor) = mock_certificate(author, 3, 1, parents);
    tx.send(ConsensusMessage::Certificate(anchor)).await.unwrap();
    tx.send(ConsensusMessage::HeaderQuorum {
        safety_round: 3,
    })
    .await
    .unwrap();
    for digest in [late_digest, anchor_digest] {
        let output = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await.unwrap().unwrap();
        assert_eq!(output.digest(), digest);
    }
}

// 安全轮 1、2 全连接，安全轮 3 发出 f+1 个证书：锚点 1 由安全轮 2 的证书直接支持提交，
// 锚点 2 由安全轮 3 的证书直接支持提交。
#[tokio::test]
async fn commit_direct() {
    let keys = sorted_keys();
    let mut certificates = VecDeque::new();
    let (out, parents) = make_layer(1, &genesis(), &keys);
    certificates.extend(out);
    let (out, parents) = make_layer(2, &parents, &keys);
    certificates.extend(out);
    let (out, _) = make_layer(3, &parents, &keys[..2]);
    certificates.extend(out);

    let (tx, mut rx) = spawn_consensus();
    feed(&tx, certificates).await;

    // 锚点 1 只引用创世，先单独输出；锚点 2 带出安全轮 1 其余 3 个证书。
    expect(&mut rx, &[(1, 1), (1, 3), (2, 1)]).await;
}

// 锚点 1 只有 1 个支持（不足 f+1），锚点 2 直接提交，锚点 3 直接提交；
// 锚点 3 的安全轮 > 1+1，且有路径通往锚点 1，因此锚点 1 间接判定为共识。
#[tokio::test]
async fn commit_indirect() {
    let keys = sorted_keys();
    let mut certificates = VecDeque::new();

    let (out, layer1) = make_layer(1, &genesis(), &keys);
    let anchor_1 = out.iter().find(|certificate| {
        certificate.origin() == mock_committee().leader(1)
    }).unwrap().digest();
    certificates.extend(out);

    // 安全轮 2：只有 keys[1] 引用锚点 1，其余节点只引用安全轮 1 的非锚点证书。
    let without_anchor: BTreeSet<_> = layer1.iter().filter(|d| **d != anchor_1).cloned().collect();
    let mut layer2 = BTreeSet::new();
    for (i, name) in keys.iter().enumerate() {
        let parents = if i == 1 { layer1.clone() } else { without_anchor.clone() };
        let (digest, certificate) = mock_certificate(*name, 2, 1, parents);
        certificates.push_back(certificate);
        layer2.insert(digest);
    }
    let (out, layer3) = make_layer(3, &layer2, &keys);
    certificates.extend(out);
    let (out, _) = make_layer(4, &layer3, &keys[..2]);
    certificates.extend(out);

    let (tx, mut rx) = spawn_consensus();
    feed(&tx, certificates).await;

    // 锚点 1 先输出；锚点 2 带出其余安全轮 1 证书；锚点 3 带出其余安全轮 2 证书。
    expect(&mut rx, &[(1, 1), (1, 3), (2, 1), (2, 3), (3, 1)]).await;
}

// 安全轮 1 缺少锚点：锚点 3 提交后间接判定锚点 1 为跳过，随后按序输出锚点 2、3。
#[tokio::test]
async fn skip_missing_anchor() {
    let keys = sorted_keys();
    let mut certificates = VecDeque::new();
    let (out, parents) = make_layer(1, &genesis(), &keys[1..]);
    certificates.extend(out);
    let (out, parents) = make_layer(2, &parents, &keys);
    certificates.extend(out);
    let (out, parents) = make_layer(3, &parents, &keys);
    certificates.extend(out);
    let (out, _) = make_layer(4, &parents, &keys[..2]);
    certificates.extend(out);

    let (tx, mut rx) = spawn_consensus();
    feed(&tx, certificates).await;

    expect(&mut rx, &[(1, 3), (2, 1), (2, 3), (3, 1)]).await;
}

#[tokio::test]
async fn async_leader_revealed_by_single_r_plus_two_certificate() {
    let keys = sorted_keys();
    let (round1, parents) = make_layer(1, &genesis(), &keys);
    let anchor = round1.iter().find(|certificate| certificate.origin() == mock_committee().leader(1 ^ 0x9e37)).unwrap().digest();
    let (round2, _) = make_layer(2, &parents, &keys);
    let (round3, _) = make_layer(3, &parents, &keys[..1]);

    let mut state = State::new(Certificate::genesis(&mock_committee()));
    for certificate in round1.into_iter().chain(round2).chain(round3) {
        assert!(state.insert_certificate(&certificate));
        assert!(Arc::ptr_eq(
            state.by_digest.get(&certificate.digest()).unwrap(),
            state.first_layers.get(&certificate.safety_round()).unwrap()
                .get(&certificate.origin()).unwrap(),
        ));
    }

    let consensus = Consensus {
        committee: mock_committee(), gc_depth: 50, consensus_mode: "async".to_string(),
        rx_primary: channel(1).1, tx_primary: channel(1).0, tx_output: channel(1).0,
        genesis: Vec::new(),
    };
    let (digest, _) = consensus.leader_anchor(1, &state).unwrap();
    assert_eq!(digest, anchor);
}

// Header quorum arrives before the leader is ready for consensus execution.
#[tokio::test]
async fn header_quorum_waits_for_leader_and_preserves_output_order() {
    let committee = mock_committee();
    let (_, leader1) = mock_certificate(committee.leader(1), 1, 1, genesis());
    let (_, leader2) = mock_certificate(committee.leader(2), 2, 1,
        [leader1.digest()].iter().cloned().collect());
    let (tx, mut rx) = spawn_consensus();
    for leader in [&leader2, &leader1] {
        tx.send(ConsensusMessage::HeaderQuorum {
            safety_round: leader.safety_round(),
        }).await.unwrap();
    }
    tx.send(ConsensusMessage::Certificate(leader2.clone())).await.unwrap();
    assert!(tokio::time::timeout(Duration::from_millis(100), rx.recv()).await.is_err());
    tx.send(ConsensusMessage::Certificate(leader1.clone())).await.unwrap();
    assert_eq!(rx.recv().await.unwrap(), leader1);
    assert_eq!(rx.recv().await.unwrap(), leader2);
    tx.send(ConsensusMessage::HeaderQuorum {
        safety_round: 2,
    }).await.unwrap();
    assert!(tokio::time::timeout(Duration::from_millis(100), rx.recv()).await.is_err());
}

#[tokio::test]
async fn header_quorum_is_ignored_in_async_mode() {
    let committee = mock_committee();
    let (_, leader) = mock_certificate(committee.leader(1), 1, 1, genesis());
    let (tx, mut rx) = spawn_consensus_mode("async");
    tx.send(ConsensusMessage::HeaderQuorum {
        safety_round: 1,
    }).await.unwrap();
    tx.send(ConsensusMessage::Certificate(leader)).await.unwrap();
    assert!(tokio::time::timeout(Duration::from_millis(100), rx.recv()).await.is_err());
}

#[tokio::test]
async fn header_quorum_marks_commit_before_anchor_and_retrogresses_when_ready() {
    let committee = mock_committee();
    let (_, leader1) = mock_certificate(committee.leader(1), 1, 1, genesis());
    let (_, leader3) = mock_certificate(committee.leader(3), 3, 1,
        [leader1.digest()].iter().cloned().collect());
    let mut state = State::new(Certificate::genesis(&committee));
    let mut consensus = Consensus {
        committee, gc_depth: 50, consensus_mode: "partial_sync".to_string(),
        rx_primary: channel(1).1, tx_primary: channel(10).0, tx_output: channel(10).0,
        genesis: Vec::new(),
    };
    state.decisions.insert(3, Decision::Commit);
    consensus.try_commit_and_retrogress(3, &mut state);
    assert_eq!(state.decisions.get(&3), Some(&Decision::Commit));
    assert!(!state.decisions.contains_key(&1));
    state.consensus_round = 3;
    consensus.flush(&mut state).await;
    assert_eq!(state.consensus_round, 3);
    for leader in [leader1, leader3] {
        assert!(state.insert_certificate(&leader));
    }
    consensus.try_commit_and_retrogress(3, &mut state);
    assert_eq!(state.decisions.get(&1), Some(&Decision::Commit));
}

#[tokio::test]
async fn async_late_support_commits_without_another_reveal() {
    let committee = mock_committee();
    let keys = sorted_keys();
    let (round1, parents1) = make_layer(1, &genesis(), &keys);
    let anchor = round1.iter().find(|c| c.origin() == committee.leader(1 ^ 0x9e37))
        .unwrap().clone();
    let mut round2 = Vec::new();
    let without_anchor: BTreeSet<_> = parents1.iter()
        .filter(|digest| **digest != anchor.digest()).cloned().collect();
    for (index, author) in keys.iter().enumerate() {
        let parents = if index == 0 || index == 3 { &parents1 } else { &without_anchor };
        round2.push(mock_certificate(*author, 2, 1, parents.clone()).1);
    }
    let reveal_parents = round2[..3].iter().map(|c| c.digest()).collect();
    let (round3, _) = make_layer(3, &reveal_parents, &keys[..1]);
    let (tx, mut rx) = spawn_consensus_mode("async");
    feed(&tx, round1.into_iter().chain(round2[..3].iter().cloned())
        .chain(round3).collect()).await;
    assert!(tokio::time::timeout(Duration::from_millis(100), rx.recv()).await.is_err());
    // 重复支持不能计作第二个作者。
    tx.send(ConsensusMessage::Certificate(round2[0].clone())).await.unwrap();
    assert!(tokio::time::timeout(Duration::from_millis(100), rx.recv()).await.is_err());
    tx.send(ConsensusMessage::Certificate(round2[3].clone())).await.unwrap();
    assert_eq!(tokio::time::timeout(Duration::from_secs(2), rx.recv()).await.unwrap().unwrap(), anchor);
}

#[test]
fn async_only_first_reveal_scans_the_candidate_layer() {
    let committee = mock_committee();
    let keys = sorted_keys();
    let (round1, parents1) = make_layer(1, &genesis(), &keys);
    let leader = committee.leader(1 ^ 0x9e37);
    let mut without_leader = parents1.clone();
    without_leader.remove(&round1.iter().find(|c| c.origin() == leader).unwrap().digest());
    let (voters, _) = make_layer(2, &parents1, &keys[..2]);
    let (nonvoters, mut reveal_parents) = make_layer(2, &without_leader, &keys[2..]);
    reveal_parents.insert(voters[0].digest());
    let (reveals, _) = make_layer(3, &reveal_parents, &keys);

    let mut state = State::new(Certificate::genesis(&committee));
    let consensus = Consensus {
        committee, gc_depth: 50, consensus_mode: "async".into(),
        rx_primary: channel(1).1, tx_primary: channel(1).0, tx_output: channel(1).0,
        genesis: Vec::new(),
    };
    let deliver = |state: &mut State, certificate: &Certificate| {
        assert!(state.insert_certificate(certificate));
        consensus.process_first_layer(certificate.safety_round(), certificate, state);
    };
    for certificate in round1.iter().chain(&nonvoters).chain(&voters[..1]) {
        deliver(&mut state, certificate);
    }
    assert!(!state.supports.contains_key(&1));
    deliver(&mut state, &reveals[0]);
    assert_eq!(state.supports[&1].stake, 1);

    // 将第二票放进候选索引，暂缓派发它的到达事件。重扫索引会在此处提前提交。
    assert!(state.insert_certificate(&voters[1]));
    for reveal in &reveals[1..] {
        deliver(&mut state, reveal);
        assert_eq!(state.supports[&1].stake, 1);
        assert!(!state.decisions.contains_key(&1));
    }
    consensus.process_first_layer(2, &voters[1], &mut state);
    assert_eq!(state.supports[&1].stake, 2);
    assert_eq!(state.decisions.get(&1), Some(&Decision::Commit));
}

#[tokio::test]
async fn async_counts_indirect_candidate_support_through_a_higher_proposal_layer() {
    let committee = mock_committee();
    let keys = sorted_keys();
    let (round1, mut parents1) = make_layer(1, &genesis(), &keys);
    let leader = committee.leader(1 ^ 0x9e37);
    let anchor = round1.iter().find(|c| c.origin() == leader).unwrap().digest();
    let (bridge_digest, bridge) = mock_certificate(leader, 1, 2, parents1.clone());
    parents1.remove(&anchor);
    parents1.insert(bridge_digest);
    let (candidates, parents2) = make_layer(2, &parents1, &keys[..3]);
    let (reveal, _) = make_layer(3, &parents2, &keys[..1]);

    let (tx, mut rx) = spawn_consensus_mode("async");
    feed(&tx, round1.into_iter().chain(std::iter::once(bridge))
        .chain(candidates).chain(reveal).collect()).await;
    let committed = tokio::time::timeout(Duration::from_secs(2), rx.recv()).await.unwrap().unwrap();
    assert_eq!(committed.digest(), anchor);
}

#[tokio::test]
async fn late_anchor_recomputes_cached_support() {
    for mode in ["async", "partial_sync"] {
        let committee = mock_committee();
        let keys = sorted_keys();
        let seed = if mode == "async" { 1 ^ 0x9e37 } else { 1 };
        let (_, anchor) = mock_certificate(committee.leader(seed), 1, 1, genesis());
        let parents = [anchor.digest()].iter().cloned().collect();
        let (support, support_digests) = make_layer(2, &parents, &keys[..2]);
        let (reveal, _) = make_layer(3, &support_digests, &keys[..1]);
        let (tx, mut rx) = spawn_consensus_mode(mode);
        feed(&tx, support.into_iter().chain(reveal).collect()).await;
        assert!(tokio::time::timeout(Duration::from_millis(100), rx.recv()).await.is_err());
        tx.send(ConsensusMessage::Certificate(anchor.clone())).await.unwrap();
        assert_eq!(tokio::time::timeout(Duration::from_secs(2), rx.recv()).await.unwrap().unwrap(), anchor);
    }
}

#[test]
fn gc_prunes_committed_digests_and_rejects_old_replays() {
    let committee = mock_committee();
    let mut state = State::new(Certificate::genesis(&committee));
    let mut certificates = Vec::new();
    for round in 1..=8 {
        let (_, certificate) = mock_certificate(committee.leader(round as usize), round, 1, genesis());
        assert!(state.insert_certificate(&certificate));
        state.committed.insert(certificate.digest());
        state.decisions.insert(round, Decision::Commit);
        state.supports.insert(round, LeaderSupport::new(certificate.digest()));
        state.retrogressed.insert(round);
        certificates.push(certificate);
    }
    state.consensus_round = 9;
    state.cleanup(2);
    assert_eq!(state.gc_floor, 6);
    assert_eq!(state.by_digest.len(), 3);
    assert_eq!(state.committed.len(), 3);
    assert_eq!(state.first_layers.len(), 3);
    assert_eq!(state.decisions.len(), 3);
    assert_eq!(state.supports.len(), 3);
    assert_eq!(state.retrogressed.len(), 3);
    for certificate in &certificates {
        assert!(!state.insert_certificate(certificate));
    }
    let (_, boundary) = mock_certificate(committee.leader(7), 6, 2, genesis());
    assert!(state.insert_certificate(&boundary));
    let (_, expired) = mock_certificate(committee.leader(7), 5, 2, genesis());
    assert!(!state.insert_certificate(&expired));
    state.cleanup(100);
    assert_eq!(state.gc_floor, 6);
}

// 同一节点在安全轮 2 内的多个证书对锚点 1 只计一次支持。
#[tokio::test]
async fn support_counted_once_per_node() {
    let keys = sorted_keys();
    let mut certificates = VecDeque::new();
    let (out, parents) = make_layer(1, &genesis(), &keys);
    certificates.extend(out);

    // keys[1] 在安全轮 2 发出提案轮 1、2 两个证书，均能到达锚点 1。
    let (first, certificate) = mock_certificate(keys[1], 2, 1, parents.clone());
    certificates.push_back(certificate);
    let (_, certificate) = mock_certificate(keys[1], 2, 2, [first].iter().cloned().collect());
    certificates.push_back(certificate);

    let (tx, mut rx) = spawn_consensus();
    feed(&tx, certificates).await;

    // 只有 1 个支持者，不足 f+1，不应有任何输出。
    let result = tokio::time::timeout(Duration::from_millis(200), rx.recv()).await;
    assert!(result.is_err());
}
