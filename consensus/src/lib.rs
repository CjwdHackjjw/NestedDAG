// Copyright(C) Facebook, Inc. and its affiliates.
use config::{Committee, Stake};
use crypto::Hash as _;
use crypto::{Digest, PublicKey};
use log::{debug, info, warn};
use primary::{Certificate, ConsensusMessage, Round};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::mpsc::{Receiver, Sender};

#[cfg(test)]
#[path = "tests/consensus_tests.rs"]
pub mod consensus_tests;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Decision { Commit, Skip }

type CertificateIndex = HashMap<Digest, Arc<Certificate>>;

struct LeaderSupport {
    leader_digest: Digest,
    authors: HashSet<PublicKey>,
    stake: Stake,
}

impl LeaderSupport {
    fn new(leader_digest: Digest) -> Self {
        Self { leader_digest, authors: HashSet::new(), stake: 0 }
    }

    fn record_candidate(
        &mut self,
        candidate: &Certificate,
        history: &CertificateIndex,
        committee: &Committee,
    ) -> bool {
        let author = candidate.origin();
        if self.authors.contains(&author) || !linked_digest(candidate, &self.leader_digest, history) {
            return false;
        }
        self.authors.insert(author);
        self.stake += committee.stake(&author);
        true
    }
}

struct State {
    /// 缓存各安全轮所有作者的首层认证顶点，供事后选主和支持重算使用。
    first_layers: HashMap<Round, HashMap<PublicKey, Arc<Certificate>>>,
    /// 全局执行游标：只按安全轮递增输出，不限制后续轮次继续判断。
    consensus_round: Round,
    /// 安全轮的最终决定；与证书是否已作为历史输出相互独立。
    decisions: HashMap<Round, Decision>,
    /// 条目存在表示 leader 已可用且缓存候选已扫描，即使当时没有支持者。
    supports: HashMap<Round, LeaderSupport>,
    /// 已完成回溯的决定；提前 Commit 缺少 leader 时仍需等待重试。
    retrogressed: HashSet<Round>,
    /// 已输出证书的 digest，仅用于输出去重，不能代替安全轮的决定。
    committed: HashSet<Digest>,
    /// 低于此安全轮的证书已回收，不允许重放后重新进入历史索引。
    gc_floor: Round,
    /// 两条奇偶链共享的历史索引，用于沿 parent 引用检查可达性。
    by_digest: CertificateIndex,
}

// 同一安全轮可能有多层证书，上一轮的 leader 也可以由中间父证书间接引用。
fn linked_digest(from: &Certificate, target: &Digest, history: &CertificateIndex) -> bool {
    if from.header.parents.contains(target) || from.digest() == *target {
        return true;
    }
    let mut seen: HashSet<_> = from.header.parents.iter().collect();
    let mut frontier: Vec<_> = from.header.parents.iter().collect();
    while let Some(digest) = frontier.pop() {
        let Some(parent) = history.get(digest) else { continue; };
        for ancestor in &parent.header.parents {
            if ancestor == target { return true; }
            if seen.insert(ancestor) { frontier.push(ancestor); }
        }
    }
    false
}

impl State {
    fn new(genesis: Vec<Certificate>) -> Self {
        let by_digest: HashMap<_, _> = genesis.into_iter()
            .map(|certificate| (certificate.digest(), Arc::new(certificate))).collect();
        Self {
            first_layers: HashMap::new(), consensus_round: 1, decisions: HashMap::new(),
            supports: HashMap::new(), retrogressed: HashSet::new(), committed: by_digest.keys().cloned().collect(), by_digest,
            gc_floor: 0,
        }
    }

    fn insert_certificate(&mut self, certificate: &Certificate) -> bool {
        let digest = certificate.digest();
        if certificate.safety_round() < self.gc_floor || self.by_digest.contains_key(&digest) {
            return false;
        }
        let certificate = Arc::new(certificate.clone());
        self.by_digest.insert(digest.clone(), Arc::clone(&certificate));
        if certificate.round() == 1 {
            self.first_layers.entry(certificate.safety_round()).or_default()
                .insert(certificate.origin(), certificate);
        }
        true
    }

    fn cleanup(&mut self, gc_depth: Round) {
        let floor = self.consensus_round.saturating_sub(1).saturating_sub(gc_depth);
        if floor <= self.gc_floor { return; }
        self.gc_floor = floor;
        self.first_layers.retain(|round, _| *round >= floor);
        self.supports.retain(|round, _| *round >= floor);
        self.retrogressed.retain(|round| *round >= floor);
        self.decisions.retain(|round, _| *round >= floor);
        self.by_digest.retain(|_, item| item.safety_round() >= floor);
        let by_digest = &self.by_digest;
        self.committed.retain(|digest| by_digest.contains_key(digest));
    }
}

pub struct Consensus {
    committee: Committee,
    gc_depth: Round,
    consensus_mode: String,
    rx_primary: Receiver<ConsensusMessage>,
    tx_primary: Sender<Certificate>,
    tx_output: Sender<Certificate>,
    genesis: Vec<Certificate>,
}

impl Consensus {
    pub fn spawn(committee: Committee, gc_depth: Round, consensus_mode: String,
        rx_primary: Receiver<ConsensusMessage>, tx_primary: Sender<Certificate>, tx_output: Sender<Certificate>) {
        if !matches!(consensus_mode.as_str(), "async" | "partial_sync") {
            panic!("Unknown consensus mode: {}", consensus_mode);
        }
        tokio::spawn(async move {
            Self { committee: committee.clone(), gc_depth, consensus_mode, rx_primary, tx_primary,
                tx_output, genesis: Certificate::genesis(&committee) }.run().await;
        });
    }

    async fn run(&mut self) {
        let mut state = State::new(self.genesis.clone());
        while let Some(message) = self.rx_primary.recv().await {
            match message {
                ConsensusMessage::HeaderQuorum { safety_round } => {
                    if self.consensus_mode == "partial_sync" && safety_round >= state.consensus_round {
                        if !matches!(state.decisions.get(&safety_round), Some(Decision::Skip)) {
                            state.decisions.insert(safety_round, Decision::Commit);
                            self.try_commit_and_retrogress(safety_round, &mut state);
                        }
                    }
                }
                ConsensusMessage::Certificate(certificate) => {
                    debug!("Processing {:?}", certificate);
                    if !state.insert_certificate(&certificate) { continue; }
                    if certificate.round() == 1 {
                        let round = certificate.safety_round();
                        self.process_first_layer(round, &certificate, &mut state);
                        if state.decisions.get(&round) == Some(&Decision::Commit) {
                            self.try_commit_and_retrogress(round, &mut state);
                        }
                    }
                }
            }
            // 判断和输出分开：输出游标阻塞时，后续证书仍可继续触发支持和回溯。
            self.flush(&mut state).await;
            state.cleanup(self.gc_depth);
        }
    }

    /// async 首层证书按到达顺序缓存，r+2 首层出现证书后即揭示 r 轮 leader。
    fn process_first_layer(&self, round: Round, certificate: &Certificate, state: &mut State) {
        if round > state.consensus_round {
            self.count_new_candidate(round - 1, certificate, state);
        }

        // 若 leader 晚于揭示证书到达，由 leader 的到达补做首次扫描。
        self.initialize_support(round, state);
        if self.consensus_mode == "async" && round >= 3 && state.first_layers[&round].len() == 1 {
            self.initialize_support(round - 2, state);
        }
    }

    fn count_new_candidate(&self, target: Round, certificate: &Certificate, state: &mut State) {
        if state.decisions.contains_key(&target) { return; }
        let Some(support) = state.supports.get_mut(&target) else { return; };
        if support.record_candidate(certificate, &state.by_digest, &self.committee) {
            self.try_commit_and_retrogress(target, state);
        }
    }

    fn initialize_support(&self, target: Round, state: &mut State) {
        if target < state.consensus_round || state.decisions.contains_key(&target)
            || state.supports.contains_key(&target) {
            return;
        }
        let Some((digest, _)) = self.leader_anchor(target, state) else { return; };
        let mut support = LeaderSupport::new(digest);
        if let Some(candidates) = target.checked_add(1).and_then(|round| state.first_layers.get(&round)) {
            let threshold = self.committee.validity_threshold();
            for candidate in candidates.values() {
                support.record_candidate(candidate, &state.by_digest, &self.committee);
                if support.stake >= threshold { break; }
            }
        }
        state.supports.insert(target, support);
        self.try_commit_and_retrogress(target, state);
    }

    /// 直接提交成立后，沿对应奇偶链向前回溯，直到遇到已有 decision 的轮次。
    fn try_commit_and_retrogress(&self, tip: Round, state: &mut State) {
        if tip < state.consensus_round || state.retrogressed.contains(&tip)
            || state.decisions.get(&tip) == Some(&Decision::Skip) { return; }
        if state.decisions.get(&tip) != Some(&Decision::Commit)
            && !self.direct_commit_ready(tip, state) { return; }
        let Some((_, mut judge)) = self.leader_anchor(tip, state) else { return; };
        state.retrogressed.insert(tip);
        state.decisions.insert(tip, Decision::Commit);
        let mut target = tip.saturating_sub(2);
        while target > 0 && !state.decisions.contains_key(&target) {
            match self.leader_anchor(target, state) {
                Some((digest, anchor)) => {
                    let decision = if linked_digest(&judge, &digest, &state.by_digest) {
                        judge = anchor;
                        Decision::Commit
                    } else { Decision::Skip };
                    state.decisions.insert(target, decision);
                }
                None => {
                    // leader 不存在：直接跳过该轮，继续用原 judge 判断更早的轮次。
                    state.decisions.insert(target, Decision::Skip);
                }
            }
            state.retrogressed.insert(target);
            target = target.saturating_sub(2);
        }
    }

    fn direct_commit_ready(&self, round: Round, state: &State) -> bool {
        state.supports.get(&round).map_or(false, |support| {
            support.stake >= self.committee.validity_threshold()
        })
    }

    /// async 只需 r+2 首层出现证书即可揭示 r 轮 leader；partial_sync 预先轮转选主。
    fn leader_anchor(&self, round: Round, state: &State) -> Option<(Digest, Arc<Certificate>)> {
        let seed = if self.consensus_mode == "async" {
            let reveal_round = round.checked_add(2)?;
            let reveal_layer = state.first_layers.get(&reveal_round)?;
            if reveal_layer.is_empty() { return None; }
            // 模拟公共随机币：r+2 首层出现证书后即可得到相同轮值结果。
            round as usize ^ 0x9e37
        } else {
            round as usize
        };
        let leader = self.committee.leader(seed);
        state.first_layers.get(&round)?.get(&leader)
            .map(|certificate| (certificate.digest(), Arc::clone(certificate)))
    }

    async fn flush(&mut self, state: &mut State) {
        loop {
            let round = state.consensus_round;
            let Some(decision) = state.decisions.get(&round).copied()
            else { break; };
            if decision == Decision::Commit {
                let Some((_, anchor)) = self.leader_anchor(round, state) else { break; };
                for item in self.order_dag(&anchor, state) {
                    state.committed.insert(item.digest());
                    self.emit(item).await;
                }
            }
            state.consensus_round += 1;
        }
    }

    async fn emit(&self, certificate: Certificate) {
        #[cfg(not(feature = "benchmark"))]
        info!("Committed {}", certificate.header);
        #[cfg(feature = "benchmark")]
        for digest in certificate.header.payload.keys() { info!("Committed {} -> {:?}", certificate.header, digest); }
        self.tx_primary.send(certificate.clone()).await.expect("Failed to send certificate to primary");
        if let Err(error) = self.tx_output.send(certificate).await { warn!("Failed to output certificate: {}", error); }
    }

    fn order_dag(&self, anchor: &Certificate, state: &State) -> Vec<Certificate> {
        let mut ordered = Vec::new();
        let mut seen = HashSet::new();
        let mut stack = vec![(anchor, false)];
        while let Some((certificate, expanded)) = stack.pop() {
            if state.committed.contains(&certificate.digest()) { continue; }
            if expanded { ordered.push(certificate.clone()); continue; }
            if !seen.insert(certificate.digest()) { continue; }
            stack.push((certificate, true));
            for parent in certificate.header.parents.iter().rev() {
                if let Some(value) = state.by_digest.get(parent) { stack.push((value.as_ref(), false)); }
            }
        }
        ordered.retain(|item| item.safety_round() >= state.consensus_round.saturating_sub(self.gc_depth));
        ordered
    }
}
