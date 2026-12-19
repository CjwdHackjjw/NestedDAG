// Copyright(C) Facebook, Inc. and its affiliates.
use crate::messages::{Certificate, Header};
use crate::primary::{Round, MAX_PROPOSAL_ROUNDS};
use config::{Committee, Stake, WorkerId};
use crypto::Hash as _;
use crypto::{Digest, PublicKey, SignatureService};
#[cfg(feature = "benchmark")]
use log::info;
use log::{debug, warn};
use std::collections::{btree_map::Entry, BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::{
    mpsc::{Receiver, Sender},
    watch,
};
use tokio::time::{sleep, Duration, Instant};

#[cfg(test)]
#[path = "tests/proposer_tests.rs"]
pub mod proposer_tests;

/// Core 按作者维护的最高证书快照和本地轮次状态。
#[derive(Clone, Debug)]
pub struct ParentUpdate {
    pub certificates: Vec<Arc<Certificate>>,
    pub own_recovery: Vec<Arc<Certificate>>,
    pub proposal_round: Round,
    pub safety_round: Round,
}

impl ParentUpdate {
    pub fn genesis(committee: &Committee) -> Self {
        Self {
            certificates: Certificate::genesis(committee)
                .into_iter()
                .map(Arc::new)
                .collect(),
            own_recovery: Vec::new(),
            proposal_round: 1,
            safety_round: 1,
        }
    }
}

pub struct Proposer {
    name: PublicKey,
    /// The committee information.
    committee: Committee,
    /// Service to sign headers.
    signature_service: SignatureService,
    /// The size of the headers' payload.
    header_size: usize,
    /// The maximum delay to wait for batches' digests.
    max_header_delay: u64,
    rx_core: watch::Receiver<Arc<ParentUpdate>>,
    rx_workers: Receiver<(Digest, WorkerId)>,
    /// Sends newly created headers to the `Core`.
    tx_core: Sender<Header>,

    /// 当前安全轮内部小 DAG 的提案轮。
    round: Round,
    /// 大 DAG 的安全轮。
    safety_round: Round,
    /// 小 DAG 推进提案轮所需的权重 k。
    proposal_threshold: Stake,
    /// 上一次提案的高度 (安全轮, 提案轮)。
    last_proposed: (Round, Round),
    /// 节点当前本地视图中的最高证书；按作者索引，每次提案都重新引用符合高度下界的集合。
    highest_certificates: HashMap<PublicKey, Arc<Certificate>>,
    last_parents: Vec<Arc<Certificate>>,
    digests: BTreeMap<Digest, WorkerId>,
    /// Keeps track of the size (in bytes) of batches' digests that we received so far.
    payload_size: usize,
}

impl Proposer {
    #[allow(clippy::too_many_arguments)]
    pub fn spawn(
        name: PublicKey,
        committee: Committee,
        signature_service: SignatureService,
        header_size: usize,
        max_header_delay: u64,
        proposal_threshold: Stake,
        rx_core: watch::Receiver<Arc<ParentUpdate>>,
        rx_workers: Receiver<(Digest, WorkerId)>,
        tx_core: Sender<Header>,
    ) {
        let genesis = ParentUpdate::genesis(&committee).certificates;
        tokio::spawn(async move {
            Self {
                name,
                committee,
                signature_service,
                header_size,
                max_header_delay,
                rx_core,
                rx_workers,
                tx_core,
                round: 1,
                safety_round: 1,
                proposal_threshold,
                last_proposed: (0, 0),
                highest_certificates: genesis
                    .iter()
                    .cloned()
                    .map(|certificate| (certificate.origin(), certificate))
                    .collect(),
                last_parents: genesis,
                digests: BTreeMap::new(),
                payload_size: 0,
            }
            .run()
            .await;
        });
    }

    fn height(&self) -> (Round, Round) {
        (self.safety_round, self.round)
    }

    fn update_parents(&mut self, update: &ParentUpdate) {
        // 高度按 (安全轮, 提案轮) 字典序单调前进；进入新安全轮时提案轮会重置为 1。
        let height = (update.safety_round, update.proposal_round);
        if height > self.height() {
            self.safety_round = update.safety_round;
            self.round = update.proposal_round;
        }
        // 快照包含所有作者的最高证书，覆盖中间更新不会丢失自身认证进度。
        self.highest_certificates = update
            .certificates
            .iter()
            .map(|certificate| (certificate.origin(), Arc::clone(certificate)))
            .collect();
        // 引用每个作者的最高证书；安全轮 < 本地安全轮 - 1 的不引用。
        let floor = self.safety_round.saturating_sub(1);
        self.last_parents = self
            .highest_certificates
            .values()
            .filter(|certificate| certificate.safety_round() >= floor)
            .cloned()
            .collect();
        if update.safety_round == self.safety_round {
            self.last_parents
                .extend(update.own_recovery.iter().cloned());
        }
    }

    fn enough_parents(&self) -> bool {
        let stake = |certificate: &Arc<Certificate>| self.committee.stake(&certificate.origin());
        // 大 DAG：引用中至少 2f+1 个节点的最高证书安全轮 ≥ 本地安全轮 - 1。
        let mut safety_authors = HashSet::new();
        let safety_stake: Stake = self
            .last_parents
            .iter()
            .filter(|certificate| {
                certificate.safety_round() >= self.safety_round.saturating_sub(1)
                    && safety_authors.insert(certificate.origin())
            })
            .map(stake)
            .sum();
        if safety_stake < self.committee.quorum_threshold() {
            return false;
        }
        if self.round == 1 {
            return true;
        }
        // 小 DAG：引用中需有上一提案轮 k 个节点的提案，且包括自身提案。
        let previous = (self.safety_round, self.round - 1);
        let mut own = false;
        let mut authors = HashSet::new();
        let proposal_stake: Stake = self
            .last_parents
            .iter()
            .filter(|certificate| {
                certificate.height() >= previous && authors.insert(certificate.origin())
            })
            .inspect(|certificate| own |= certificate.origin() == self.name)
            .map(stake)
            .sum();
        own && proposal_stake >= self.proposal_threshold
    }

    /// Wait within a safety round, but do not stall its successor on an old proposal.
    fn last_proposal_certified(&self) -> bool {
        if self.safety_round > self.last_proposed.0 {
            return true;
        }
        self.highest_certificates
            .get(&self.name)
            .map_or(false, |certificate| {
                certificate.height() >= self.last_proposed
            })
    }

    async fn make_header(&mut self) {
        let mut parents = BTreeSet::new();
        for certificate in &self.last_parents {
            parents.insert(certificate.digest());
        }
        let payload = std::mem::take(&mut self.digests);
        let header = Header::new(
            self.name,
            self.round,
            self.safety_round,
            payload,
            parents,
            &mut self.signature_service,
        )
        .await;
        debug!("Created {:?}", header);
        #[cfg(feature = "benchmark")]
        for digest in header.payload.keys() {
            info!("Created {} -> {:?}", header, digest);
        }
        self.last_proposed = self.height();
        self.tx_core
            .send(header)
            .await
            .expect("Failed to send header");
    }

    pub async fn run(&mut self) {
        let timer = sleep(Duration::from_millis(self.max_header_delay));
        tokio::pin!(timer);
        let mut timer_expired = false;
        let initial = Arc::clone(&self.rx_core.borrow_and_update());
        self.update_parents(&initial);
        loop {
            if self.rx_core.has_changed().unwrap_or(false) {
                let latest = Arc::clone(&self.rx_core.borrow_and_update());
                self.update_parents(&latest);
            }
            let payload_ready = self.payload_size >= self.header_size
                && (self.round == 1 || !self.digests.is_empty());
            let proposal_round_available = self.round <= MAX_PROPOSAL_ROUNDS;
            let timer_allows_proposal = timer_expired && self.round == 1;
            if proposal_round_available
                && self.last_proposed < self.height()
                && self.last_proposal_certified()
                && self.enough_parents()
                && (payload_ready || timer_allows_proposal)
            {
                if timer_expired && !payload_ready {
                    warn!(
                        "Timer expired for round ({}, {})",
                        self.safety_round, self.round
                    );
                }
                self.make_header().await;
                self.payload_size = 0;
                timer_expired = false;
                timer
                    .as_mut()
                    .reset(Instant::now() + Duration::from_millis(self.max_header_delay));
            }
            tokio::select! {
                changed = self.rx_core.changed() => {
                    if changed.is_err() { break; }
                    let latest = Arc::clone(&self.rx_core.borrow_and_update());
                    self.update_parents(&latest);
                },
                Some((digest, worker_id)) = self.rx_workers.recv() => {
                    let digest_size = digest.size();
                    match self.digests.entry(digest) {
                        Entry::Vacant(entry) => {
                            entry.insert(worker_id);
                            self.payload_size += digest_size;
                        }
                        Entry::Occupied(mut entry) => {
                            entry.insert(worker_id);
                        }
                    }
                },
                () = &mut timer, if !timer_expired => { timer_expired = true; },
                else => break,
            }
        }
    }
}
