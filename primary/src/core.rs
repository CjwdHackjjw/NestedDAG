// Copyright(C) Facebook, Inc. and its affiliates.
use crate::aggregators::VotesAggregator;
use crate::error::{DagError, DagResult};
use crate::messages::{Certificate, Header, Vote};
use crate::primary::{ConsensusMessage, PrimaryMessage, Round, MAX_PROPOSAL_ROUNDS};
use crate::proposer::ParentUpdate;
use crate::synchronizer::Synchronizer;
use async_recursion::async_recursion;
use bytes::Bytes;
use config::{Committee, Stake};
use crypto::Hash as _;
use crypto::{Digest, PublicKey, SignatureService};
use log::{debug, error, warn};
use network::{CancelHandler, ReliableSender};
use std::collections::{HashMap, HashSet};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use store::Store;
use tokio::sync::{
    mpsc::{Receiver, Sender},
    watch,
};
use tokio::time::{sleep, Duration, Instant, Sleep};

#[cfg(test)]
#[path = "tests/core_tests.rs"]
pub mod core_tests;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    /// leader 由事后揭示的公共币决定，推进安全轮无需等待 leader。
    Async,
    /// leader 按安全轮预先轮转（与 consensus 的 `committee.leader(round)` 一致），
    /// 推进安全轮前需等待本轮 leader 的首层证书或超时。
    PartialSync,
}

impl Mode {
    fn parse(mode: &str) -> Self {
        match mode {
            "async" => Mode::Async,
            "partial_sync" => Mode::PartialSync,
            other => panic!("Unknown consensus mode: {}", other),
        }
    }
}

struct PendingProposal {
    header: Header,
    votes: VotesAggregator,
}

pub struct Core {
    /// The public key of this primary.
    name: PublicKey,
    /// The committee information.
    committee: Committee,
    /// The persistent storage.
    store: Store,
    /// Handles synchronization with other nodes and our workers.
    synchronizer: Synchronizer,
    /// Service to sign headers.
    signature_service: SignatureService,
    /// The current consensus round (used for cleanup).
    consensus_round: Arc<AtomicU64>,
    /// The depth of the garbage collector (in safety rounds).
    gc_depth: Round,
    /// 小 DAG 推进提案轮所需的权重 k。
    proposal_threshold: Stake,
    recovery_window: Round,

    /// Receiver for dag messages (headers, votes, certificates).
    rx_primaries: Receiver<PrimaryMessage>,
    /// Receives loopback headers from the `HeaderWaiter`.
    rx_header_waiter: Receiver<Header>,
    /// Receives loopback certificates from the `CertificateWaiter`.
    rx_certificate_waiter: Receiver<Certificate>,
    /// Receives our newly created headers from the `Proposer`.
    rx_proposer: Receiver<Header>,
    /// Output validated certificates to the consensus layer.
    tx_consensus: Sender<ConsensusMessage>,
    /// Send valid parent updates to the proposer.
    tx_proposer: watch::Sender<Arc<ParentUpdate>>,

    /// The last garbage collected safety round.
    gc_round: Round,
    /// The authors of the last voted headers, indexed by height (safety_round, proposal_round).
    last_voted: HashMap<(Round, Round), HashSet<PublicKey>>,
    /// The set of headers we are currently processing, indexed by height.
    processing: HashMap<(Round, Round), HashSet<Digest>>,
    pending_proposals: HashMap<Digest, PendingProposal>,
    /// 迟到且仍在窗口内的自身证书。
    own_recovery: HashMap<Digest, Arc<Certificate>>,
    /// Highest certificate (by height) observed for each authority.
    highest_certificates: HashMap<PublicKey, Arc<Certificate>>,
    /// 当前安全轮内部小 DAG 的提案轮，每进入新安全轮重置为 1。
    proposal_round: Round,
    /// 大 DAG 的本地安全轮。
    safety_round: Round,
    /// Certificates whose direct parents are present but whose history is not yet consensus-ready.
    pending_consensus: HashMap<Digest, Certificate>,
    /// Certificates already sent to consensus, indexed by digest and safety round.
    consensus_ready: HashMap<Digest, Round>,
    /// A network sender to send the batches to the other workers.
    network: ReliableSender,
    /// Keeps the cancel handlers of the messages we sent, indexed by safety round.
    cancel_handlers: HashMap<Round, Vec<CancelHandler>>,

    mode: Mode,
    /// partial_sync 下等待 leader 的超时（毫秒）。
    timeout_delay: u64,
    proposal_timeout_delay: u64,
    /// 已收到 leader 首层证书（提案轮 1）的安全轮。
    first_layer_leaders: HashMap<Round, Arc<Certificate>>,
    header_supports: HashMap<Round, HashSet<PublicKey>>,
    header_quorums: HashSet<Round>,
    /// 当前计时器所等待的安全轮；None 表示计时器未启动。
    timer_round: Option<Round>,
    /// 最近一次 leader 超时的安全轮。
    timed_out_round: Option<Round>,
    leader_timer: Pin<Box<Sleep>>,
    proposal_timer: Pin<Box<Sleep>>,
    proposal_timed_out: bool,
}

impl Core {
    #[allow(clippy::too_many_arguments)]
    pub fn spawn(
        name: PublicKey,
        committee: Committee,
        store: Store,
        synchronizer: Synchronizer,
        signature_service: SignatureService,
        consensus_round: Arc<AtomicU64>,
        gc_depth: Round,
        proposal_threshold: Stake,
        recovery_window: Round,
        timeout_delay: u64,
        proposal_timeout_delay: u64,
        consensus_mode: String,
        rx_primaries: Receiver<PrimaryMessage>,
        rx_header_waiter: Receiver<Header>,
        rx_certificate_waiter: Receiver<Certificate>,
        rx_proposer: Receiver<Header>,
        tx_consensus: Sender<ConsensusMessage>,
        tx_proposer: watch::Sender<Arc<ParentUpdate>>,
    ) {
        let mode = Mode::parse(&consensus_mode);
        let genesis = Certificate::genesis(&committee);
        let highest_certificates = genesis
            .iter()
            .cloned()
            .map(|certificate| (certificate.origin(), Arc::new(certificate)))
            .collect();
        let consensus_ready = genesis
            .iter()
            .map(|certificate| (certificate.digest(), certificate.safety_round()))
            .collect();
        tokio::spawn(async move {
            Self {
                name,
                committee,
                store,
                synchronizer,
                signature_service,
                consensus_round,
                gc_depth,
                proposal_threshold,
                recovery_window,
                rx_primaries,
                rx_header_waiter,
                rx_certificate_waiter,
                rx_proposer,
                tx_consensus,
                tx_proposer,
                gc_round: 0,
                last_voted: HashMap::with_capacity(2 * gc_depth as usize),
                processing: HashMap::with_capacity(2 * gc_depth as usize),
                pending_proposals: HashMap::new(),
                own_recovery: HashMap::new(),
                highest_certificates,
                proposal_round: 1,
                safety_round: 1,
                pending_consensus: HashMap::new(),
                consensus_ready,
                network: ReliableSender::new(),
                cancel_handlers: HashMap::with_capacity(2 * gc_depth as usize),
                mode,
                timeout_delay,
                proposal_timeout_delay,
                first_layer_leaders: HashMap::new(),
                header_supports: HashMap::new(),
                header_quorums: HashSet::new(),
                timer_round: None,
                timed_out_round: None,
                leader_timer: Box::pin(sleep(Duration::from_secs(3600 * 24 * 365))),
                proposal_timer: Box::pin(sleep(Duration::from_millis(proposal_timeout_delay))),
                proposal_timed_out: false,
            }
            .run()
            .await;
        });
    }

    async fn process_own_header(&mut self, header: Header) -> DagResult<()> {
        self.pending_proposals.insert(
            header.id.clone(),
            PendingProposal {
                header: header.clone(),
                votes: VotesAggregator::new(),
            },
        );

        // Broadcast the new header in a reliable manner.
        let addresses = self
            .committee
            .others_primaries(&self.name)
            .iter()
            .map(|(_, x)| x.primary_to_primary)
            .collect();
        let bytes = bincode::serialize(&PrimaryMessage::Header(header.clone()))
            .expect("Failed to serialize our own header");
        let handlers = self.network.broadcast(addresses, Bytes::from(bytes)).await;
        self.cancel_handlers
            .entry(header.safety_round)
            .or_default()
            .extend(handlers);

        // Process the header.
        self.process_header(&header).await
    }

    #[async_recursion]
    async fn process_header(&mut self, header: &Header) -> DagResult<()> {
        ensure!(
            header.safety_round >= self.gc_round,
            DagError::TooOld(header.id.clone(), header.safety_round)
        );
        debug!("Processing {:?}", header);
        // Indicate that we are processing this header.
        self.processing
            .entry(header.height())
            .or_insert_with(HashSet::new)
            .insert(header.id.clone());

        // Ensure we have the parents. If at least one parent is missing, the synchronizer returns an empty
        // vector; it will gather the missing parents (as well as all ancestors) from other nodes and then
        // reschedule processing of this header.
        let parents = self.synchronizer.get_parents(header).await?;
        if parents.is_empty() {
            debug!("Processing of {} suspended: missing parent(s)", header.id);
            return Ok(());
        }

        self.verify_header_parents(header, &parents)?;
        self.observe_header_support(header, &parents).await;

        // Ensure we have the payload. If we don't, the synchronizer will ask our workers to get it, and then
        // reschedule processing of this header once we have it.
        if self.synchronizer.missing_payload(header).await? {
            debug!("Processing of {} suspended: missing payload", header);
            return Ok(());
        }

        // Store the header.
        let bytes = bincode::serialize(header).expect("Failed to serialize header");
        self.store.write(header.id.to_vec(), bytes).await;

        // Check if we can vote for this header.
        if self
            .last_voted
            .entry(header.height())
            .or_insert_with(HashSet::new)
            .insert(header.author)
        {
            // Make a vote and send it to the header's creator.
            let vote = Vote::new(header, &self.name, &mut self.signature_service).await;
            debug!("Created {:?}", vote);
            if vote.origin == self.name {
                self.process_vote(vote)
                    .await
                    .expect("Failed to process our own vote");
            } else {
                let address = self
                    .committee
                    .primary(&header.author)
                    .expect("Author of valid header is not in the committee")
                    .primary_to_primary;
                let bytes = bincode::serialize(&PrimaryMessage::Vote(vote))
                    .expect("Failed to serialize our own vote");
                let handler = self.network.send(address, Bytes::from(bytes)).await;
                self.cancel_handlers
                    .entry(header.safety_round)
                    .or_default()
                    .push(handler);
            }
        }
        Ok(())
    }

    async fn observe_header_support(&mut self, header: &Header, parents: &[Certificate]) {
        if self.mode != Mode::PartialSync || header.round != 1 || header.safety_round <= 1 {
            return;
        }
        let target = header.safety_round - 1;
        if self.header_quorums.contains(&target) {
            return;
        }
        let leader = self.committee.leader(target as usize);
        if !parents
            .iter()
            .any(|parent| parent.origin() == leader && parent.safety_round() == target)
        {
            return;
        }
        let committee = &self.committee;
        let supporters = self.header_supports.entry(target).or_default();
        supporters.insert(header.author);
        let stake: Stake = supporters
            .iter()
            .map(|author| committee.stake(author))
            .sum();
        if stake >= self.committee.quorum_threshold() {
            self.header_quorums.insert(target);
            self.tx_consensus
                .send(ConsensusMessage::HeaderQuorum {
                    safety_round: target,
                })
                .await
                .expect("Failed to deliver header quorum to consensus");
        }
    }

    #[async_recursion]
    async fn process_vote(&mut self, vote: Vote) -> DagResult<()> {
        debug!("Processing {:?}", vote);

        // Add it to the votes' aggregator and try to make a new certificate.
        let proposal = self
            .pending_proposals
            .get_mut(&vote.id)
            .ok_or_else(|| DagError::UnexpectedVote(vote.id.clone()))?;
        if let Some(certificate) = proposal
            .votes
            .append(vote, &self.committee, &proposal.header)?
        {
            self.pending_proposals.remove(&certificate.header.id);
            debug!("Assembled {:?}", certificate);

            // Broadcast the certificate.
            let addresses = self
                .committee
                .others_primaries(&self.name)
                .iter()
                .map(|(_, x)| x.primary_to_primary)
                .collect();
            let bytes = bincode::serialize(&PrimaryMessage::Certificate(certificate.clone()))
                .expect("Failed to serialize our own certificate");
            let handlers = self.network.broadcast(addresses, Bytes::from(bytes)).await;
            self.cancel_handlers
                .entry(certificate.safety_round())
                .or_default()
                .extend(handlers);

            // Process the new certificate.
            self.process_certificate(certificate)
                .await
                .expect("Failed to process valid certificate");
        }
        Ok(())
    }

    #[async_recursion]
    async fn process_certificate(&mut self, certificate: Certificate) -> DagResult<()> {
        ensure!(
            certificate.safety_round() >= self.gc_round,
            DagError::TooOld(certificate.digest(), certificate.safety_round())
        );
        debug!("Processing {:?}", certificate);

        let digest = certificate.digest();
        if self.consensus_ready.contains_key(&digest) {
            return Ok(());
        }
        // 提案可以先使用证书；交付共识仍须等待父证书按序交付。
        self.store_and_update_proposer(&certificate).await;

        // Process the header embedded in the certificate if we haven't already voted for it (if we already
        // voted, it means we already processed it). Since this header got certified, we are sure that all
        // the data it refers to (ie. its payload and its parents) are available. We can thus continue the
        // processing of the certificate even if we don't have them in store right now.
        if !self
            .processing
            .get(&certificate.header.height())
            .map_or_else(|| false, |x| x.contains(&certificate.header.id))
        {
            // This function may still throw an error if the storage fails.
            self.process_header(&certificate.header).await?;
        }

        // Ensure we have all the ancestors of this certificate yet. If we don't, the synchronizer will gather
        // them and trigger re-processing of this certificate.
        if !self.synchronizer.deliver_certificate(&certificate).await? {
            debug!(
                "Processing of {:?} suspended: missing ancestors",
                certificate
            );
            return Ok(());
        }

        self.pending_consensus.insert(digest, certificate);
        self.flush_consensus().await
    }

    async fn store_and_update_proposer(&mut self, certificate: &Certificate) {
        let digest = certificate.digest();
        let bytes = bincode::serialize(certificate).expect("Failed to serialize certificate");
        self.store.write(digest.to_vec(), bytes).await;
        let old_height = (self.safety_round, self.proposal_round);
        let author = certificate.origin();
        let round = certificate.safety_round();
        let highest = self.highest_certificates.get(&author);
        let frontier_changed =
            highest.map_or(true, |current| certificate.height() > current.height());
        let mut parents_changed = frontier_changed;
        if author == self.name
            && round > 0
            && self.recovery_window > 0
            && round
                >= self
                    .safety_round
                    .saturating_sub(self.recovery_window.min(self.gc_depth))
            && (round < self.safety_round
                || highest.map_or(false, |current| certificate.height() < current.height()))
        {
            parents_changed |= self
                .own_recovery
                .insert(digest, Arc::new(certificate.clone()))
                .is_none();
        }
        if frontier_changed {
            self.highest_certificates
                .insert(author, Arc::new(certificate.clone()));
        }
        if self.mode == Mode::PartialSync
            && certificate.round() == 1
            && author == self.committee.leader(round as usize)
        {
            if let std::collections::hash_map::Entry::Vacant(entry) =
                self.first_layer_leaders.entry(round)
            {
                entry.insert(Arc::new(certificate.clone()));
                parents_changed = true;
            }
        }
        self.advance_rounds();
        if parents_changed || old_height != (self.safety_round, self.proposal_round) {
            self.send_parent_update();
        }
    }

    async fn flush_consensus(&mut self) -> DagResult<()> {
        loop {
            let ready = self
                .pending_consensus
                .iter()
                .find(|(_, certificate)| {
                    certificate
                        .header
                        .parents
                        .iter()
                        .all(|parent| self.consensus_ready.contains_key(parent))
                })
                .map(|(digest, _)| digest.clone());
            let Some(digest) = ready else {
                return Ok(());
            };
            let certificate = self
                .pending_consensus
                .get(&digest)
                .expect("pending certificate disappeared")
                .clone();
            let round = certificate.safety_round();
            self.tx_consensus
                .send(ConsensusMessage::Certificate(certificate))
                .await
                .expect("Failed to deliver certificate to consensus");
            self.pending_consensus.remove(&digest);
            self.consensus_ready.insert(digest, round);
        }
    }

    /// 按作者最高证书计权：满足 `pred` 的作者总权重。
    fn stake_where<F: Fn(&Certificate) -> bool>(&self, pred: F) -> Stake {
        self.highest_certificates
            .values()
            .filter(|certificate| pred(certificate))
            .map(|certificate| self.committee.stake(&certificate.origin()))
            .sum()
    }

    /// partial_sync 下离开安全轮 `s` 的额外条件：已有 s 轮 leader 证书或已超时。
    fn leader_ready(&self, s: Round) -> bool {
        match self.mode {
            Mode::Async => true,
            Mode::PartialSync => {
                self.first_layer_leaders.contains_key(&s) || self.timed_out_round == Some(s)
            }
        }
    }

    fn reset_safety_round_timers(&mut self) {
        let now = Instant::now();
        self.proposal_timed_out = false;
        self.proposal_timer
            .as_mut()
            .reset(now + Duration::from_millis(self.proposal_timeout_delay));

        if self.mode == Mode::PartialSync {
            debug!("Started timer for safety round {}", self.safety_round);
            self.timer_round = Some(self.safety_round);
            self.leader_timer
                .as_mut()
                .reset(now + Duration::from_millis(self.timeout_delay));
        }
    }

    fn advance_rounds(&mut self) {
        loop {
            // 大 DAG：当前安全轮已有 2f+1 个节点的提案（最高证书安全轮 ≥ 本地安全轮）则推进，
            // 新安全轮的小 DAG 从提案轮 1 开始。partial_sync 还需等待 leader 证书或超时；
            // 等待期间小 DAG 仍可继续推进提案轮。
            let s = self.safety_round;
            if self.stake_where(|c| c.safety_round() >= s) >= self.committee.quorum_threshold() {
                if self.leader_ready(s) {
                    self.safety_round += 1;
                    self.proposal_round = 1;
                    self.reset_safety_round_timers();
                    continue;
                }
            }

            // 小 DAG：等待当前安全轮的提案计时器到期，各提案轮仍需收齐 k 权重的证书（含自身）。
            let height = (self.safety_round, self.proposal_round);
            let own = self
                .highest_certificates
                .get(&self.name)
                .map_or(false, |c| c.height() >= height);
            if self.proposal_timed_out
                && own
                // && self.proposal_round < MAX_PROPOSAL_ROUNDS
                && self.stake_where(|c| c.height() >= height) >= self.proposal_threshold
            {
                self.proposal_round += 1;
                continue;
            }
            break;
        }
    }

    fn send_parent_update(&self) {
        let floor = self
            .safety_round
            .saturating_sub(self.recovery_window.min(self.gc_depth))
            .max(self.gc_round);
        self.tx_proposer
            .send(Arc::new(ParentUpdate {
                certificates: self.highest_certificates.values().cloned().collect(),
                own_recovery: self
                    .own_recovery
                    .values()
                    .filter(|certificate| certificate.safety_round() >= floor)
                    .cloned()
                    .collect(),
                proposal_round: self.proposal_round,
                safety_round: self.safety_round,
            }))
            .expect("Failed to send parent update");
    }

    fn verify_header_parents(&self, header: &Header, parents: &[Certificate]) -> DagResult<()> {
        let malformed = || DagError::MalformedHeader(header.id.clone());
        ensure!(header.round > 0 && header.safety_round > 0, malformed());

        // ensure!(
        //     header.round <= MAX_PROPOSAL_ROUNDS,
        //     malformed()
        // );

        let safety_floor = header.safety_round - 1;
        let recovery_floor = header
            .safety_round
            .saturating_sub(self.recovery_window.min(self.gc_depth));
        let previous_height = (header.safety_round, header.round - 1);
        let mut safety_authors = HashSet::new();
        let mut proposal_authors = HashSet::new();
        let mut digests = HashSet::new();
        let mut safety_stake: Stake = 0;
        let mut proposal_stake: Stake = 0;
        let mut own_previous = false;
        for parent in parents {
            parent.verify(&self.committee)?;
            let digest = parent.digest();
            ensure!(
                header.parents.contains(&digest) && digests.insert(digest),
                malformed()
            );
            if parent.safety_round() < safety_floor {
                ensure!(
                    parent.origin() == header.author
                        && parent.safety_round() > 0
                        && parent.safety_round() >= recovery_floor,
                    malformed()
                );
                continue;
            }

            let stake = self.committee.stake(&parent.origin());
            if safety_authors.insert(parent.origin()) {
                safety_stake += stake;
            }
            if parent.height() >= previous_height && proposal_authors.insert(parent.origin()) {
                proposal_stake += stake;
                own_previous |= parent.origin() == header.author;
            }
        }
        ensure!(digests.len() == header.parents.len(), malformed());

        // 大 DAG：至少 2f+1 个节点的最高证书安全轮 ≥ header 安全轮 - 1。
        ensure!(
            safety_stake >= self.committee.quorum_threshold(),
            DagError::HeaderRequiresQuorum(header.id.clone())
        );
        // 小 DAG：提案轮 > 1 时需引用上一提案轮的 k 个节点的提案，且包括作者自己的提案。
        if header.round > 1 {
            ensure!(
                own_previous && proposal_stake >= self.proposal_threshold,
                DagError::HeaderRequiresQuorum(header.id.clone())
            );
        }
        Ok(())
    }

    fn sanitize_header(&mut self, header: &Header) -> DagResult<()> {
        ensure!(
            self.gc_round <= header.safety_round,
            DagError::TooOld(header.id.clone(), header.safety_round)
        );

        // Verify the header's signature.
        header.verify(&self.committee)?;

        // TODO [issue #3]: Prevent bad nodes from sending junk headers with high round numbers.

        Ok(())
    }

    fn sanitize_vote(&mut self, vote: &Vote) -> DagResult<()> {
        ensure!(
            vote.safety_round >= self.gc_round,
            DagError::TooOld(vote.digest(), vote.safety_round)
        );
        let proposal = self
            .pending_proposals
            .get(&vote.id)
            .ok_or_else(|| DagError::UnexpectedVote(vote.id.clone()))?;
        ensure!(
            vote.origin == proposal.header.author && vote.height() == proposal.header.height(),
            DagError::UnexpectedVote(vote.id.clone())
        );

        // Verify the vote.
        vote.verify(&self.committee).map_err(DagError::from)
    }

    fn sanitize_certificate(&mut self, certificate: &Certificate) -> DagResult<()> {
        ensure!(
            self.gc_round <= certificate.safety_round(),
            DagError::TooOld(certificate.digest(), certificate.safety_round())
        );

        // Verify the certificate (and the embedded header).
        certificate.verify(&self.committee).map_err(DagError::from)
    }

    // Main loop listening to incoming messages.
    pub async fn run(&mut self) {
        self.reset_safety_round_timers();
        self.advance_rounds();
        loop {
            let result = tokio::select! {
                // We receive here messages from other primaries.
                Some(message) = self.rx_primaries.recv() => {
                    match message {
                        PrimaryMessage::Header(header) => {
                            match self.sanitize_header(&header) {
                                Ok(()) => self.process_header(&header).await,
                                error => error
                            }

                        },
                        PrimaryMessage::Vote(vote) => {
                            match self.sanitize_vote(&vote) {
                                Ok(()) => self.process_vote(vote).await,
                                error => error
                            }
                        },
                        PrimaryMessage::Certificate(certificate) => {
                            match self.sanitize_certificate(&certificate) {
                                Ok(()) =>  self.process_certificate(certificate).await,
                                error => error
                            }
                        },
                        _ => panic!("Unexpected core message")
                    }
                },

                // We receive here loopback headers from the `HeaderWaiter`. Those are headers for which we interrupted
                // execution (we were missing some of their dependencies) and we are now ready to resume processing.
                Some(header) = self.rx_header_waiter.recv() => self.process_header(&header).await,

                // We receive here loopback certificates from the `CertificateWaiter`. Those are certificates for which
                // we interrupted execution (we were missing some of their ancestors) and we are now ready to resume
                // processing.
                Some(certificate) = self.rx_certificate_waiter.recv() => self.process_certificate(certificate).await,

                // We also receive here our new headers created by the `Proposer`.
                Some(header) = self.rx_proposer.recv() => self.process_own_header(header).await,

                () = &mut self.proposal_timer, if !self.proposal_timed_out => {
                    self.proposal_timed_out = true;
                    let old_height = (self.safety_round, self.proposal_round);
                    self.advance_rounds();
                    if old_height != (self.safety_round, self.proposal_round) {
                        self.send_parent_update();
                    }
                    Ok(())
                },

                // partial_sync：安全轮已满足 quorum 但 leader 证书迟迟未到，超时后放行推进。
                () = &mut self.leader_timer, if self.timer_round.is_some() => {
                    let round = self.timer_round.take().expect("timer round checked above");
                    warn!("Timer expired for leader of safety round {}", round);
                    self.timed_out_round = Some(round);
                    let old_height = (self.safety_round, self.proposal_round);
                    self.advance_rounds();
                    if old_height != (self.safety_round, self.proposal_round) {
                        self.send_parent_update();
                    }
                    Ok(())
                },
            };
            match result {
                Ok(()) => (),
                Err(DagError::StoreError(e)) => {
                    error!("{}", e);
                    panic!("Storage failure: killing node.");
                }
                Err(e @ DagError::TooOld(..)) => debug!("{}", e),
                Err(e) => warn!("{}", e),
            }

            // Cleanup internal state.
            let round = self.consensus_round.load(Ordering::Relaxed);
            if round > self.gc_depth {
                let gc_round = round - self.gc_depth;
                if gc_round <= self.gc_round {
                    continue;
                }
                self.last_voted.retain(|(safety, _), _| *safety >= gc_round);
                self.processing.retain(|(safety, _), _| *safety >= gc_round);
                self.pending_consensus
                    .retain(|_, certificate| certificate.safety_round() >= gc_round);
                let pending_parents: HashSet<Digest> = self
                    .pending_consensus
                    .values()
                    .flat_map(|certificate| certificate.header.parents.iter().cloned())
                    .collect();
                self.consensus_ready.retain(|digest, safety_round| {
                    *safety_round >= gc_round || pending_parents.contains(digest)
                });
                self.cancel_handlers.retain(|k, _| k >= &gc_round);
                self.first_layer_leaders
                    .retain(|round, _| *round >= gc_round);
                self.pending_proposals
                    .retain(|_, proposal| proposal.header.safety_round >= gc_round);
                self.own_recovery
                    .retain(|_, certificate| certificate.safety_round() >= gc_round);
                self.header_supports.retain(|round, _| *round >= gc_round);
                self.header_quorums.retain(|round| *round >= gc_round);
                self.gc_round = gc_round;
            }
        }
    }
}
