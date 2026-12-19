// Copyright(C) Facebook, Inc. and its affiliates.
use crate::error::{DagError, DagResult};
use crate::messages::{Certificate, Header, Vote};
use config::{Committee, Stake};
use crypto::{PublicKey, Signature};
use std::collections::HashSet;

/// Aggregates votes for a particular header into a certificate.
pub struct VotesAggregator {
    weight: Stake,
    votes: Vec<(PublicKey, Signature)>,
    used: HashSet<PublicKey>,
}

impl VotesAggregator {
    pub fn new() -> Self {
        Self {
            weight: 0,
            votes: Vec::new(),
            used: HashSet::new(),
        }
    }

    pub fn append(
        &mut self,
        vote: Vote,
        committee: &Committee,
        header: &Header,
    ) -> DagResult<Option<Certificate>> {
        let author = vote.author;

        // Ensure it is the first time this authority votes.
        ensure!(self.used.insert(author), DagError::AuthorityReuse(author));

        self.votes.push((author, vote.signature));
        self.weight += committee.stake(&author);
        // 提案轮首轮需要 2f+1，非首轮快速提案只需 f+1。
        if self.weight >= committee.certificate_threshold(header.round) {
            self.weight = 0; // Ensures quorum is only reached once.
            return Ok(Some(Certificate {
                header: header.clone(),
                votes: self.votes.clone(),
            }));
        }
        Ok(None)
    }
}

// Certificate aggregation is no longer needed because Core tracks the highest certificate per author.
//     weight: Stake,
//     used: HashSet<PublicKey>,
// }

// impl CertificatesAggregator {
//     pub fn new() -> Self {
//         Self { weight: 0, used: HashSet::new() }
//     }

//     /// Returns false for replays and equivocations by an already counted author.
//     pub fn append(&mut self, certificate: &Certificate, committee: &Committee) -> bool {
//         if !self.used.insert(certificate.origin()) {
//             return false;
//         }
//         self.weight += committee.stake(&certificate.origin());
//         true
//     }

//     pub fn can_advance(&self, name: &PublicKey, committee: &Committee) -> bool {
//         self.used.contains(name) && self.weight >= committee.validity_threshold()
//     }
// }
