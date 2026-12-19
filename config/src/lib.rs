// Copyright(C) Facebook, Inc. and its affiliates.
use crypto::{generate_production_keypair, PublicKey, SecretKey};
use log::info;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::fs::{self, OpenOptions};
use std::io::BufWriter;
use std::io::Write as _;
use std::net::SocketAddr;
use thiserror::Error;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proposal_timeout_defaults_to_configured_leader_timeout() {
        let mut config = serde_json::json!({
            "header_size": 32, "max_header_delay": 100, "gc_depth": 50,
            "sync_retry_delay": 5000, "sync_retry_nodes": 3,
            "batch_size": 500000, "max_batch_delay": 20, "timeout_delay": 4200
        });
        let parameters: Parameters = serde_json::from_value(config.clone()).unwrap();
        assert_eq!(parameters.proposal_timeout_delay(), 4200);

        config["proposal_timeout_delay"] = serde_json::json!(1500);
        let parameters: Parameters = serde_json::from_value(config).unwrap();
        assert_eq!(parameters.proposal_timeout_delay(), 1500);
        assert_eq!(parameters.timeout_delay, 4200);
    }

    #[test]
    fn nesting_proposal_defaults_and_validation() {
        let base = serde_json::json!({
            "header_size": 32, "max_header_delay": 100, "gc_depth": 50,
            "sync_retry_delay": 5000, "sync_retry_nodes": 3,
            "batch_size": 500000, "max_batch_delay": 20
        });
        let parameters: Parameters = serde_json::from_value(base.clone()).unwrap();
        assert!(Parameters::default().nesting_proposal);
        assert!(parameters.nesting_proposal);
        for value in [true, false] {
            let mut config = base.clone();
            config["nesting_proposal"] = serde_json::json!(value);
            let parameters: Parameters = serde_json::from_value(config).unwrap();
            assert_eq!(parameters.nesting_proposal, value);
        }
        let mut invalid = base;
        invalid["nesting_proposal"] = serde_json::json!("false");
        assert!(serde_json::from_value::<Parameters>(invalid).is_err());
    }
}

fn default_consensus_mode() -> String { "async".to_string() }
fn default_timeout_delay() -> u64 { 5_000 }
fn default_recovery_window() -> u64 { 4 }

#[derive(Error, Debug)]
pub enum ConfigError {
    #[error("Node {0} is not in the committee")]
    NotInCommittee(PublicKey),

    #[error("Unknown worker id {0}")]
    UnknownWorker(WorkerId),

    #[error("Failed to read config file '{file}': {message}")]
    ImportError { file: String, message: String },

    #[error("Failed to write config file '{file}': {message}")]
    ExportError { file: String, message: String },
}

pub trait Import: DeserializeOwned {
    fn import(path: &str) -> Result<Self, ConfigError> {
        let reader = || -> Result<Self, std::io::Error> {
            let data = fs::read(path)?;
            Ok(serde_json::from_slice(data.as_slice())?)
        };
        reader().map_err(|e| ConfigError::ImportError {
            file: path.to_string(),
            message: e.to_string(),
        })
    }
}

pub trait Export: Serialize {
    fn export(&self, path: &str) -> Result<(), ConfigError> {
        let writer = || -> Result<(), std::io::Error> {
            let file = OpenOptions::new().create(true).write(true).open(path)?;
            let mut writer = BufWriter::new(file);
            let data = serde_json::to_string_pretty(self).unwrap();
            writer.write_all(data.as_ref())?;
            writer.write_all(b"\n")?;
            Ok(())
        };
        writer().map_err(|e| ConfigError::ExportError {
            file: path.to_string(),
            message: e.to_string(),
        })
    }
}

pub type Stake = u32;
pub type WorkerId = u32;

fn default_nesting_proposal() -> bool {
    true
}

#[derive(Deserialize, Clone)]
pub struct Parameters {
    /// The preferred header size. The primary creates a new header when it has enough parents and
    /// enough batches' digests to reach `header_size`. Denominated in bytes.
    pub header_size: usize,
    /// The maximum delay that the primary waits between generating two headers, even if the header
    /// did not reach `max_header_size`. Denominated in ms.
    pub max_header_delay: u64,
    /// 协议选主模式：async 使用模拟币事后选主，partial_sync 使用预先轮转选主。
    #[serde(default = "default_consensus_mode")]
    pub consensus_mode: String,
    /// partial_sync 的 Leader 超时，单位毫秒。
    #[serde(default = "default_timeout_delay")]
    pub timeout_delay: u64,
    /// 提案轮超时，单位毫秒。省略时沿用 timeout_delay。
    #[serde(default)]
    pub proposal_timeout_delay: Option<u64>,
    /// The depth of the garbage collection (Denominated in number of safety rounds).
    pub gc_depth: u64,
    /// 嵌套提案默认开启（k = 1）；关闭时 k 为委员会节点总数。
    #[serde(default = "default_nesting_proposal")]
    pub nesting_proposal: bool,
    /// 补引回看窗口 w，以安全轮计，实际窗口受 gc_depth 限制。
    #[serde(default = "default_recovery_window")]
    pub recovery_window: u64,
    /// The delay after which the synchronizer retries to send sync requests. Denominated in ms.
    pub sync_retry_delay: u64,
    /// Determine with how many nodes to sync when re-trying to send sync-request. These nodes
    /// are picked at random from the committee.
    pub sync_retry_nodes: usize,
    /// The preferred batch size. The workers seal a batch of transactions when it reaches this size.
    /// Denominated in bytes.
    pub batch_size: usize,
    /// The delay after which the workers seal a batch of transactions, even if `max_batch_size`
    /// is not reached. Denominated in ms.
    pub max_batch_delay: u64,
}

impl Default for Parameters {
    fn default() -> Self {
        Self {
            header_size: 1_000,
            max_header_delay: 100,
            consensus_mode: default_consensus_mode(),
            timeout_delay: default_timeout_delay(),
            proposal_timeout_delay: None,
            gc_depth: 50,
            nesting_proposal: default_nesting_proposal(),
            recovery_window: default_recovery_window(),
            sync_retry_delay: 5_000,
            sync_retry_nodes: 3,
            batch_size: 500_000,
            max_batch_delay: 100,
        }
    }
}

impl Import for Parameters {}

impl Parameters {
    pub fn proposal_timeout_delay(&self) -> u64 {
        self.proposal_timeout_delay.unwrap_or(self.timeout_delay)
    }

    pub fn log(&self) {
        info!("Header size set to {} B", self.header_size);
        info!("Max header delay set to {} ms", self.max_header_delay);
        info!("Consensus mode set to {}", self.consensus_mode);
        info!("Leader timeout delay set to {} ms", self.timeout_delay);
        info!("Proposal timeout delay set to {} ms", self.proposal_timeout_delay());
        info!("Garbage collection depth set to {} safety rounds", self.gc_depth);
        info!("Nesting proposal set to {}", self.nesting_proposal);
        info!("Recovery window set to {} safety rounds", self.recovery_window);
        info!("Sync retry delay set to {} ms", self.sync_retry_delay);
        info!("Sync retry nodes set to {} nodes", self.sync_retry_nodes);
        info!("Batch size set to {} B", self.batch_size);
        info!("Max batch delay set to {} ms", self.max_batch_delay);
    }
}

#[derive(Clone, Deserialize)]
pub struct PrimaryAddresses {
    /// Address to receive messages from other primaries (WAN).
    pub primary_to_primary: SocketAddr,
    /// Address to receive messages from our workers (LAN).
    pub worker_to_primary: SocketAddr,
}

#[derive(Clone, Deserialize, Eq, Hash, PartialEq)]
pub struct WorkerAddresses {
    /// Address to receive client transactions (WAN).
    pub transactions: SocketAddr,
    /// Address to receive messages from other workers (WAN).
    pub worker_to_worker: SocketAddr,
    /// Address to receive messages from our primary (LAN).
    pub primary_to_worker: SocketAddr,
}

#[derive(Clone, Deserialize)]
pub struct Authority {
    /// The voting power of this authority.
    pub stake: Stake,
    /// The network addresses of the primary.
    pub primary: PrimaryAddresses,
    /// Map of workers' id and their network addresses.
    pub workers: HashMap<WorkerId, WorkerAddresses>,
}

#[derive(Clone, Deserialize)]
pub struct Committee {
    pub authorities: BTreeMap<PublicKey, Authority>,
}

impl Import for Committee {}

impl Committee {
    /// Returns the number of authorities.
    pub fn size(&self) -> usize {
        self.authorities.len()
    }

    /// Return the stake of a specific authority.
    pub fn stake(&self, name: &PublicKey) -> Stake {
        self.authorities.get(name).map_or_else(|| 0, |x| x.stake)
    }

    /// Returns the stake of all authorities except `myself`.
    pub fn others_stake(&self, myself: &PublicKey) -> Vec<(PublicKey, Stake)> {
        self.authorities
            .iter()
            .filter(|(name, _)| name != &myself)
            .map(|(name, authority)| (*name, authority.stake))
            .collect()
    }

    /// Returns the stake required to reach a quorum (2f+1).
    pub fn quorum_threshold(&self) -> Stake {
        // If N = 3f + 1 + k (0 <= k < 3)
        // then (2 N + 3) / 3 = 2f + 1 + (2k + 2)/3 = 2f + 1 + k = N - f
        let total_votes: Stake = self.authorities.values().map(|x| x.stake).sum();
        2 * total_votes / 3 + 1
    }

    /// Returns the stake required to reach availability (f+1).
    pub fn validity_threshold(&self) -> Stake {
        // If N = 3f + 1 + k (0 <= k < 3)
        // then (N + 2) / 3 = f + 1 + k/3 = f + 1
        let total_votes: Stake = self.authorities.values().map(|x| x.stake).sum();
        (total_votes + 2) / 3
    }

    /// Only the nested proposal threshold depends on this switch, not the safety quorum.
    pub fn proposal_threshold(&self, nesting_proposal: bool) -> Stake {
        if nesting_proposal {
            1
        } else {
            self.size() as Stake
        }
    }

    /// Returns the stake required for robust anchor support (f+1).
    pub fn robust_support_threshold(&self) -> Stake {
        self.validity_threshold()
    }

    /// 证书所需投票权重：提案轮首轮沿用 2f+1，非首轮快速提案只需 f+1。
    pub fn certificate_threshold(&self, round: u64) -> Stake {
        match round {
            0 | 1 => self.quorum_threshold(),
            _ => self.validity_threshold(),
        }
    }

    /// Returns the stake required to skip an anchor (2f+1).
    pub fn skip_threshold(&self) -> Stake {
        self.quorum_threshold()
    }

    /// Returns a leader node in a round-robin fashion.
    pub fn leader(&self, seed: usize) -> PublicKey {
        let mut keys: Vec<_> = self.authorities.keys().cloned().collect();
        keys.sort();
        keys[seed % self.size()]
    }

    /// Returns the primary addresses of the target primary.
    pub fn primary(&self, to: &PublicKey) -> Result<PrimaryAddresses, ConfigError> {
        self.authorities
            .get(to)
            .map(|x| x.primary.clone())
            .ok_or_else(|| ConfigError::NotInCommittee(*to))
    }

    /// Returns the addresses of all primaries except `myself`.
    pub fn others_primaries(&self, myself: &PublicKey) -> Vec<(PublicKey, PrimaryAddresses)> {
        self.authorities
            .iter()
            .filter(|(name, _)| name != &myself)
            .map(|(name, authority)| (*name, authority.primary.clone()))
            .collect()
    }

    /// Returns the addresses of a specific worker (`id`) of a specific authority (`to`).
    pub fn worker(&self, to: &PublicKey, id: &WorkerId) -> Result<WorkerAddresses, ConfigError> {
        self.authorities
            .iter()
            .find(|(name, _)| name == &to)
            .map(|(_, authority)| authority)
            .ok_or_else(|| ConfigError::NotInCommittee(*to))?
            .workers
            .iter()
            .find(|(worker_id, _)| worker_id == &id)
            .map(|(_, worker)| worker.clone())
            .ok_or_else(|| ConfigError::NotInCommittee(*to))
    }

    /// Returns the addresses of all our workers.
    pub fn our_workers(&self, myself: &PublicKey) -> Result<Vec<WorkerAddresses>, ConfigError> {
        self.authorities
            .iter()
            .find(|(name, _)| name == &myself)
            .map(|(_, authority)| authority)
            .ok_or_else(|| ConfigError::NotInCommittee(*myself))?
            .workers
            .values()
            .cloned()
            .map(Ok)
            .collect()
    }

    /// Returns the addresses of all workers with a specific id except the ones of the authority
    /// specified by `myself`.
    pub fn others_workers(
        &self,
        myself: &PublicKey,
        id: &WorkerId,
    ) -> Vec<(PublicKey, WorkerAddresses)> {
        self.authorities
            .iter()
            .filter(|(name, _)| name != &myself)
            .filter_map(|(name, authority)| {
                authority
                    .workers
                    .iter()
                    .find(|(worker_id, _)| worker_id == &id)
                    .map(|(_, addresses)| (*name, addresses.clone()))
            })
            .collect()
    }
}

#[derive(Serialize, Deserialize)]
pub struct KeyPair {
    /// The node's public key (and identifier).
    pub name: PublicKey,
    /// The node's secret key.
    pub secret: SecretKey,
}

impl Import for KeyPair {}
impl Export for KeyPair {}

impl KeyPair {
    pub fn new() -> Self {
        let (name, secret) = generate_production_keypair();
        Self { name, secret }
    }
}

impl Default for KeyPair {
    fn default() -> Self {
        Self::new()
    }
}
