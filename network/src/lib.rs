// Copyright(C) Facebook, Inc. and its affiliates.
mod error;
mod receiver;
mod reliable_sender;
mod simple_sender;

#[cfg(test)]
#[path = "tests/common.rs"]
pub mod common;

pub use crate::receiver::{MessageHandler, Receiver, Writer};
pub use crate::reliable_sender::{CancelHandler, ReliableSender};
pub use crate::simple_sender::SimpleSender;

use std::collections::HashSet;
use std::net::SocketAddr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::Instant;

/// A partition window and its cross-group destinations.
#[derive(Clone, Default)]
pub struct LocalPartition {
    window: Option<(Instant, Instant)>,
    peers: HashSet<SocketAddr>,
    peer_ports: HashSet<u16>,
}

impl LocalPartition {
    pub fn from_env() -> Self {
        let Ok(config) = std::env::var("NESTEDDAG_LOCAL_PARTITION") else {
            return Self::default();
        };
        let mut fields = config.split(',');
        let start = fields.next().expect("Missing partition start");
        let duration_ms: u64 = fields.next().expect("Missing partition duration")
            .parse().expect("Invalid partition duration");
        let mut peers = HashSet::new();
        let mut peer_ports = HashSet::new();
        for peer in fields {
            if let Ok(address) = peer.parse() {
                peers.insert(address);
            } else {
                peer_ports.insert(peer.parse().expect("Invalid partition peer"));
            }
        }
        let now = Instant::now();
        let elapsed = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let start = Duration::from_millis(start.parse().expect("Invalid partition start"));
        let end = start + Duration::from_millis(duration_ms);
        let window = (end > elapsed).then(|| (
            now + start.saturating_sub(elapsed),
            now + (end - elapsed),
        ));
        Self { window, peers, peer_ports }
    }

    pub fn split(&self, addresses: Vec<SocketAddr>) -> (Vec<SocketAddr>, Vec<SocketAddr>) {
        let now = Instant::now();
        self.split_at(addresses, now)
    }

    fn split_at(&self, addresses: Vec<SocketAddr>, now: Instant) -> (Vec<SocketAddr>, Vec<SocketAddr>) {
        if self.window.map_or(false, |(start, end)| start <= now && now < end) {
            addresses.into_iter().partition(|addr| {
                !(self.peers.contains(addr)
                    || (addr.ip().is_loopback() && self.peer_ports.contains(&addr.port())))
            })
        } else {
            (addresses, Vec::new())
        }
    }

    pub fn has_healed(&self) -> bool {
        self.window.map_or(false, |(_, end)| Instant::now() >= end)
    }

    pub async fn wait_until_healed(&self) {
        match self.window {
            Some((_, end)) => tokio::time::sleep_until(end).await,
            None => std::future::pending().await,
        }
    }
}

#[cfg(test)]
mod partition_tests {
    use super::*;

    #[test]
    fn broadcast_keeps_same_group_recipients_throughout_the_window() {
        let same: SocketAddr = "127.0.0.1:3001".parse().unwrap();
        let other: SocketAddr = "127.0.0.1:3002".parse().unwrap();
        let before = Instant::now();
        let start = before + Duration::from_secs(1);
        let end = start + Duration::from_secs(1);
        let partition = LocalPartition {
            window: Some((start, end)),
            peers: std::iter::once(other).collect(),
            peer_ports: HashSet::new(),
        };
        let peers = vec![same, other];
        assert_eq!(partition.split_at(peers.clone(), before), (peers.clone(), vec![]));
        assert_eq!(partition.split_at(peers.clone(), start), (vec![same], vec![other]));
        assert_eq!(partition.split_at(peers.clone(), end), (peers, vec![]));
    }
}
