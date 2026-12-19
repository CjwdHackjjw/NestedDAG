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

pub fn partition_epoch() -> Option<tokio::time::Instant> {
    let epoch_ms: u64 = std::env::var("BLIPS_EPOCH_MS").ok()?.parse()
        .expect("Invalid BLIPS_EPOCH_MS");
    let epoch = Duration::from_millis(epoch_ms);
    let wall_time = SystemTime::now().duration_since(UNIX_EPOCH)
        .expect("System clock is before the Unix epoch");
    let now = Instant::now();
    Some(if epoch <= wall_time {
        now.checked_sub(wall_time - epoch).expect("Partition epoch is too far in the past")
    } else {
        now.checked_add(epoch - wall_time).expect("Partition epoch is too far in the future")
    })
}

use std::collections::HashSet;
use std::net::SocketAddr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::Instant;

#[derive(Clone, Default)]
pub struct LocalPartition(Vec<PartitionWindow>);

#[derive(Clone)]
struct PartitionWindow {
    start: Instant,
    end: Instant,
    peers: HashSet<SocketAddr>,
    peer_ports: HashSet<u16>,
}

impl LocalPartition {
    pub fn from_env() -> Self {
        let Ok(config) = std::env::var("BLIPS_LOCAL_PARTITION")
            .or_else(|_| std::env::var("NESTEDDAG_LOCAL_PARTITION")) else {
            return Self::default();
        };
        let wall = SystemTime::now().duration_since(UNIX_EPOCH).expect("Invalid system clock");
        let now = Instant::now();
        let mut windows = Vec::new();
        for entry in config.split(';') {
            let mut fields = entry.split(',');
            let start = Duration::from_millis(fields.next().unwrap().parse().expect("Invalid partition start"));
            let duration = Duration::from_millis(fields.next().expect("Missing duration").parse().expect("Invalid duration"));
            let end = start + duration;
            if end <= wall { continue; }
            let mut peers = HashSet::new();
            let mut peer_ports = HashSet::new();
            for peer in fields {
                if let Ok(addr) = peer.parse() { peers.insert(addr); }
                else { peer_ports.insert(peer.parse().expect("Invalid partition peer")); }
            }
            windows.push(PartitionWindow { start: now + start.saturating_sub(wall), end: now + (end - wall), peers, peer_ports });
        }
        Self(windows)
    }

    pub fn blocked_until(&self, addr: &SocketAddr, now: Instant) -> Option<Instant> {
        self.0.iter().filter(|w| w.start <= now && now < w.end &&
            (w.peers.contains(addr) || (addr.ip().is_loopback() && w.peer_ports.contains(&addr.port()))))
            .map(|w| w.end).max()
    }

    pub fn split(&self, addresses: Vec<SocketAddr>) -> (Vec<SocketAddr>, Vec<SocketAddr>) {
        self.split_at(addresses, Instant::now())
    }

    fn split_at(&self, addresses: Vec<SocketAddr>, now: Instant) -> (Vec<SocketAddr>, Vec<SocketAddr>) {
        addresses.into_iter().partition(|addr| self.blocked_until(addr, now).is_none())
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
        let partition = LocalPartition(vec![PartitionWindow {
            start, end,
            peers: std::iter::once(other).collect(),
            peer_ports: HashSet::new(),
        }]);
        let peers = vec![same, other];
        assert_eq!(partition.split_at(peers.clone(), before), (peers.clone(), vec![]));
        assert_eq!(partition.split_at(peers.clone(), start), (vec![same], vec![other]));
        assert_eq!(partition.split_at(peers.clone(), end), (peers, vec![]));
    }
}
