// Copyright(C) Facebook, Inc. and its affiliates.
use crate::worker::{Round, SerializedBatchDigestMessage, WorkerMessage};
use bytes::Bytes;
use config::{Committee, WorkerId};
use crypto::{Digest, PublicKey};
use log::{debug, error};
use network::SimpleSender;
use primary::{PrimaryWorkerMessage, WorkerPrimaryMessage};
use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};
use store::{Store, StoreError};
use tokio::sync::mpsc::{channel, Receiver, Sender};
use tokio::task::{Id, JoinSet};
use tokio::time::{sleep, Duration, Instant};

#[cfg(test)]
#[path = "tests/synchronizer_tests.rs"]
pub mod synchronizer_tests;

/// Resolution of the timer managing retrials of sync requests (in ms).
const TIMER_RESOLUTION: u64 = 1_000;

// The `Synchronizer` is responsible to keep the worker in sync with the others.
pub struct Synchronizer {
    /// The public key of this authority.
    name: PublicKey,
    /// The id of this worker.
    id: WorkerId,
    /// The committee information.
    committee: Committee,
    // The persistent storage.
    store: Store,
    /// The depth of the garbage collection.
    gc_depth: Round,
    /// The delay to wait before re-trying to send sync requests.
    sync_retry_delay: u64,
    /// Determine with how many nodes to sync when re-trying to send sync-requests. These nodes
    /// are picked at random from the committee.
    sync_retry_nodes: usize,
    /// Input channel to receive the commands from the primary.
    rx_message: Receiver<PrimaryWorkerMessage>,
    /// Output channel for recovered digests sent back to the local primary.
    tx_digest: Sender<SerializedBatchDigestMessage>,
    /// A network sender to send requests to the other workers.
    network: SimpleSender,
    /// Loosely keep track of the primary's round number (only used for cleanup).
    round: Round,
    /// Keeps the digests (of batches) that are waiting to be processed by the primary. Their
    /// processing will resume when we get the missing batches in the store or we no longer need them.
    /// It also keeps the round number and a timestamp (`u128`) of each request we sent.
    pending: HashMap<Digest, (Round, Sender<()>, u128, Id)>,
}

impl Synchronizer {
    #[allow(clippy::too_many_arguments)]
    pub fn spawn(
        name: PublicKey,
        id: WorkerId,
        committee: Committee,
        store: Store,
        gc_depth: Round,
        sync_retry_delay: u64,
        sync_retry_nodes: usize,
        rx_message: Receiver<PrimaryWorkerMessage>,
        tx_digest: Sender<SerializedBatchDigestMessage>,
    ) {
        tokio::spawn(async move {
            Self {
                name,
                id,
                committee,
                store,
                gc_depth,
                sync_retry_delay,
                sync_retry_nodes,
                rx_message,
                tx_digest,
                network: SimpleSender::new(),
                round: Round::default(),
                pending: HashMap::new(),
            }
            .run()
            .await;
        });
    }

    /// Helper function. It waits for a batch to become available in the storage
    /// and then delivers its digest.
    async fn waiter(
        missing: Digest,
        mut store: Store,
        mut handler: Receiver<()>,
    ) -> Result<bool, StoreError> {
        tokio::select! {
            result = store.notify_read(missing.to_vec()) => result.map(|_| true),
            _ = handler.recv() => Ok(false),
        }
    }

    async fn report_batch(&self, digest: Digest) {
        let message = WorkerPrimaryMessage::OthersBatch(digest, self.id);
        let bytes = bincode::serialize(&message).expect("Failed to serialize batch digest");
        self.tx_digest
            .send(bytes)
            .await
            .expect("Failed to send digest");
    }

    /// Main loop listening to the primary's messages.
    async fn run(&mut self) {
        let mut waiting = JoinSet::new();

        let timer = sleep(Duration::from_millis(TIMER_RESOLUTION));
        tokio::pin!(timer);

        loop {
            tokio::select! {
                // Handle primary's messages.
                message = self.rx_message.recv() => match message {
                    None => break,
                    Some(PrimaryWorkerMessage::Synchronize(digests, target)) => {
                        let now = SystemTime::now()
                            .duration_since(UNIX_EPOCH)
                            .expect("Failed to measure time")
                            .as_millis();

                        let mut missing = Vec::new();
                        for digest in digests {
                            // Ensure we do not send twice the same sync request.
                            if self.pending.contains_key(&digest) {
                                continue;
                            }

                            // Check if we received the batch in the meantime.
                            match self.store.read(digest.to_vec()).await {
                                Ok(None) => {
                                    missing.push(digest.clone());
                                    debug!("Requesting sync for batch {}", digest);
                                },
                                Ok(Some(_)) => {
                                    self.report_batch(digest).await;
                                    continue;
                                },
                                Err(e) => {
                                    error!("{}", e);
                                    continue;
                                }
                            }

                            // Add the digest to the waiter.
                            let (tx_cancel, rx_cancel) = channel(1);
                            let store = self.store.clone();
                            let key = digest.clone();
                            let task = waiting.spawn(async move {
                                let result = Self::waiter(key.clone(), store, rx_cancel).await;
                                (key, result)
                            });
                            self.pending.insert(digest, (self.round, tx_cancel, now, task.id()));
                        }

                        if missing.is_empty() {
                            continue;
                        }
                        // Send sync request to a single node. If this fails, we will send it
                        // to other nodes when a timer times out.
                        let address = match self.committee.worker(&target, &self.id) {
                            Ok(address) => address.worker_to_worker,
                            Err(e) => {
                                error!("The primary asked us to sync with an unknown node: {}", e);
                                continue;
                            }
                        };
                        let message = WorkerMessage::BatchRequest(missing, self.name);
                        let serialized = bincode::serialize(&message).expect("Failed to serialize our own message");
                        self.network.send(address, Bytes::from(serialized)).await;
                    },
                    Some(PrimaryWorkerMessage::Cleanup(round)) => {
                        // Keep track of the primary's round number.
                        self.round = round;

                        // Cleanup internal state.
                        if self.round < self.gc_depth {
                            continue;
                        }

                        let gc_round = self.round - self.gc_depth;
                        self.pending.retain(|_, (round, _, _, _)| *round > gc_round);
                    }
                },

                Some(result) = waiting.join_next_with_id() => match result {
                    Ok((id, (digest, result))) => {
                        if self.pending.get(&digest).map(|entry| entry.3) == Some(id) {
                            self.pending.remove(&digest);
                            match result {
                                Ok(true) => self.report_batch(digest).await,
                                Ok(false) => (),
                                Err(e) => error!("Batch sync waiter failed for {}: {}", digest, e),
                            }
                        }
                    }
                    Err(e) => {
                        let id = e.id();
                        self.pending.retain(|_, entry| entry.3 != id);
                        error!("Batch sync waiter failed: {}", e);
                    }
                },

                // Triggers on timer's expiration.
                () = &mut timer => {
                    // We optimistically sent sync requests to a single node. If this timer triggers,
                    // it means we were wrong to trust it. We are done waiting for a reply and we now
                    // broadcast the request to a bunch of other nodes (selected at random).
                    let now = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .expect("Failed to measure time")
                        .as_millis();

                    let mut retry = Vec::new();
                    for (digest, (_, _, timestamp, _)) in &self.pending {
                        if timestamp + (self.sync_retry_delay as u128) < now {
                            debug!("Requesting sync for batch {} (retry)", digest);
                            retry.push(digest.clone());
                        }
                    }
                    if !retry.is_empty() {
                        let addresses = self.committee
                            .others_workers(&self.name, &self.id)
                            .iter().map(|(_, address)| address.worker_to_worker)
                            .collect();
                        let message = WorkerMessage::BatchRequest(retry, self.name);
                        let serialized = bincode::serialize(&message).expect("Failed to serialize our own message");
                        self.network
                            .lucky_broadcast(addresses, Bytes::from(serialized), self.sync_retry_nodes)
                            .await;
                    }

                    // Reschedule the timer.
                    timer.as_mut().reset(Instant::now() + Duration::from_millis(TIMER_RESOLUTION));
                },
            }
        }
    }
}
