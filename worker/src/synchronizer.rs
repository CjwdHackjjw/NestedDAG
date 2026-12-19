// Copyright(C) Facebook, Inc. and its affiliates.
use crate::worker::{Round, SerializedBatchDigestMessage, WorkerMessage};
use bytes::Bytes;
use config::{Committee, WorkerId};
use crypto::{Digest, PublicKey};
use tokio::task::JoinSet;
use log::{debug, error};
use network::SimpleSender;
use primary::{PrimaryWorkerMessage, WorkerPrimaryMessage};
use std::collections::HashMap;
use store::{Store, StoreError};
use tokio::sync::mpsc::{channel, Receiver, Sender};

#[cfg(test)]
#[path = "tests/synchronizer_tests.rs"]
pub mod synchronizer_tests;

pub struct Synchronizer {
    name: PublicKey,
    id: WorkerId,
    committee: Committee,
    store: Store,
    gc_depth: Round,
    rx_message: Receiver<PrimaryWorkerMessage>,
    tx_digest: Sender<SerializedBatchDigestMessage>,
    network: SimpleSender,
    round: Round,
    pending: HashMap<Digest, (Round, Sender<()>)>,
}

impl Synchronizer {
    pub fn spawn(
        name: PublicKey,
        id: WorkerId,
        committee: Committee,
        store: Store,
        gc_depth: Round,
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

    async fn waiter(
        digest: Digest,
        mut store: Store,
        mut cancel: Receiver<()>,
    ) -> Result<Option<Digest>, StoreError> {
        tokio::select! {
            result = store.notify_read(digest.to_vec()) => result.map(|_| Some(digest)),
            _ = cancel.recv() => Ok(None),
        }
    }

    async fn report_batch(&self, digest: Digest) {
        let message = WorkerPrimaryMessage::OthersBatch(digest, self.id);
        let serialized = bincode::serialize(&message).expect("Failed to serialize batch digest");
        self.tx_digest
            .send(serialized)
            .await
            .expect("Failed to send digest");
    }

    async fn run(&mut self) {
        let mut waiting = JoinSet::new();
        loop {
            tokio::select! {
                message = self.rx_message.recv() => match message {
                    None => break,
                    Some(PrimaryWorkerMessage::Synchronize(digests, target)) => {
                        let address = match self.committee.worker(&target, &self.id) {
                            Ok(worker) => worker.worker_to_worker,
                            Err(e) => { error!("Unknown batch source: {}", e); continue; }
                        };
                        let mut missing = Vec::new();
                        for digest in digests {
                            if self.pending.contains_key(&digest) {
                                debug!("batch_sync stage=already_pending source={} digest={}", target, digest);
                                continue;
                            }
                            debug!("batch_sync stage=worker_lookup source={} digest={}", target, digest);
                            match self.store.read_traced(digest.to_vec(), "synchronizer", &digest).await {
                                Ok(Some(_)) => {
                                    debug!("batch_sync stage=local_hit digest={}", digest);
                                    self.report_batch(digest).await;
                                }
                                Ok(None) => {
                                    debug!("batch_sync stage=request_needed source={} digest={}", target, digest);
                                    let (tx, rx) = channel(1);
                                    self.pending.insert(digest.clone(), (self.round, tx));
                                    // A waiter can own a Store queue slot while this loop awaits another read.
                                    waiting.spawn(Self::waiter(digest.clone(), self.store.clone(), rx));
                                    missing.push(digest);
                                }
                                Err(e) => error!("{}", e),
                            }
                        }
                        if !missing.is_empty() {
                            debug!("Requesting {} missing batches from {}", missing.len(), target);
                            let message = WorkerMessage::BatchRequest(missing, self.name);
                            let bytes = bincode::serialize(&message).expect("Failed to serialize batch request");
                            self.network.send(address, Bytes::from(bytes)).await;
                        }
                    }
                    Some(PrimaryWorkerMessage::Cleanup(round)) => {
                        self.round = round;
                        if round >= self.gc_depth {
                            // Dropping the last sender cancels the corresponding store waiter.
                            let cutoff = round - self.gc_depth;
                            self.pending.retain(|_, (r, _)| *r > cutoff);
                        }
                    }
                },
                Some(result) = waiting.join_next() => match result.expect("Batch sync waiter panicked") {
                    Ok(Some(digest)) => {
                        debug!("batch_sync stage=worker_store_ready digest={}", digest);
                        self.pending.remove(&digest);
                        self.report_batch(digest).await;
                    }
                    Ok(None) => (),
                    Err(e) => error!("{}", e),
                },
            }
        }
    }
}
