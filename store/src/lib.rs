// Copyright(C) Facebook, Inc. and its affiliates.
use std::collections::{HashMap, VecDeque};
use std::fmt::Display;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Instant;
use tokio::sync::mpsc::{channel, Sender};
use tokio::sync::oneshot;

#[cfg(test)]
#[path = "tests/store_tests.rs"]
pub mod store_tests;

pub type StoreError = rocksdb::Error;
type StoreResult<T> = Result<T, StoreError>;

type Key = Vec<u8>;
type Value = Vec<u8>;

const READ_LOG_TARGET: &str = "store::batch_read";
const CONSUMER_LOG_TARGET: &str = "store::consumer";
static NEXT_READ_ID: AtomicU64 = AtomicU64::new(1);

struct ReadTrace {
    id: u64,
    caller: &'static str,
    digest: String,
    queued_at: Instant,
}

enum StoreCommand {
    Write(Key, Value),
    Read(Key, oneshot::Sender<StoreResult<Option<Value>>>),
    TracedRead(Key, oneshot::Sender<StoreResult<Option<Value>>>, ReadTrace),
    NotifyRead(Key, oneshot::Sender<StoreResult<Value>>),
}

struct StoreThread(Option<JoinHandle<()>>);

impl Drop for StoreThread {
    fn drop(&mut self) {
        if let Some(thread) = self.0.take() {
            if thread.join().is_err() {
                log::error!("Store consumer thread panicked");
            }
        }
    }
}

#[derive(Clone)]
pub struct Store {
    // Field drop order closes the queue before the last handle joins the consumer.
    channel: Sender<StoreCommand>,
    _consumer: Arc<StoreThread>,
}

impl Store {
    pub fn new(path: &str) -> StoreResult<Self> {
        let db = rocksdb::DB::open_default(path)?;
        let mut obligations = HashMap::<_, VecDeque<oneshot::Sender<_>>>::new();
        let (tx, mut rx) = channel(100);
        let path = path.to_owned();
        // Keep synchronous RocksDB operations off the runtime that drives the producers.
        let consumer = std::thread::spawn(move || {
            let mut command_id = 0_u64;
            while let Some(command) = rx.blocking_recv() {
                command_id += 1;
                let operation = match &command {
                    StoreCommand::Write(..) => "write",
                    StoreCommand::Read(..) => "read",
                    StoreCommand::TracedRead(..) => "traced_read",
                    StoreCommand::NotifyRead(..) => "notify_read",
                };
                log::debug!(target: CONSUMER_LOG_TARGET,
                    "store_consumer stage=dequeued path={} cmd={} op={}", path, command_id, operation);
                match command {
                    StoreCommand::Write(key, value) => {
                        log::debug!(target: CONSUMER_LOG_TARGET,
                            "store_consumer stage=put_start path={} cmd={} value_bytes={}",
                            path, command_id, value.len());
                        let started = Instant::now();
                        let result = db.put(&key, &value);
                        log::debug!(target: CONSUMER_LOG_TARGET,
                            "store_consumer stage=put_done path={} cmd={} db_us={} result={:?}",
                            path, command_id, started.elapsed().as_micros(), result);
                        if let Some(mut senders) = obligations.remove(&key) {
                            log::debug!(target: CONSUMER_LOG_TARGET,
                                "store_consumer stage=notify_waiters path={} cmd={} count={}",
                                path, command_id, senders.len());
                            while let Some(s) = senders.pop_front() {
                                let _ = s.send(Ok(value.clone()));
                            }
                        }
                    }
                    StoreCommand::Read(key, sender) => {
                        log::debug!(target: CONSUMER_LOG_TARGET,
                            "store_consumer stage=read_get_start path={} cmd={}", path, command_id);
                        let started = Instant::now();
                        let response = db.get(&key);
                        log::debug!(target: CONSUMER_LOG_TARGET,
                            "store_consumer stage=read_get_done path={} cmd={} db_us={} ok={}",
                            path, command_id, started.elapsed().as_micros(), response.is_ok());
                        let _ = sender.send(response);
                    }
                    StoreCommand::TracedRead(key, sender, trace) => {
                        log::debug!(target: CONSUMER_LOG_TARGET,
                            "store_consumer stage=read_link path={} cmd={} read_id={}",
                            path, command_id, trace.id);
                        let queue_wait = trace.queued_at.elapsed();
                        log::debug!(target: READ_LOG_TARGET,
                            "store_read stage=get_start id={} caller={} digest={} queue_wait_us={}",
                            trace.id, trace.caller, trace.digest, queue_wait.as_micros());
                        let get_started = Instant::now();
                        let response = db.get(&key);
                        let get_elapsed = get_started.elapsed();
                        let outcome = match &response {
                            Ok(Some(_)) => "hit",
                            Ok(None) => "miss",
                            Err(_) => "error",
                        };
                        log::debug!(target: READ_LOG_TARGET,
                            "store_read stage=get_done id={} caller={} digest={} get_us={} outcome={}",
                            trace.id, trace.caller, trace.digest, get_elapsed.as_micros(), outcome);
                        let _ = sender.send(response);
                    }
                    StoreCommand::NotifyRead(key, sender) => {
                        log::debug!(target: CONSUMER_LOG_TARGET,
                            "store_consumer stage=notify_get_start path={} cmd={}", path, command_id);
                        let started = Instant::now();
                        let response = db.get(&key);
                        let elapsed = started.elapsed();
                        let outcome = match &response {
                            Ok(Some(_)) => "hit",
                            Ok(None) => "waiting",
                            Err(_) => "error",
                        };
                        log::debug!(target: CONSUMER_LOG_TARGET,
                            "store_consumer stage=notify_get_done path={} cmd={} db_us={} outcome={}",
                            path, command_id, elapsed.as_micros(), outcome);
                        match response {
                            Ok(None) => obligations
                                .entry(key)
                                .or_insert_with(VecDeque::new)
                                .push_back(sender),
                            _ => {
                                let _ = sender.send(response.map(|x| x.unwrap()));
                            }
                        }
                    }
                }
                log::debug!(target: CONSUMER_LOG_TARGET,
                    "store_consumer stage=command_done path={} cmd={} op={}", path, command_id, operation);
            }
        });
        Ok(Self {
            channel: tx,
            _consumer: Arc::new(StoreThread(Some(consumer))),
        })
    }

    pub async fn write(&mut self, key: Key, value: Value) {
        if let Err(e) = self.channel.send(StoreCommand::Write(key, value)).await {
            panic!("Failed to send Write command to store: {}", e);
        }
    }

    pub async fn read(&mut self, key: Key) -> StoreResult<Option<Value>> {
        let (sender, receiver) = oneshot::channel();
        if let Err(e) = self.channel.send(StoreCommand::Read(key, sender)).await {
            panic!("Failed to send Read command to store: {}", e);
        }
        receiver
            .await
            .expect("Failed to receive reply to Read command from store")
    }

    pub async fn read_traced(
        &mut self,
        key: Key,
        caller: &'static str,
        digest: impl Display,
    ) -> StoreResult<Option<Value>> {
        if !log::log_enabled!(target: READ_LOG_TARGET, log::Level::Debug) {
            return self.read(key).await;
        }
        let id = NEXT_READ_ID.fetch_add(1, Ordering::Relaxed);
        let digest = digest.to_string();
        let (sender, receiver) = oneshot::channel();
        let started_at = Instant::now();
        log::debug!(target: READ_LOG_TARGET,
            "store_read stage=enqueue_start id={} caller={} digest={} available_slots={}",
            id, caller, digest, self.channel.capacity());
        let permit = self
            .channel
            .reserve()
            .await
            .expect("Failed to reserve Read command slot");
        let queued_at = Instant::now();
        permit.send(StoreCommand::TracedRead(
            key,
            sender,
            ReadTrace {
                id,
                caller,
                digest: digest.clone(),
                queued_at,
            },
        ));
        log::debug!(target: READ_LOG_TARGET,
            "store_read stage=enqueued id={} caller={} digest={} enqueue_wait_us={}",
            id, caller, digest, queued_at.duration_since(started_at).as_micros());
        let result = receiver
            .await
            .expect("Failed to receive reply to Read command from store");
        log::debug!(target: READ_LOG_TARGET,
            "store_read stage=returned id={} caller={} digest={} total_us={}",
            id, caller, digest, started_at.elapsed().as_micros());
        result
    }

    pub async fn notify_read(&mut self, key: Key) -> StoreResult<Value> {
        let (sender, receiver) = oneshot::channel();
        if let Err(e) = self
            .channel
            .send(StoreCommand::NotifyRead(key, sender))
            .await
        {
            panic!("Failed to send NotifyRead command to store: {}", e);
        }
        receiver
            .await
            .expect("Failed to receive reply to NotifyRead command from store")
    }
}
