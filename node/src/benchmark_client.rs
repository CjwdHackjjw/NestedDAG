// Copyright(C) Facebook, Inc. and its affiliates.
use anyhow::{ensure, Context, Result};
use bytes::BufMut as _;
use bytes::BytesMut;
use clap::{crate_name, crate_version, App, AppSettings, Arg};
use env_logger::Env;
use futures::future::join_all;
use futures::sink::SinkExt as _;
use log::{info, warn};
use rand::Rng;
use std::net::SocketAddr;
use tokio::net::TcpStream;
use tokio::time::{interval, sleep, Duration, Instant};
use tokio_util::codec::{Framed, LengthDelimitedCodec};

#[tokio::main]
async fn main() -> Result<()> {
    let matches = App::new(crate_name!())
        .version(crate_version!())
        .about("Benchmark client for Narwhal and Tusk.")
        .args_from_usage("<ADDR> 'The network address of the node where to send txs'")
        .args_from_usage("--size=<INT> 'The size of each transaction in bytes'")
        .arg(Arg::with_name("rate").long("rate").takes_value(true)
            .required(true)
            .help("Fixed transaction rate (tx/s)"))
        .arg(Arg::with_name("client-id").long("client-id").takes_value(true)
            .help("Unique 32-bit identifier for this benchmark client"))
        .args_from_usage("--nodes=[ADDR]... 'Network addresses that must be reachable before starting the benchmark.'")
        .setting(AppSettings::ArgRequiredElseHelp)
        .get_matches();

    env_logger::Builder::from_env(Env::default().default_filter_or("info"))
        .format_timestamp_millis()
        .init();

    let target = matches
        .value_of("ADDR")
        .unwrap()
        .parse::<SocketAddr>()
        .context("Invalid socket address format")?;
    let size = matches
        .value_of("size")
        .context("Missing transaction size")?
        .parse::<usize>()
        .context("The size of transactions must be a non-negative integer")?;
    let rate = matches.value_of("rate").unwrap().parse::<u64>()
        .context("The rate of transactions must be a non-negative integer")?;
    let client_id = matches.value_of("client-id")
        .map(str::parse::<u32>)
        .transpose()
        .context("Invalid client id")?
        .unwrap_or_else(rand::random);
    let nodes = matches
        .values_of("nodes")
        .unwrap_or_default()
        .into_iter()
        .map(|x| x.parse::<SocketAddr>())
        .collect::<Result<Vec<_>, _>>()
        .context("Invalid socket address format")?;

    info!("Node address: {}", target);

    info!("Transactions size: {} B", size);
    info!("Transactions rate: {} tx/s", rate);

    let client = Client {
        target,
        size,
        rate,
        client_id,
        nodes,
    };

    client.send().await.context("Failed to submit transactions")
}

struct Client {
    target: SocketAddr,
    size: usize,
    rate: u64,
    client_id: u32,
    nodes: Vec<SocketAddr>,
}

impl Client {
    fn write_sample_tx(&self, tx: &mut BytesMut, sequence: u64) -> Result<()> {
        ensure!(sequence <= u64::from(u32::MAX), "Sample transaction sequence exhausted");
        let id = (u64::from(self.client_id) << 32) | sequence;
        info!("Sending sample transaction {}", id);
        tx.put_u8(0);
        tx.put_u64(id);
        Ok(())
    }

    pub async fn send(&self) -> Result<()> {
        const PRECISION: u64 = 20; // Sample precision.
        const BURST_DURATION: u64 = 1000 / PRECISION;

        // The transaction size must be at least 16 bytes to ensure all txs are different.
        if self.size < 9 {
            return Err(anyhow::Error::msg(
                "Transaction size must be at least 9 bytes",
            ));
        }

        let stream = self.connect_at_start().await?;

        // Submit all transactions.
        let burst = self.rate / PRECISION;
        let mut tx = BytesMut::with_capacity(self.size);
        let mut counter = 0;
        let mut r = rand::thread_rng().gen();
        let mut transport = Framed::new(stream, LengthDelimitedCodec::new());
        let interval = interval(Duration::from_millis(BURST_DURATION));
        tokio::pin!(interval);

        // NOTE: This log entry is used to compute performance.
        info!("Start sending transactions");

        'main: loop {
            interval.as_mut().tick().await;
            let now = Instant::now();

            for x in 0..burst {
                if x == counter % burst {
                    self.write_sample_tx(&mut tx, counter)?;
                } else {
                    r += 1;
                    tx.put_u8(1u8); // Standard txs start with 1.
                    tx.put_u64(r); // Ensures all clients send different txs.
                };

                tx.resize(self.size, 0u8);
                let bytes = tx.split().freeze();
                if let Err(e) = transport.send(bytes).await {
                    warn!("Failed to send transaction: {}", e);
                    break 'main;
                }
            }
            if now.elapsed().as_millis() > BURST_DURATION as u128 {
                // NOTE: This log entry is used to compute performance.
                warn!("Transaction rate too high for this client");
            }
            counter += 1;
        }
        Ok(())
    }

    async fn connect_at_start(&self) -> Result<TcpStream> {
        const MISSED_START: &str =
            "Missed BLIPS_EPOCH_MS before readiness; check workers or increase BLIPS_START_LEAD_SECONDS";
        let connect = async {
            info!("Waiting for all nodes to be online...");
            join_all(self.nodes.iter().copied().map(|address| async move {
                while TcpStream::connect(address).await.is_err() {
                    sleep(Duration::from_millis(10)).await;
                }
            }))
            .await;
            TcpStream::connect(self.target)
                .await
                .with_context(|| format!("failed to connect to {}", self.target))
        };

        let Some(value) = std::env::var_os("BLIPS_EPOCH_MS") else {
            return connect.await;
        };
        let epoch_ms = value.to_str().context("Invalid BLIPS_EPOCH_MS")?
            .parse::<u64>().context("Invalid BLIPS_EPOCH_MS")?;
        let wall = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?;
        let delay = Duration::from_millis(epoch_ms).checked_sub(wall).context(MISSED_START)?;
        let start = Instant::now().checked_add(delay).context("BLIPS_EPOCH_MS out of range")?;
        let stream = tokio::time::timeout_at(start, connect).await.context(MISSED_START)??;
        anyhow::ensure!(Instant::now() < start, MISSED_START);
        info!("BLIPS_EPOCH_MS={}", epoch_ms);
        tokio::time::sleep_until(start).await;
        Ok(stream)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sample_payload_distinguishes_clients_with_the_same_sequence() {
        let mut client = Client {
            target: "127.0.0.1:3000".parse().unwrap(),
            size: 9,
            rate: 20,
            client_id: 0,
            nodes: vec![],
        };
        let mut first = BytesMut::new();
        let mut second = BytesMut::new();
        client.write_sample_tx(&mut first, 522).unwrap();
        client.client_id = 3;
        client.write_sample_tx(&mut second, 522).unwrap();
        assert_eq!(&first[1..], &522u64.to_be_bytes());
        assert_eq!(second[0], 0);
        assert_eq!(&second[1..], &((3u64 << 32) | 522).to_be_bytes());
        assert!(client.write_sample_tx(&mut second, u64::from(u32::MAX) + 1).is_err());
    }
}
