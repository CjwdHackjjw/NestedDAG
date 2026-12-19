# Nested DAG

Artifact for *Between Rounds: Making Room for More Proposals in Certified DAG Consensus*. It includes both Nested DAG variants, four baseline protocols, benchmark scripts and archived measurements.

The `description` branch is the entry point. Check out the selected protocol branch before running commands, and run them from its repository root unless otherwise stated. Branch names and file paths below intentionally omit the hosting account for anonymous distribution.

## Repository branches

Each protocol branch is a separate Cargo workspace. The `-blips` workspaces support network-partition experiments.

| Protocol | Fault-free experiments | Fault experiments | Partition experiments |
| --- | --- | --- | --- |
| Nested DAG | `NestedDAG` | `NestedDAG` | `NestedDAG-blips` |
| Autobahn | `autobahn` | `autobahn-blips` | `autobahn-blips` |
| Bullshark | `bullshark` | `bullshark` | `bullshark-blips` |
| Sailfish | `sailfish` | `sailfish` | `sailfish-blips` |
| Tusk | `tusk` | `tusk` | `tusk-blips` |

## Plot archived results

Check out branch `NestedDAG` before running the plotting commands. Its measurement archive at `benchmark/paper-result/` contains `robustness/` (fault-free), `fault/` (unresponsive replicas) and `blips/` (partitions). Plotting requires only Python and Matplotlib, not Rust or cloud access.

```bash
python3 -m venv .venv-plots
source .venv-plots/bin/activate
python -m pip install matplotlib
python benchmark/paper-result/plot_throughput_latency.py
python benchmark/paper-result/blips/plot_blips_latencies.py
```

Throughput–latency plots are saved as PNG and PDF in `paper-result/`; partition plots are saved as PNG in `paper-result/blips/`. Existing plots are overwritten. Adjust `X_LIMITS` and `Y_LIMITS` in `benchmark/paper-result/plot_robustness.py` or `benchmark/paper-result/plot_fault.py` for full or zoomed views.

## Main experiment configurations

Set these values in `bench_params` and `node_params` of each workspace's `remote` task; the checked-in defaults may target a different scenario.

The WAN testbed spans Hangzhou, Beijing, Heyuan, Shanghai and Shenzhen. Each `ecs.g8i.4xlarge` host runs Ubuntu 22.04 with 16 vCPUs and 64 GiB RAM; a replica's primary, worker and client share one host.

| Shared parameter | Setting |
| --- | --- |
| Replica layout | `workers=1`, `collocate=True` |
| Transaction size | `tx_size=512` bytes |
| Batch size limit | `batch_size=500000` bytes (500 KB) |
| Maximum batch waiting time | `max_batch_delay=20` ms |
| Leader timeout | `timeout_delay=5000` ms |

| Experiment | Committee and faults | Duration | Workload / disruption |
| --- | --- | --- | --- |
| Fault-free | `nodes=[10]` or `[30]`, `faults=0` | `duration=60` s | Vary `rate`; no partition |
| Fault | `nodes=[10]`, `faults=3` | `duration=60` s | Vary `rate`; three replicas remain silent for the whole run; no partition |
| Partition / ablation | `nodes=[10]`, `faults=0` | `duration=120` s | `rate=[2500]` tx/s; two groups of five, cross-group primary and worker communication suspended from 50 to 55 s |

- **Nested DAG:** use `recovery_window=4` safety rounds in both variants, including Blips. Set `proposal_timeout_delay=5000` ms, except for the 30-replica `async` configuration, which uses `15000` ms. Keep `timeout_delay=5000` ms in all cases. The ablation disables nesting while keeping the other settings unchanged.
- **Autobahn:** enable optimistic tips and parallel proposals (`use_optimistic_tips=True`, `use_parallel_proposals=True`, `k=4`); disable ride sharing (`use_ride_share=False`). The fault-free experiment enables `use_fast_path=True`. **Unlike the accompanying manuscript's general Autobahn setting, the fault experiment disables the fast path (`use_fast_path=False`) and runs in `autobahn-blips`.**

## Run benchmarks

Use Linux with stable [Rust](https://rustup.rs/), Python 3.8 or 3.9, `tmux`, a C/C++ toolchain, CMake, pkg-config, libclang, and OpenSSL/zlib development headers. Set `LIBCLANG_PATH` if the build cannot locate libclang.

Create a separate benchmark environment; the following assumes `python3.9` is available. Select branch `NestedDAG` for the Nested DAG commands below:

```bash
python3.9 -m venv .venv-bench
source .venv-bench/bin/activate
python -m pip install -r benchmark/requirements.txt 'numpy==1.24.4' 'paramiko==3.5.1'
```

For other workspaces, install their own `benchmark/requirements.txt` in separate environments.

**Use a dedicated account or VM.** The harness runs `tmux kill-server` and removes previous logs, stores and hidden JSON files in the benchmark directory.

### Local execution

Set workloads in the `local` task of `benchmark/fabfile.py` on branch `NestedDAG`, then choose a consensus variant:

```bash
(cd benchmark && python -m fabric local --consensus-mode=partial_sync -w 4)
(cd benchmark && python -m fabric local --consensus-mode=async -w 4)
```

The task builds the binaries and saves summaries in `benchmark/local_results/`.

### WAN experiments

Run Fabric commands from the selected branch's `benchmark/` directory.

1. Copy `settings.example.json` to a private `settings.json`, then configure the testbed ID, regions and SSH key. Fill `<REPOSITORY_NAME>` and `<REPOSITORY_URL>` only in the private file: `repo.name` is the checkout directory name without `.git`, `repo.url` is a clone URL reachable by the testbed, and `repo.branch` selects the protocol branch. Keep the published template anonymous and do not embed credentials in URLs. See `benchmark/benchmark/aliyun_instance.py` from the branch root for the ECS settings loader.
2. Export `ALIBABA_CLOUD_ACCESS_KEY_ID` and `ALIBABA_CLOUD_ACCESS_KEY_SECRET`; add `ALIBABA_CLOUD_SECURITY_TOKEN` for temporary credentials. Keep credentials and private settings out of the artifact.
3. Set `bench_params` and `node_params` in the workspace's `remote` task. Use archived summaries for experiment settings and synchronize host clocks.
4. Provision with `python -m fabric create --nodes=N`, where `N` is the number of hosts **per region**. Provisioning incurs cloud charges.

For Nested DAG:

```bash
python -m fabric info
python -m fabric install
python -m fabric remote --consensus-mode=partial_sync -w 4
python -m fabric remote --consensus-mode=async -w 4
```

Baselines use `python -m fabric remote` from their own benchmark directories. For Autobahn fault experiments, use `benchmark/` on branch `autobahn-blips` with `simulate_asynchrony=False`, `use_fast_path=False` and `bench_params['faults']=3`.

### Partitions and ablation

Use the `-blips` workspaces. Configure the partition in the `remote` task's `node_params`. For Nested DAG Blips, also set `consensus_mode` and `recovery_window` there; its remote task does not accept `--consensus-mode` or `-w`.

Run each Nested DAG variant with nesting enabled and disabled:

```bash
python -m fabric remote
python -m fabric remote --no-nesting-proposal
```

### Results and cleanup

- Save summaries, logs, latency traces and run parameters before rerunning. Keep new measurements separate from the archive to avoid mixing runs.
- `python -m fabric kill` stops benchmark processes but does not stop cloud billing.
- Check `python -m fabric info` before using `python -m fabric destroy`, which deletes the configured testbed.

## Notes

The asynchronous implementation simulates a common coin; measurements exclude cryptographic common-coin costs.

This prototype builds on the [Autobahn artifact](https://github.com/neilgiri/autobahn-artifact). See each workspace's `LICENSE` for licensing terms.
