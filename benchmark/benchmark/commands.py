# Copyright(C) Facebook, Inc. and its affiliates.
from json import dump
from os import environ
from os.path import join
from time import monotonic, time_ns

from benchmark.utils import BenchError, PathMaker


class RunClock:
    def __init__(self, *, local=False):
        lead = int(environ.get('BLIPS_START_LEAD_SECONDS', 15 if local else 30))
        if lead <= 0:
            raise ValueError('BLIPS_START_LEAD_SECONDS must be positive')
        wall_ms = time_ns() / 1_000_000
        self.epoch_ms = int(wall_ms) + lead * 1000
        self._start = monotonic() + (self.epoch_ms - wall_ms) / 1000
        self.partitions = []

    @classmethod
    def for_experiment(cls, bench_parameters, node_parameters, *, local=False):
        config = node_parameters.json
        partition = config.get('simulate_partition')
        asynchrony = config.get('simulate_asynchrony')
        enabled = (
            bench_parameters.simulate_partition
            or partition
            or asynchrony
            or (partition is None and asynchrony is None and config.get('partition'))
        )
        return cls(local=local) if enabled else None

    @property
    def env(self):
        return f'BLIPS_EPOCH_MS={self.epoch_ms} '

    def remaining(self, offset_s):
        return max(0.0, self._start + offset_s - monotonic())

    def schedule_partition(self, start_ms, duration_ms, source='node'):
        self.partitions.append(dict(source=source, start_ms=start_ms, end_ms=start_ms + duration_ms))
        return self.epoch_ms + start_ms

    def save(self, log_dir, client_epoch):
        if client_epoch != self.epoch_ms / 1000:
            raise BenchError('Client logs do not match the scheduled run', ValueError(self.epoch_ms))
        with open(join(log_dir, 'blips-timing.json'), 'w') as out:
            dump(dict(epoch_unix_ms=self.epoch_ms, scheduled_partitions=self.partitions), out, indent=2)
            out.write('\n')


class CommandMaker:

    @staticmethod
    def partition_prefixes(committee, faults, config, *, clock):
        from base64 import b64decode
        from shlex import quote

        authorities = committee.json["authorities"]
        live = list(authorities)[:committee.size() - faults]
        windows = {name: [] for name in live}
        events = []
        if config.get("simulate_partition"):
            events.append((config["partition_start"], config["partition_duration"], config["partition_nodes"]))
        elif config.get("simulate_partition") is None:
            if config.get("simulate_asynchrony"):
                kinds = config["asynchrony_type"]
                schedules = [config[key] for key in ("asynchrony_start", "asynchrony_duration", "affected_nodes")]
                if any(len(entries) != len(kinds) for entries in schedules):
                    raise ValueError("Asynchrony arrays must have equal lengths")
                events = [event for kind, event in zip(kinds, zip(*schedules)) if kind == 3]
            elif config.get("simulate_asynchrony") is None and config.get("partition"):
                event = config["partition"]
                events.append((event["start_ms"], event["duration_ms"], event["first_group_size"]))

        # Rust partitions the BTreeMap by raw public key, while launch indices follow JSON order.
        ordered = sorted(authorities, key=b64decode)
        for start, duration, size in events:
            if start < 0 or duration <= 0 or not 0 < size < len(ordered):
                raise ValueError("Invalid partition window or group size")
            start_ms = clock.schedule_partition(start, duration)
            left, right = ordered[:size], ordered[size:]
            for group, peers in ((left, right), (right, left)):
                endpoints = []
                for peer in peers:
                    authority = authorities[peer]
                    endpoints.append(authority["primary"]["primary_to_primary"])
                    endpoints.extend(w["worker_to_worker"] for w in authority["workers"].values())
                window = ",".join([str(start_ms), str(duration), *endpoints])
                for name in group:
                    if name in windows:
                        windows[name].append(window)
        return [clock.env + ("BLIPS_LOCAL_PARTITION=" + quote(";".join(windows[name])) + " "
                             if windows[name] else "") for name in live]

    @staticmethod
    def cleanup():
        return (
            f'rm -r .db-* ; rm .*.json ; mkdir -p {PathMaker.results_path()}'
        )

    @staticmethod
    def clean_logs():
        return f'rm -r {PathMaker.logs_path()} ; mkdir -p {PathMaker.logs_path()}'

    @staticmethod
    def compile(*, quiet=True):
        quiet_flag = '--quiet ' if quiet else ''
        return f'cargo build {quiet_flag}--release --features benchmark'

    @staticmethod
    def generate_key(filename):
        assert isinstance(filename, str)
        return f'./node generate_keys --filename {filename}'

    @staticmethod
    def run_primary(keys, committee, store, parameters, debug=False):
        assert isinstance(keys, str)
        assert isinstance(committee, str)
        assert isinstance(parameters, str)
        assert isinstance(debug, bool)
        v = '-vvv' if debug else '-vv'
        return (f'./node {v} run --keys {keys} --committee {committee} '
                f'--store {store} --parameters {parameters} primary')

    @staticmethod
    def run_worker(keys, committee, store, parameters, id, debug=False):
        assert isinstance(keys, str)
        assert isinstance(committee, str)
        assert isinstance(parameters, str)
        assert isinstance(debug, bool)
        v = '-vvv' if debug else '-vv'
        return (f'./node {v} run --keys {keys} --committee {committee} '
                f'--store {store} --parameters {parameters} worker --id {id}')

    @staticmethod
    def run_client(address, size, rate, nodes):
        assert isinstance(address, str)
        assert isinstance(size, int) and size > 0
        assert isinstance(rate, int) and rate >= 0
        assert isinstance(nodes, list)
        assert all(isinstance(x, str) for x in nodes)
        nodes = f'--nodes {" ".join(nodes)}' if nodes else ''
        return f'./benchmark_client {address} --size {size} --rate {rate} {nodes}'

    @staticmethod
    def kill():
        return 'tmux kill-server'

    @staticmethod
    def alias_binaries(origin):
        assert isinstance(origin, str)
        node, client = join(origin, 'node'), join(origin, 'benchmark_client')
        return f'rm node ; rm benchmark_client ; ln -s {node} . ; ln -s {client} .'