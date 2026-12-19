# Copyright(C) Facebook, Inc. and its affiliates.
from base64 import b64decode
from json import dump
from os import environ
from os.path import join
from shlex import quote
from time import monotonic, time_ns

from benchmark.config import ConfigError
from benchmark.utils import BenchError, PathMaker


class RunClock:
    def __init__(self, *, local=False):
        lead = int(environ.get('BLIPS_START_LEAD_SECONDS', 15 if local else 180))
        if lead <= 0:
            raise ValueError('BLIPS_START_LEAD_SECONDS must be positive')
        wall_ms = time_ns() / 1_000_000
        self.epoch_ms = int(wall_ms) + lead * 1000
        self._start = monotonic() + (self.epoch_ms - wall_ms) / 1000
        self.partitions = []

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
        names = list(committee.json['authorities'])[:committee.size() - faults]
        if not config.get('simulate_partition'):
            return [clock.env for _ in names]
        start_ms = config['partition_start']
        duration_ms = config['partition_duration']
        group_size = config['partition_nodes']
        ordered = sorted(committee.json['authorities'], key=b64decode)
        if not (0 <= start_ms and duration_ms > 0 and 0 < group_size < len(ordered)):
            raise BenchError('Invalid partition', ConfigError('Invalid time window or group size'))
        groups = (ordered[:group_size], ordered[group_size:])
        active = set(names)
        if any(active.isdisjoint(group) for group in groups):
            raise BenchError('Invalid partition', ConfigError('Both groups need a live node'))

        def addresses(group):
            for name in group:
                authority = committee.json['authorities'][name]
                yield authority['primary']['primary_to_primary']
                for worker in authority['workers'].values():
                    yield worker['worker_to_worker']

        start = str(clock.schedule_partition(start_ms, duration_ms))
        configs = {}
        for group, peers in (groups, groups[::-1]):
            value = ','.join([start, str(duration_ms), *addresses(peers)])
            for name in active.intersection(group):
                configs[name] = f'NESTEDDAG_LOCAL_PARTITION={quote(value)} '
        return [clock.env + configs[name] for name in names]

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
    def run_client(address, size, rate, nodes, client_id=0):
        assert isinstance(address, str)
        assert isinstance(size, int) and size > 0
        assert isinstance(rate, int) and rate >= 0
        assert isinstance(nodes, list)
        assert all(isinstance(x, str) for x in nodes)
        assert isinstance(client_id, int) and 0 <= client_id < 2**32
        nodes = f'--nodes {" ".join(nodes)}' if nodes else ''
        return f'./benchmark_client {address} --size {size} --rate {rate} --client-id {client_id} {nodes}'

    @staticmethod
    def kill():
        return 'tmux kill-server'

    @staticmethod
    def alias_binaries(origin):
        assert isinstance(origin, str)
        node, client = join(origin, 'node'), join(origin, 'benchmark_client')
        return (f'test -x {quote(node)} && test -x {quote(client)} && '
                f'ln -sfnT {quote(node)} node && '
                f'ln -sfnT {quote(client)} benchmark_client')