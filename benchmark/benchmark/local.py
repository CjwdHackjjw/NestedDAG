# Copyright(C) Facebook, Inc. and its affiliates.
import subprocess
from math import ceil
from os.path import basename, splitext
from time import sleep

from benchmark.commands import CommandMaker, RunClock
from benchmark.config import Key, LocalCommittee, NodeParameters, BenchParameters, ConfigError
from benchmark.logs import LogParser, ParseError
from benchmark.utils import Print, BenchError, PathMaker


class LocalBench:
    BASE_PORT = 3000

    def __init__(self, bench_parameters_dict, node_parameters_dict):
        try:
            self.bench_parameters = BenchParameters(bench_parameters_dict)
            self.node_parameters = NodeParameters(node_parameters_dict)
        except ConfigError as e:
            raise BenchError('Invalid nodes or bench parameters', e)

    def __getattr__(self, attr):
        return getattr(self.bench_parameters, attr)

    def _background_run(self, command, log_file):
        name = splitext(basename(log_file))[0]
        cmd = f'{command} 2> {log_file}'
        subprocess.run(['tmux', 'new', '-d', '-s', name, cmd], check=True)

    def _kill_nodes(self):
        try:
            cmd = CommandMaker.kill().split()
            subprocess.run(cmd, stderr=subprocess.DEVNULL)
        except subprocess.SubprocessError as e:
            raise BenchError('Failed to kill testbed', e)

    def run(self, debug=False, partition=None):
        assert isinstance(debug, bool)
        if partition is not None:
            start, duration, group_size = partition
            if not (0 < start and 0 < duration and start + duration < self.duration * 1_000
                    and 0 < group_size < self.nodes[0]):
                raise BenchError('Invalid local partition', ConfigError(
                    'Use a nonempty group and a positive millisecond window within the benchmark'))
        Print.heading('Starting local benchmark')

        # Kill any previous testbed.
        self._kill_nodes()
        
        try:
            Print.info('Setting up testbed...')
            nodes, rate = self.nodes[0], self.rate[0]

            # Cleanup all files.
            cmd = f'{CommandMaker.clean_logs()} ; {CommandMaker.cleanup()}'
            print('before run')
            subprocess.run([cmd], shell=True, stderr=subprocess.DEVNULL)
            print('after run')
            sleep(0.5)  # Removing the store may take time.

            print('past cleanup')
            # Recompile the latest code.
            cmd = CommandMaker.compile().split()
            subprocess.run(cmd, check=True, cwd=PathMaker.node_crate_path())
            print('past compiled')

            # Create alias for the client and nodes binary.
            cmd = CommandMaker.alias_binaries(PathMaker.binary_path())
            subprocess.run([cmd], shell=True)

            # Generate configuration files.
            keys = []
            key_files = [PathMaker.key_file(i) for i in range(nodes)]
            for filename in key_files:
                cmd = CommandMaker.generate_key(filename).split()
                subprocess.run(cmd, check=True)
                keys += [Key.from_file(filename)]
            print('past keys')

            names = [x.name for x in keys]
            #print('num workers', self.workers)
            committee = LocalCommittee(names, self.BASE_PORT, self.workers)
            committee.print(PathMaker.committee_file())

            self.node_parameters.print(PathMaker.parameters_file())

            clock = RunClock(local=True)
            config = self.node_parameters.json
            if partition is not None:
                start, duration, group_size = partition
                config = dict(config, simulate_partition=True, partition_start=start,
                              partition_duration=duration, partition_nodes=group_size)
            prefixes = CommandMaker.partition_prefixes(committee, self.faults, config, clock=clock)

            # Run the clients (they will wait for the nodes to be ready).
            workers_addresses = committee.workers_addresses(self.faults)
            rate_share = ceil(rate / committee.workers())
            readiness_addresses = [address for group in workers_addresses for _, address in group]
            for i, addresses in enumerate(workers_addresses):
                for j, (id, address) in enumerate(addresses):
                    client_id = i * self.workers + j
                    cmd = CommandMaker.run_client(
                        address, self.tx_size, rate_share, readiness_addresses,
                        client_id=client_id,
                    )
                    log_file = PathMaker.client_log_file(i, id)
                    self._background_run(clock.env + cmd, log_file)

            # Run the primaries (except the faulty ones).
            for i, address in enumerate(committee.primary_addresses(self.faults)):
                cmd = CommandMaker.run_primary(
                    PathMaker.key_file(i),
                    PathMaker.committee_file(),
                    PathMaker.db_path(i),
                    PathMaker.parameters_file(),
                    debug=debug
                )
                log_file = PathMaker.primary_log_file(i)
                print(cmd)
                self._background_run(prefixes[i] + cmd, log_file)

            # Run the workers (except the faulty ones).
            for i, addresses in enumerate(workers_addresses):
                for (id, address) in addresses:
                    cmd = CommandMaker.run_worker(
                        PathMaker.key_file(i),
                        PathMaker.committee_file(),
                        PathMaker.db_path(i, id),
                        PathMaker.parameters_file(),
                        id,  # The worker's id.
                        debug=debug
                    )
                    log_file = PathMaker.worker_log_file(i, id)
                    self._background_run(prefixes[i] + cmd, log_file)

            # Wait for all transactions to be processed.
            Print.info(f'Running benchmark ({self.duration} sec)...')
            sleep(clock.remaining(self.duration))
            self._kill_nodes()

            Print.info('Parsing logs...')
            logger = LogParser.process(PathMaker.logs_path(), faults=self.faults)
            clock.save(PathMaker.logs_path(), logger.epoch)
            return logger

        except (subprocess.SubprocessError, ParseError) as e:
            self._kill_nodes()
            raise BenchError('Failed to run benchmark', e)