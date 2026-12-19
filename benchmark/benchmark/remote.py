# Copyright(C) Facebook, Inc. and its affiliates.
from collections import OrderedDict
from itertools import zip_longest
from fabric import Connection, ThreadingGroup as Group
from fabric.exceptions import GroupException
from paramiko import RSAKey
from paramiko.ssh_exception import PasswordRequiredException, SSHException
from os.path import basename, splitext
from time import monotonic, sleep
from math import ceil
from copy import deepcopy
from shlex import quote
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
import subprocess

from benchmark.config import Committee, Key, NodeParameters, BenchParameters, ConfigError
from benchmark.utils import BenchError, Print, PathMaker, progress_bar
from benchmark.commands import CommandMaker, RunClock
from benchmark.logs import LogParser, ParseError
from benchmark.instance import InstanceManager


class FabricError(Exception):
    ''' Wrapper for Fabric exception with a meaningfull error message. '''

    def __init__(self, error):
        assert isinstance(error, GroupException)
        message = list(error.result.values())[-1]
        super().__init__(message)


class ExecutionError(Exception):
    pass


class Bench:
    def __init__(self, ctx):
        self.manager = InstanceManager.make()
        self.settings = self.manager.settings
        try:
            ctx.connect_kwargs.pkey = RSAKey.from_private_key_file(
                self.manager.settings.key_path
            )
            self.connect = ctx.connect_kwargs
        except (IOError, PasswordRequiredException, SSHException) as e:
            raise BenchError('Failed to load SSH key', e)

    def _check_stderr(self, output):
        if isinstance(output, dict):
            for x in output.values():
                if x.stderr:
                    raise ExecutionError(x.stderr)
        else:
            if output.stderr:
                raise ExecutionError(output.stderr)

    def _run_stages(self, hosts, stages):
        def run_host(host):
            with Connection(host, user=self.settings.username,
                            connect_kwargs=self.connect, connect_timeout=15) as connection:
                for label, command, seconds in stages:
                    Print.info(f'[{host}] Starting {label} (limit {seconds}s)')
                    script = 'set -euo pipefail; cd "$HOME"; ' + command
                    bounded = f'timeout --kill-after=10s {seconds}s bash -c {quote(script)}'
                    try:
                        connection.run(
                            bounded, hide=False, timeout=seconds + 30,
                            in_stream=False, pty=False,
                        )
                    except Exception as error:
                        raise ExecutionError(f'[{host}] {label} failed: {error}') from error
                    Print.info(f'[{host}] Finished {label}')

        failures = []
        with ThreadPoolExecutor(max_workers=max(1, len(hosts))) as executor:
            pending = {executor.submit(run_host, host): host for host in hosts}
            while pending:
                done, _ = wait(pending, timeout=30, return_when=FIRST_COMPLETED)
                if not done:
                    Print.info('Waiting for hosts: ' + ', '.join(sorted(pending.values())))
                for future in done:
                    host = pending.pop(future)
                    try:
                        future.result()
                        Print.info(f'[{host}] All stages completed')
                    except Exception as error:
                        message = f'[{host}] {error}'
                        Print.warn(message)
                        failures.append(message)
        if failures:
            raise ExecutionError('\n'.join(failures))

    def install(self):
        Print.info('Installing rust and cloning the repo...')
        cmd = [
            'while sudo fuser /var/lib/dpkg/lock-frontend >/dev/null 2>&1 || sudo fuser /var/lib/dpkg/lock >/dev/null 2>&1; do sleep 3; done',
            'sudo apt-get update',
            'sudo apt-get -y autoremove',
            'sudo apt-get -y install build-essential cmake pkg-config zlib1g-dev clang tmux git curl iproute2',

            # Install rust via the domestic mirror (non-interactive).
            'if ! (source "$HOME/.cargo/env" && rustup run stable rustc --version && rustup run stable cargo --version) >/dev/null 2>&1; then '
            'export RUSTUP_DIST_SERVER=https://rsproxy.cn RUSTUP_UPDATE_ROOT=https://rsproxy.cn/rustup; '
            'installer=$(mktemp); trap \'rm -f "$installer"\' EXIT; '
            'curl --proto "=https" --tlsv1.2 -fSL --retry 3 --retry-all-errors '
            '--connect-timeout 15 --max-time 120 https://rsproxy.cn/rustup-init.sh -o "$installer" || exit $?; '
            'sh "$installer" -y --default-toolchain stable || exit $?; fi',
            'source "$HOME/.cargo/env"',
            'rustup run stable rustc --version && rustup run stable cargo --version',

            f'export GIT_TERMINAL_PROMPT=0; '
            f'if [ -d {quote(self.settings.repo_name)}/.git ]; then '
            f'(cd {quote(self.settings.repo_name)} && git remote set-url origin {quote(self.settings.repo_url)} '
            f'&& git fetch origin {quote(self.settings.branch)} '
            f'&& git checkout -B {quote(self.settings.branch)} FETCH_HEAD); '
            f'else git clone --branch {quote(self.settings.branch)} '
            f'{quote(self.settings.repo_url)} {quote(self.settings.repo_name)}; fi',
        ]
        hosts = self.manager.hosts(flat=True)
        if not hosts:
            raise BenchError('No running ECS instances found', ValueError('Check regions and testbed_id'))
        try:
            self._run_stages(hosts, [
                ('system dependencies', ' && '.join(cmd[:4]), 900),
                ('Rust installation', ' && '.join(cmd[4:7]), 1200),
                ('repository setup', cmd[7], 300),
            ])
            Print.heading(f'Initialized testbed of {len(hosts)} nodes')
        except (GroupException, ExecutionError) as e:
            e = FabricError(e) if isinstance(e, GroupException) else e
            raise BenchError('Failed to install repo on testbed', e)

    def kill(self, hosts=[], delete_logs=False):
        assert isinstance(hosts, list)
        assert isinstance(delete_logs, bool)
        hosts = hosts if hosts else self.manager.hosts(flat=True)
        delete_logs = CommandMaker.clean_logs() if delete_logs else 'true'
        cmd = [delete_logs, f'({CommandMaker.kill()} || true)']
        try:
            g = Group(*hosts, user=self.settings.username, connect_kwargs=self.connect)
            g.run(' && '.join(cmd), hide=True)
        except GroupException as e:
            raise BenchError('Failed to kill nodes', FabricError(e))

    def _select_hosts(self, bench_parameters):
        # Collocate the primary and its workers on the same machine.
        if bench_parameters.collocate:
            nodes = max(bench_parameters.nodes)

            # Ensure there are enough hosts.
            hosts = self.manager.hosts()
            if sum(len(x) for x in hosts.values()) < nodes:
                return []

            # Select the hosts in different data centers.
            ordered = zip_longest(*hosts.values())
            ordered = [x for y in ordered for x in y if x is not None]
            return ordered[:nodes]

        # Spawn the primary and each worker on a different machine. Each
        # authority runs in a single data center.
        else:
            primaries = max(bench_parameters.nodes)

            # Ensure there are enough hosts.
            hosts = self.manager.hosts()
            if len(hosts.keys()) < primaries:
                return []
            for ips in hosts.values():
                if len(ips) < bench_parameters.workers + 1:
                    return []

            # Ensure the primary and its workers are in the same region.
            selected = []
            for region in list(hosts.keys())[:primaries]:
                ips = list(hosts[region])[:bench_parameters.workers + 1]
                selected.append(ips)
            return selected

    def _select_hosts_config(self, bench_parameters):
        # Collocate the primary and its workers on the same machine.
        if bench_parameters.collocate:
            nodes = max(bench_parameters.nodes)

            # Ensure there are enough hosts.
            hosts = self.manager.internal_hosts()
            if sum(len(x) for x in hosts.values()) < nodes:
                return []

            # Select the hosts in different data centers.
            ordered = zip_longest(*hosts.values())
            ordered = [x for y in ordered for x in y if x is not None]
            return ordered[:nodes]

        # Spawn the primary and each worker on a different machine. Each
        # authority runs in a single data center.
        else:
            primaries = max(bench_parameters.nodes)

            # Ensure there are enough hosts.
            hosts = self.manager.internal_hosts()
            if len(hosts.keys()) < primaries:
                return []
            for ips in hosts.values():
                if len(ips) < bench_parameters.workers + 1:
                    return []

            # Ensure the primary and its workers are in the same region.
            selected = []
            for region in list(hosts.keys())[:primaries]:
                ips = list(hosts[region])[:bench_parameters.workers + 1]
                selected.append(ips)
            return selected



    def _background_run(self, host, command, log_file):
        name = splitext(basename(log_file))[0]
        cmd = f'tmux new -d -s "{name}" "cd $HOME && {command} |& tee {log_file}"'
        c = Connection(host, user=self.settings.username, connect_kwargs=self.connect)
        output = c.run(cmd, hide=True)
        self._check_stderr(output)

        # Ensure command did not fail immediately after tmux session creation.
        check = c.run(f'sleep 1; tmux has-session -t "{name}"', warn=True, hide=True)
        if not check.ok:
            log = c.run(f'test -f {log_file} && tail -n 20 {log_file} || true', warn=True, hide=True)
            raise ExecutionError(log.stdout or f'Tmux session {name} exited immediately')

    def _run_jobs(self, jobs, *, parallel):
        if not parallel:
            for job in jobs:
                self._background_run(*job)
            return
        if not jobs:
            return
        with ThreadPoolExecutor(max_workers=min(32, len(jobs))) as executor:
            futures = [executor.submit(self._background_run, *job) for job in jobs]
            for future in futures:
                future.result()

    def _update(self, hosts, collocate):
        if collocate:
            ips = list(set(hosts))
        else:
            ips = list(set([x for y in hosts for x in y]))

        Print.info(
            f'Updating {len(ips)} machines (branch "{self.settings.branch}")...'
        )
        repo = quote(self.settings.repo_name)
        branch = quote(self.settings.branch)
        url = quote(self.settings.repo_url)
        self._run_stages(ips, [
            ('Git update',
             f'export GIT_TERMINAL_PROMPT=0; cd {repo}; '
             f'git remote set-url origin {url} && git fetch origin {branch} '
             f'&& git checkout -B {branch} FETCH_HEAD', 300),
            ('release build',
             f'source "$HOME/.cargo/env"; cd {repo}/node; '
             'export CARGO_HTTP_TIMEOUT=60 CARGO_NET_RETRY=3; '
             + CommandMaker.compile(quiet=False), 1800),
            ('binary links',
             f'target={repo}/target/release; '
             'test -x "$target/node" && test -x "$target/benchmark_client" && '
             'ln -sfnT "$target/node" node && '
             'ln -sfnT "$target/benchmark_client" benchmark_client', 30),
        ])

    def _config(self, hosts, node_parameters, bench_parameters):
        Print.info('Generating configuration files...')

        # Cleanup all local configuration files.
        cmd = CommandMaker.cleanup()
        subprocess.run([cmd], shell=True, stderr=subprocess.DEVNULL)

        # Recompile the latest code.
        cmd = CommandMaker.compile().split()
        subprocess.run(cmd, check=True, cwd=PathMaker.node_crate_path())

        # Create alias for the client and nodes binary.
        cmd = CommandMaker.alias_binaries(PathMaker.binary_path())
        subprocess.run([cmd], shell=True)

        # Generate configuration files.
        keys = []
        key_files = [PathMaker.key_file(i) for i in range(len(hosts))]
        for filename in key_files:
            cmd = CommandMaker.generate_key(filename).split()
            subprocess.run(cmd, check=True)
            keys += [Key.from_file(filename)]

        names = [x.name for x in keys]

        if bench_parameters.collocate:
            workers = bench_parameters.workers
            addresses = OrderedDict(
                (x, [y] * (workers + 1)) for x, y in zip(names, hosts)
            )
        else:
            addresses = OrderedDict(
                (x, y) for x, y in zip(names, hosts)
            )
        committee = Committee(addresses, self.settings.base_port)
        committee.print(PathMaker.committee_file())

        node_parameters.print(PathMaker.parameters_file())

        # Cleanup all nodes and upload configuration files.
        names = names[:len(names)-bench_parameters.faults]
        progress = progress_bar(names, prefix='Uploading config files:')
        for i, name in enumerate(progress):
            for ip in committee.ips(name):
                c = Connection(ip, user=self.settings.username, connect_kwargs=self.connect)
                c.run(f'{CommandMaker.cleanup()} || true', hide=True)
                c.put(PathMaker.committee_file(), '.')
                c.put(PathMaker.key_file(i), '.')
                c.put(PathMaker.parameters_file(), '.')

        return committee

    def _run_single(self, rate, committee, bench_parameters, node_parameters, debug=False):
        faults = bench_parameters.faults

        # Kill any potentially unfinished run and delete logs.
        hosts = committee.ips()
        self.kill(hosts=hosts, delete_logs=True)

        # Run the clients (they will wait for the nodes to be ready).
        # Filter all faulty nodes from the client addresses (or they will wait
        # for the faulty nodes to be online).
        clock = RunClock.for_experiment(bench_parameters, node_parameters)
        client_prefix = clock.env if clock is not None else ''
        if clock is not None:
            prefixes = CommandMaker.partition_prefixes(committee, faults, node_parameters.json, clock=clock)
            Print.info('Startup mode: synchronized Blips epoch')
        else:
            prefixes = [''] * (committee.size() - faults)
            Print.info('Startup mode: original (parallel launch, send when ready)')
        Print.info('Booting clients...')
        workers_addresses = committee.workers_addresses(faults)
        rate_share = ceil(rate / committee.workers())
        client_jobs = []
        for i, addresses in enumerate(workers_addresses):
            for (id, address) in addresses:
                host = Committee.ip(address)
                cmd = CommandMaker.run_client(
                    address,
                    bench_parameters.tx_size,
                    rate_share,
                    [x for y in workers_addresses for _, x in y]
                )
                print(cmd)
                log_file = PathMaker.client_log_file(i, id)
                client_jobs.append((host, client_prefix + cmd, log_file))
        self._run_jobs(client_jobs, parallel=clock is None)

        # Run the primaries (except the faulty ones).
        Print.info('Booting primaries...')
        primary_jobs = []
        for i, address in enumerate(committee.primary_addresses(faults)):
            host = Committee.ip(address)
            cmd = prefixes[i] + CommandMaker.run_primary(
                PathMaker.key_file(i),
                PathMaker.committee_file(),
                PathMaker.db_path(i),
                PathMaker.parameters_file(),
                debug=debug
            )
            log_file = PathMaker.primary_log_file(i)
            primary_jobs.append((host, cmd, log_file))
        self._run_jobs(primary_jobs, parallel=clock is None)

        # Run the workers (except the faulty ones).
        Print.info('Booting workers...')
        worker_jobs = []
        for i, addresses in enumerate(workers_addresses):
            for (id, address) in addresses:
                host = Committee.ip(address)
                cmd = prefixes[i] + CommandMaker.run_worker(
                    PathMaker.key_file(i),
                    PathMaker.committee_file(),
                    PathMaker.db_path(i, id),
                    PathMaker.parameters_file(),
                    id,  # The worker's id.
                    debug=debug
                )
                log_file = PathMaker.worker_log_file(i, id)
                worker_jobs.append((host, cmd, log_file))
        self._run_jobs(worker_jobs, parallel=clock is None)

        started = monotonic()
        duration = bench_parameters.duration
        events = [(duration, 'finish')]
        if bench_parameters.simulate_partition:
            start = bench_parameters.partition_start / 1_000
            end = (bench_parameters.partition_start + bench_parameters.partition_duration) / 1_000
            if start < duration:
                clock.schedule_partition(bench_parameters.partition_start, bench_parameters.partition_duration, 'tc')
                events.append((start, 'start'))
            if end < duration:
                events.append((end, 'end'))
        partition_active = False
        try:
            for offset, event in sorted(events):
                delay = clock.remaining(offset) if clock is not None else max(0, started + offset - monotonic())
                sleep(delay)
                if event == 'start':
                    partition_active = True
                    self._simulate_partition(bench_parameters, committee, faults)
                elif event == 'end':
                    self._delete_partition(bench_parameters, committee, faults)
                    partition_active = False
        finally:
            try:
                if partition_active:
                    self._delete_partition(bench_parameters, committee, faults)
            finally:
                self.kill(hosts=hosts, delete_logs=False)
        return clock

    def _simulate_partition(self, bench_parameters, committee, faults):
        partition_ips = []
        for i, address in enumerate(committee.primary_addresses(faults)):
            if i < bench_parameters.partition_nodes:
                print(i, address)
                cmd = []
                #cmd = ['sudo tc qdisc del dev ens4 root']
                cmd.append(f'sudo tc qdisc add dev {self.settings.network_interface} root handle 1: htb')
                cmd.append(f'sudo tc class add dev {self.settings.network_interface} parent 1: classid 1:1 htb rate 10gibps')
                idx = 2
                for j, addr in enumerate(committee.primary_addresses(faults)):
                    if i == j:
                        continue
                    cmd.append(f'sudo tc class add dev {self.settings.network_interface} parent 1:1 classid 1:' + str(idx) + ' htb rate 10gibps')
                    cmd.append(f'sudo tc qdisc add dev {self.settings.network_interface} handle ' + str(idx) + ': parent 1:'
                            + str(idx) + ' netem delay 5000ms')
                    cmd.append(f'sudo tc filter add dev {self.settings.network_interface} pref ' + str(idx) + ' protocol ip u32 match ip dst ' +
                            Committee.ip(addr) + ' flowid 1:' + str(idx))
                    idx = idx + 1
                ip = [Committee.ip(address)]
                g = Group(*ip, user=self.settings.username, connect_kwargs=self.connect)
                g.run(' && '.join(cmd), hide=True) 
        

         
        #hosts = committee.ips()
        #cmd = ['sudo iptables -A OUTPUT -d ' + ip + ' -j DROP' for ip in partition_ips]
        #cmd = ['sudo tc qdisc add dev ens4 root netem delay 5000ms']
        
        #g = Group(*partition_ips, user='neilgiridharan', connect_kwargs=self.connect)
        #g.run(' && '.join(cmd), hide=True) 
        
        #for i, address in enumerate(committee.primary_addresses(faults)):
        
        #host = Committee.ip(address)
        #for partition_ip in partition_ips:
        #cmd = 'sudo iptables -A OUTPUT -d ' + partition_ip + '-j DROP'
        
        ##log_file = PathMaker.primary_log_file(i)
        #self._background_run(host, cmd, log_file)
    
    def _delete_partition(self, bench_parameters, committee, faults):
        partition_ips = []
        for i, address in enumerate(committee.primary_addresses(faults)):
            if i < bench_parameters.partition_nodes:
                partition_ips = [Committee.ip(address)]
                cmd = [f'sudo tc qdisc del dev {self.settings.network_interface} root']
                g = Group(*partition_ips, user=self.settings.username, connect_kwargs=self.connect)
                g.run(' && '.join(cmd), hide=True) 

       
        #hosts = committee.ips()
        #cmd = ['sudo iptables -F']
        #cmd = ['sudo tc qdisc del dev ens4 root']
        #g = Group(*partition_ips, user='neilgiridharan', connect_kwargs=self.connect)
        #g.run(' && '.join(cmd), hide=True) 
        
        #for i, address in enumerate(committee.primary_addresses(faults)):
        #    host = Committee.ip(address)
        #    cmd = 'sudo iptables -F'
        #    log_file = PathMaker.primary_log_file(i)
        #    self._background_run(host, cmd, log_file)

    def _logs(self, committee, faults):
        # Delete local logs (if any).
        cmd = CommandMaker.clean_logs()
        subprocess.run([cmd], shell=True, stderr=subprocess.DEVNULL)

        # Download log files.
        workers_addresses = committee.workers_addresses(faults)
        progress = progress_bar(workers_addresses, prefix='Downloading workers logs:')
        for i, addresses in enumerate(progress):
            for id, address in addresses:
                host = Committee.ip(address)
                c = Connection(host, user=self.settings.username, connect_kwargs=self.connect)
                c.get(
                    PathMaker.client_log_file(i, id), 
                    local=PathMaker.client_log_file(i, id)
                )
                c.get(
                    PathMaker.worker_log_file(i, id), 
                    local=PathMaker.worker_log_file(i, id)
                )

        primary_addresses = committee.primary_addresses(faults)
        progress = progress_bar(primary_addresses, prefix='Downloading primaries logs:')
        for i, address in enumerate(progress):
            host = Committee.ip(address)
            c = Connection(host, user=self.settings.username, connect_kwargs=self.connect)
            c.get(
                PathMaker.primary_log_file(i), 
                local=PathMaker.primary_log_file(i)
            )

        # Parse logs and return the parser.
        Print.info('Parsing logs and computing performance...')
        return LogParser.process(PathMaker.logs_path(), faults=faults)

    def run(self, bench_parameters_dict, node_parameters_dict, debug=False):
        assert isinstance(debug, bool)
        Print.heading('Starting remote benchmark')
        try:
            bench_parameters = BenchParameters(bench_parameters_dict)
            node_parameters = NodeParameters(node_parameters_dict)
        except ConfigError as e:
            raise BenchError('Invalid nodes or bench parameters', e)

        # Select which hosts to use.
        selected_hosts = self._select_hosts(bench_parameters)
        if not selected_hosts:
            Print.warn('There are not enough instances available')
            return

        # Update nodes.
        print(selected_hosts)
        try:
            self._update(selected_hosts, bench_parameters.collocate)
        except (GroupException, ExecutionError) as e:
            e = FabricError(e) if isinstance(e, GroupException) else e
            raise BenchError('Failed to update nodes', e)

        # Upload all configuration files.
        try:
            committee = self._config(
                selected_hosts, node_parameters, bench_parameters
            )
        except (subprocess.SubprocessError, GroupException) as e:
            e = FabricError(e) if isinstance(e, GroupException) else e
            raise BenchError('Failed to configure nodes', e)

        # Run benchmarks.
        for n in bench_parameters.nodes:
            committee_copy = deepcopy(committee)
            committee_copy.remove_nodes(committee.size() - n)

            for r in bench_parameters.rate:
                Print.heading(f'\nRunning {n} nodes (input rate: {r:,} tx/s)')

                # Run the benchmark.
                for i in range(bench_parameters.runs):
                    Print.heading(f'Run {i+1}/{bench_parameters.runs}')
                    try:
                        clock = self._run_single(
                            r, committee_copy, bench_parameters, node_parameters, debug
                        )

                        faults = bench_parameters.faults
                        logger = self._logs(committee_copy, faults)
                        if clock is not None:
                            clock.save(PathMaker.logs_path(), logger.epoch)
                        logger.print(PathMaker.result_file(
                            faults,
                            n, 
                            bench_parameters.workers,
                            bench_parameters.collocate,
                            r, 
                            bench_parameters.tx_size, 
                        ))
                    except (subprocess.SubprocessError, GroupException, ParseError, ExecutionError) as e:
                        self.kill(hosts=selected_hosts)
                        if isinstance(e, GroupException):
                            e = FabricError(e)
                        Print.error(BenchError('Benchmark failed', e))
                        continue
