"""Alibaba Cloud ECS testbed management for Fabric benchmarks."""
from collections import OrderedDict
from json import load, loads, dumps
from os import environ
from os.path import expanduser
from re import fullmatch
from time import monotonic, sleep
from types import SimpleNamespace
from uuid import uuid4

from benchmark.utils import BenchError as BenchmarkError, Print


class CloudError(BenchmarkError):
    def __init__(self, message, error=None):
        super().__init__(message, error if error is not None else ValueError(message))


class InstanceManager:
    TAG_KEY = 'dag-benchmark'

    def __init__(self, settings, clients=None):
        self.settings = settings
        if clients is None:
            from aliyunsdkcore.client import AcsClient
            access_key = environ.get('ALIBABA_CLOUD_ACCESS_KEY_ID') or getattr(settings, 'access_key_id', '')
            secret = environ.get('ALIBABA_CLOUD_ACCESS_KEY_SECRET') or getattr(settings, 'access_key_secret', '')
            if not access_key or not secret:
                raise CloudError('Set ALIBABA_CLOUD_ACCESS_KEY_ID and ALIBABA_CLOUD_ACCESS_KEY_SECRET')
            token = environ.get('ALIBABA_CLOUD_SECURITY_TOKEN')
            if token:
                from aliyunsdkcore.auth.credentials import StsTokenCredential
                credential = StsTokenCredential(access_key, secret, token)
                clients = OrderedDict(
                    (region, AcsClient(region_id=region, credential=credential))
                    for region in settings.regions)
            else:
                clients = OrderedDict(
                    (region, AcsClient(access_key, secret, region))
                    for region in settings.regions)
        self.clients = clients

    @classmethod
    def make(cls, settings_file='settings.json'):
        try:
            with open(settings_file) as stream:
                data = load(stream)
            if data.get('provider') != 'aliyun':
                raise ValueError('provider must be aliyun')
            aliyun = data.get('aliyun', {})
            regions = data['instances']['regions']
            if isinstance(regions, list):
                if not regions or len(set(regions)) != len(regions):
                    raise ValueError('instances.regions must contain unique region IDs')
                regions = OrderedDict((region, aliyun['region_config'][region]) for region in regions)
            if not isinstance(regions, dict) or not regions:
                raise ValueError('instances.regions must be a region list or mapping')
            username = data.get('ssh_user', data.get('username', 'root'))
            testbed_id = data.get('testbed_id', data['instances'].get('name'))
            key_name = aliyun.get('key_pair_name') or data['key']['name']
            required = ('image_id', 'vswitch_id', 'security_group_id')
            for region, config in regions.items():
                for field in required:
                    if not isinstance(config.get(field), str) or not config[field] or '<' in config[field]:
                        raise ValueError(f'Fill instances.regions.{region}.{field}')
            for value in (testbed_id, key_name, data['key']['path'], username, data['instances']['type']):
                if not isinstance(value, str) or not value or '<' in value:
                    raise ValueError('Fill testbed_id, key, username and instances.type')
            bandwidth = data['instances'].get('bandwidth_mbps', 100)
            disk_size = data['instances'].get('disk_size_gb', 200)
            timeout = data.get('operation_timeout', 600)
            port = data['port']
            if not isinstance(bandwidth, int) or not 1 <= bandwidth <= 100:
                raise ValueError('bandwidth_mbps must be between 1 and 100')
            if not isinstance(timeout, (int, float)) or not isinstance(disk_size, int) or disk_size < 40 or timeout <= 0:
                raise ValueError('disk_size_gb must be >= 40 and operation_timeout must be positive')
            interface = data.get('network_interface', 'eth0')
            if not isinstance(interface, str) or not fullmatch(r'[a-zA-Z0-9_.:-]+', interface):
                raise ValueError('Invalid network_interface')
            if not isinstance(port, int) or not 1024 < port <= 63535:
                raise ValueError('port must be between 1025 and 63535')
            for region, config in regions.items():
                region_bandwidth = config.get('internet_max_bandwidth_out', bandwidth)
                if not isinstance(region_bandwidth, int) or not 1 <= region_bandwidth <= 100:
                    raise ValueError(f'Invalid internet_max_bandwidth_out for {region}')
                if config.get('internet_charge_type', 'PayByTraffic') not in ('PayByTraffic', 'PayByBandwidth'):
                    raise ValueError(f'Invalid internet_charge_type for {region}')
            settings = SimpleNamespace(
                regions=regions, testbed_id=testbed_id, key_name=key_name,
                key_path=expanduser(data['key']['path']), username=username, base_port=port,
                access_key_id=aliyun.get('access_key_id', ''),
                access_key_secret=aliyun.get('access_key_secret', ''),
                instance_type=data['instances']['type'], bandwidth=bandwidth, disk_size=disk_size,
                disk_category=data['instances'].get('disk_category', 'cloud_essd'), timeout=timeout,
                repo_name=data['repo']['name'], repo_url=data['repo']['url'], branch=data['repo']['branch'],
                network_interface=interface)
            return cls(settings)
        except (OSError, ValueError, KeyError, TypeError, ImportError) as error:
            raise CloudError('Failed to load Alibaba Cloud settings or SDK', error)

    def _request(self, region, action, **parameters):
        from aliyunsdkcore.request import CommonRequest
        request = CommonRequest()
        request.set_accept_format('json')
        request.set_domain(f'ecs.{region}.aliyuncs.com')
        request.set_version('2014-05-26')
        request.set_action_name(action)
        request.set_method('POST')
        request.set_protocol_type('https')
        request.add_query_param('RegionId', region)
        for key, value in parameters.items():
            request.add_query_param(key, str(value).lower() if isinstance(value, bool) else str(value))
        try:
            result = loads(self.clients[region].do_action_with_exception(request))
            if 'Code' in result:
                raise ValueError(f"{result['Code']}: {result.get('Message', '')}")
            return result
        except Exception as error:
            raise CloudError(f'ECS {action} failed in {region}', error)

    def _instances(self, region):
        instances, page = [], 1
        while True:
            response = self._request(region, 'DescribeInstances', **{
                'Tag.1.Key': self.TAG_KEY, 'Tag.1.Value': self.settings.testbed_id,
                'PageNumber': page, 'PageSize': 100})
            batch = response.get('Instances', {}).get('Instance', [])
            # Verify tags again before any lifecycle action.
            instances.extend(item for item in batch if any(
                tag.get('TagKey') == self.TAG_KEY and tag.get('TagValue') == self.settings.testbed_id
                for tag in item.get('Tags', {}).get('Tag', [])))
            if page * 100 >= response.get('TotalCount', len(batch)):
                return sorted(instances, key=lambda item: item['InstanceId'])
            page += 1

    def _wait(self, region, ids, status=None):
        deadline = monotonic() + self.settings.timeout
        targets = set(ids)
        while monotonic() < deadline:
            instances = {item['InstanceId']: item for item in self._instances(region)}
            if status is None:
                ready = not targets.intersection(instances)
            else:
                ready = all(identifier in instances and instances[identifier]['Status'] == status
                            for identifier in targets)
                if ready and status == 'Running':
                    ready = all(instances[identifier].get('PublicIpAddress', {}).get('IpAddress')
                                for identifier in targets)
            if ready:
                return
            sleep(3)
        raise CloudError(f'Timed out waiting for ECS instances in {region}: {ids}')

    def create_instances(self, instances):
        if not isinstance(instances, int) or instances <= 0:
            raise CloudError('nodes must be a positive integer per region')
        for region, network in self.settings.regions.items():
            parameters = {
                'Amount': instances, 'InstanceChargeType': 'PostPaid',
                'InstanceType': self.settings.instance_type, 'ImageId': network['image_id'],
                'VSwitchId': network['vswitch_id'], 'SecurityGroupId': network['security_group_id'],
                'KeyPairName': network.get('key_name', self.settings.key_name),
                'InstanceName': self.settings.testbed_id,
                'InternetChargeType': network.get('internet_charge_type', 'PayByTraffic'),
                'InternetMaxBandwidthOut': network.get('internet_max_bandwidth_out', self.settings.bandwidth),
                'SystemDisk.Category': self.settings.disk_category,
                'SystemDisk.Size': self.settings.disk_size,
                'Tag.1.Key': self.TAG_KEY, 'Tag.1.Value': self.settings.testbed_id,
                'ClientToken': str(uuid4())}
            result = self._request(region, 'RunInstances', **parameters)
            ids = result.get('InstanceIdSets', {}).get('InstanceIdSet', [])
            if len(ids) != instances:
                raise CloudError(f'ECS returned unexpected instance count in {region}: {ids}')
            self._wait(region, ids, 'Running')
        Print.heading(f'Created {instances * len(self.settings.regions)} ECS instances')

    def start_instances(self, max):
        if not isinstance(max, int) or max <= 0:
            raise CloudError('max must be positive per region')
        for region in self.clients:
            ids = [item['InstanceId'] for item in self._instances(region)
                   if item['Status'] == 'Stopped'][:max]
            for identifier in ids:
                self._request(region, 'StartInstance', InstanceId=identifier)
            if ids:
                self._wait(region, ids, 'Running')

    def stop_instances(self):
        for region in self.clients:
            instances = self._instances(region)
            starting = [item['InstanceId'] for item in instances if item['Status'] == 'Starting']
            if starting:
                self._wait(region, starting, 'Running')
                instances = self._instances(region)
            ids = [item['InstanceId'] for item in instances if item['Status'] in ('Running', 'Stopping')]
            for item in instances:
                if item['Status'] == 'Running':
                    self._request(region, 'StopInstance', InstanceId=item['InstanceId'])
            if ids:
                self._wait(region, ids, 'Stopped')

    def terminate_instances(self):
        self.stop_instances()
        for region in self.clients:
            ids = [item['InstanceId'] for item in self._instances(region)]
            for identifier in ids:
                self._request(region, 'DeleteInstance', InstanceId=identifier)
            if ids:
                self._wait(region, ids)
        Print.heading('ECS testbed destroyed; existing VPC, vSwitch, security groups and keys retained')

    def hosts(self, flat=False):
        hosts = OrderedDict()
        for region in self.clients:
            ips = [item.get('PublicIpAddress', {}).get('IpAddress', [])
                   for item in self._instances(region) if item['Status'] == 'Running']
            addresses = [values[0] for values in ips if values]
            if addresses:
                hosts[region] = addresses
        return [ip for addresses in hosts.values() for ip in addresses] if flat else hosts

    def internal_hosts(self, flat=False):
        # Public addresses keep cross-region benchmarks independent of private VPC peering.
        return self.hosts(flat)

    def print_info(self):
        for region, addresses in self.hosts().items():
            Print.heading(region)
            for address in addresses:
                print(f'ssh -i {self.settings.key_path} {self.settings.username}@{address}')
