#!/usr/bin/env python3
"""Offline input binding only. No environment credentials, network or AWS verdict."""
from __future__ import annotations

import argparse
from decimal import Decimal
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import sys


MAX_PROFILE_BYTES = 64 * 1024
MAX_ARTIFACT_BYTES = 4 * 1024 * 1024
U64_MAX = (1 << 64) - 1
ARTIFACTS = ('authorization', 'bucket_configuration', 'writer_identity_policy',
             'gc_identity_policy', 'deployment', 'workload', 'retention_and_cost_policy')
BUDGETS = ('max_wall_seconds', 'max_s3_requests', 'max_upload_bytes', 'max_download_bytes',
           'max_added_stored_bytes', 'max_evidence_bytes', 'cleanup_seconds')
SLONUMBERS = ('offered_execute_per_second', 'minimum_original_ack_per_second', 'p99_ms',
              'all_compute_loss_rto_ms', 'sustained_seconds', 'maximum_gc_backlog_bytes')
ENVIRONMENTS = tuple(f'{role}_{field}_env' for role in ('writer', 'gc')
                    for field in ('access_key', 'secret_key', 'session_token'))


def require(condition, label):
    if not condition:
        raise ValueError('invalid ' + label)


def fields(value, names, label):
    require(type(value) is dict and set(value) == set(names), label + ' fields')


def parse(raw):
    require(len(raw) <= MAX_PROFILE_BYTES, 'profile size')
    def pairs(items):
        out = {}
        for key, value in items:
            require(key not in out, 'duplicate JSON key')
            out[key] = value
        return out
    def constant(_):
        raise ValueError('invalid nonfinite JSON number')
    return json.loads(raw, object_pairs_hook=pairs, parse_constant=constant)


class Inputs:
    def __init__(self, directory):
        self.directory = Path(directory).resolve()
        self.missing = []
        self.bound = {}

    def needed(self, value, label):
        if value is None:
            self.missing.append(label)
            return False
        return True

    def text(self, value, label, pattern):
        if self.needed(value, label):
            require(type(value) is str and re.fullmatch(pattern, value) is not None, label)
        return value

    def number(self, value, label, minimum=1, maximum=U64_MAX):
        if self.needed(value, label):
            require(type(value) is int and minimum <= value <= maximum, label)
        return value

    def money(self, value, label):
        if self.text(value, label, r'(0|[1-9][0-9]{0,15})\.[0-9]{2}') is not None:
            require(Decimal(value) > 0, label)

    def identifier(self, value, label):
        if self.text(value, label, r'[1-9][0-9]{0,19}') is not None:
            require(int(value) <= U64_MAX, label)
        return value

    def identifiers(self, value, label, maximum):
        require(type(value) is list and len(value) <= maximum, label)
        if not value:
            self.missing.append(label)
        for index, item in enumerate(value):
            require(item is not None, label)
            self.identifier(item, f'{label}[{index}]')
        require(len(set(value)) == len(value), label + ' duplicates')

    def artifact(self, value, label):
        fields(value, ('path', 'sha256'), label)
        name = self.text(value['path'], label + '.path', r'[^\x00-\x1f\x7f]+')
        expected = self.text(value['sha256'], label + '.sha256', r'[0-9a-f]{64}')
        if name is None:
            return
        relative = PurePosixPath(name)
        require(not relative.is_absolute() and relative.as_posix() == name
                and '..' not in relative.parts and name != '.' and '\\' not in name,
                label + ' relative path')
        path = self.directory
        for part in relative.parts:
            path /= part
            require(not path.is_symlink(), label + ' symlink')
        if not path.is_file():
            self.missing.append(label + '.file')
            return
        before = path.stat()
        require(before.st_size <= MAX_ARTIFACT_BYTES, label + ' size')
        with path.open('rb') as stream:
            raw = stream.read(MAX_ARTIFACT_BYTES + 1)
        after = path.stat()
        require(len(raw) <= MAX_ARTIFACT_BYTES and len(raw) == before.st_size
                and (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns)
                == (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns),
                label + ' changed during read')
        actual = hashlib.sha256(raw).hexdigest()
        if expected is not None:
            require(actual == expected, label + ' digest')
        self.bound[label] = {'path': name, 'bytes': len(raw), 'sha256': actual}

    def check(self, value):
        fields(value, ('schema_version', 'target', 'namespace', 'identities', 'candidate',
                       'artifacts', 'budget', 'slo', 'time_source'), 'profile')
        require(type(value['schema_version']) is int and value['schema_version'] == 1, 'version')
        self.target(value['target'])
        n = value['namespace']
        fields(n, ('deployment', 'tenant', 'database_ids', 'worker_instance_ids', 'use_allocator'), 'namespace')
        self.identifier(n['deployment'], 'namespace.deployment')
        self.identifier(n['tenant'], 'namespace.tenant')
        self.identifiers(n['database_ids'], 'namespace.database_ids', 256)
        self.identifiers(n['worker_instance_ids'], 'namespace.worker_instance_ids', 4096)
        require(n['use_allocator'] is False, 'unqualified shared allocator')
        self.identities(value['identities'], value['target']['account_id'])
        c = value['candidate']
        fields(c, ('source_commit', 'binary_sha256', 'source_manifest_sha256'), 'candidate')
        for key, width in (('source_commit', 40), ('binary_sha256', 64), ('source_manifest_sha256', 64)):
            self.text(c[key], 'candidate.' + key, rf'[0-9a-f]{{{width}}}')
        fields(value['artifacts'], ARTIFACTS, 'artifacts')
        for name in ARTIFACTS:
            self.artifact(value['artifacts'][name], 'artifacts.' + name)
        self.budgets(value['budget'], value['slo'])
        clock = value['time_source']
        fields(clock, ('mode', 'profile'), 'time_source')
        require(clock['mode'] in ('unavailable', 'qualified'), 'time source mode')
        if clock['mode'] == 'unavailable':
            require(clock['profile'] is None, 'unavailable time profile')
        elif clock['profile'] is None:
            self.missing.append('time_source.profile')
        else:
            self.artifact(clock['profile'], 'time_source.profile')
        return {
            'schema_version': 1,
            'status': 'INPUTS_INCOMPLETE_NOT_RUN' if self.missing else 'INPUTS_COMPLETE_NOT_RUN',
            'missing': sorted(set(self.missing)),
            'bound_artifacts': self.bound,
            'actual_network_requests': 0,
            'credentials_read': False,
            'aws_standard': 'NOT_RUN',
            'production_slo': 'NOT_RUN',
            'qualified_time_actual': 'NOT_RUN',
        }

    def target(self, target):
        fields(target, ('account_id', 'region', 'bucket', 'endpoint', 'bucket_type', 'storage_class',
                        'versioning', 'default_encryption', 'kms_key_arn'), 'target')
        account = self.text(target['account_id'], 'target.account_id', r'[0-9]{12}')
        region = self.text(target['region'], 'target.region', r'[a-z]{2}-[a-z]+-[1-9][0-9]*')
        bucket = self.text(target['bucket'], 'target.bucket', r'[a-z0-9][a-z0-9-]{1,61}[a-z0-9]')
        if bucket is not None:
            require(not bucket.endswith(('--x-s3', '--ol-s3', '-s3alias')), 'general purpose bucket')
        endpoint = self.text(target['endpoint'], 'target.endpoint', r'https://s3\.[a-z0-9-]+\.amazonaws\.com')
        if endpoint is not None and region is not None:
            require(endpoint == f'https://s3.{region}.amazonaws.com', 'same-region HTTPS endpoint')
        require(target['bucket_type'] == 'general-purpose' and target['storage_class'] == 'STANDARD',
                'unqualified bucket type or storage class')
        if self.needed(target['versioning'], 'target.versioning'):
            require(target['versioning'] in ('unversioned', 'enabled', 'suspended'), 'versioning state')
        encryption = target['default_encryption']
        if self.needed(encryption, 'target.default_encryption'):
            require(encryption in ('SSE-S3', 'SSE-KMS'), 'default encryption')
        key = target['kms_key_arn']
        if encryption == 'SSE-S3':
            require(key is None, 'unused KMS key')
        elif encryption == 'SSE-KMS':
            self.text(key, 'target.kms_key_arn', r'arn:aws:kms:[a-z0-9-]+:[0-9]{12}:key/[A-Za-z0-9-]+')
        elif key is not None:
            require(False, 'KMS key without encryption selection')
        if key is not None and account is not None and region is not None:
            require(key.startswith(f'arn:aws:kms:{region}:{account}:key/'), 'same target KMS identity')

    def identities(self, identities, account):
        fields(identities, ('writer_role_arn', 'gc_role_arn', *ENVIRONMENTS), 'identities')
        for name in ('writer_role_arn', 'gc_role_arn'):
            arn = self.text(identities[name], 'identities.' + name,
                            r'arn:aws:iam::[0-9]{12}:role/[A-Za-z0-9_+=,.@/-]+')
            if arn is not None and account is not None:
                require(arn.startswith(f'arn:aws:iam::{account}:role/'), 'role account')
        if identities['writer_role_arn'] is not None and identities['gc_role_arn'] is not None:
            require(identities['writer_role_arn'] != identities['gc_role_arn'], 'separate GC identity')
        names = []
        for field in ENVIRONMENTS:
            name = self.text(identities[field], 'identities.' + field, r'SCAP_R6_[A-Z0-9_]{1,112}')
            if name is not None:
                names.append(name)
        require(len(set(names)) == len(names), 'distinct credential environment references')

    def budgets(self, budget, slo):
        fields(budget, (*BUDGETS, 'max_spend_usd'), 'budget')
        for name in BUDGETS:
            self.number(budget[name], 'budget.' + name)
        self.money(budget['max_spend_usd'], 'budget.max_spend_usd')
        fields(slo, (*SLONUMBERS, 'maximum_unknown_parts_per_million',
                     'lost_original_ack_transactions', 'cost_per_million_original_ack_usd'), 'slo')
        for name in SLONUMBERS:
            self.number(slo[name], 'slo.' + name)
        self.number(slo['maximum_unknown_parts_per_million'], 'slo.maximum_unknown_parts_per_million', 0, 1_000_000)
        require(type(slo['lost_original_ack_transactions']) is int and slo['lost_original_ack_transactions'] == 0,
                'zero lost original ACK target')
        self.money(slo['cost_per_million_original_ack_usd'], 'slo.cost_per_million_original_ack_usd')
        offered, ack = slo['offered_execute_per_second'], slo['minimum_original_ack_per_second']
        if offered is not None and ack is not None:
            require(ack <= offered, 'ACK target exceeds offered workload')
        wall, cleanup, sustained = budget['max_wall_seconds'], budget['cleanup_seconds'], slo['sustained_seconds']
        if wall is not None and cleanup is not None and sustained is not None:
            require(sustained + cleanup < wall, 'whole-run and cleanup budget')


def main(arguments=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('profile', type=Path)
    parser.add_argument('--output', type=Path)
    args = parser.parse_args(arguments)
    try:
        with args.profile.open('rb') as source:
            raw = source.read(MAX_PROFILE_BYTES + 1)
        result = Inputs(args.profile.parent).check(parse(raw))
        result['profile_sha256'] = hashlib.sha256(raw).hexdigest()
        status = 2 if result['missing'] else 0
    except (ValueError, OSError, TypeError, OverflowError):
        # Never echo arbitrary supplied values, file contents or possible secrets.
        result = {'schema_version': 1, 'status': 'INVALID_INPUTS_NOT_RUN',
                  'actual_network_requests': 0, 'credentials_read': False,
                  'aws_standard': 'NOT_RUN', 'production_slo': 'NOT_RUN'}
        status = 1
    rendered = json.dumps(result, sort_keys=True, indent=2) + '\n'
    if args.output:
        with args.output.open('x', encoding='utf-8') as output:
            output.write(rendered)
    print(rendered, end='')
    return status


if __name__ == '__main__':
    sys.exit(main())
