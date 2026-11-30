#!/usr/bin/env python3
"""Fixed actual recovery/resource matrix. Missing qualification is never a PASS."""
from __future__ import annotations

import argparse
import copy
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import sys
import tempfile
import time

import spec
from evidence import (ROOT, archive_fixture, digest, fixture_inputs, module, owned_command,
                      persist, RawStore, require, safe_path, Trace, verify_command)
from proxy import Proxy
from runtime import Daemon, Probe, free_port


def head_path(scope):
    return '/scap-test/scap-object/v1/{deployment}/{tenant}/{database}/head'.format(**scope)


def prerequisite(directory, profile):
    storage = os.statvfs(directory)
    free = storage.f_bavail * storage.f_frsize
    required = (spec.BOUNDS['default_quota_startup_free_bytes']
                if profile == 'capacity-default-quota-v1' else spec.BOUNDS['startup_free_bytes'])
    actual = {'platform': sys.platform, 'statvfs': {'available_bytes': free,
              'required_bytes': required, 'block_size': storage.f_frsize},
              'sudo': shutil.which('sudo'), 'strace': shutil.which('strace'),
              'systemd': Path('/run/systemd/system').is_dir(),
              'cgroup_v2': Path('/sys/fs/cgroup/cgroup.controllers').is_file()}
    require('LLVM_PROFILE_FILE' not in os.environ and not any('instrument-coverage' in os.environ.get(key, '')
            for key in ('RUSTFLAGS', 'CARGO_ENCODED_RUSTFLAGS')), 'runtime must not contribute unit profile counts')
    actual['qualified'] = sys.platform == 'linux' and free >= required
    if not profile.startswith('capacity-'):
        actual['qualified'] &= bool(actual['sudo'] and actual['strace'])
    if profile == 'daemon-faults-v1':
        actual['qualified'] &= actual['systemd'] and actual['cgroup_v2']
    return actual


class Suite:
    def __init__(self, args, record, trace, private):
        self.args, self.record, self.trace, self.private = args, record, trace, Path(private)
        self.evidence = args.evidence.resolve()
        self.raw = RawStore(self.evidence)
        self.network = module('recovery_network_process_fixture', ROOT / 'experiments/object-network/run.py')
        self.backend = self.network.Backend(args.weed.resolve(), self.private / 'backend', 1024, 32)
        self.proxy = None
        self.probe = None
        self.daemons = []
        self.started = time.monotonic()
        self.run_seconds = spec.DEADLINES['permits_run_seconds' if args.profile == 'permits-v1'
                                          else 'daemon_faults_run_seconds']
        self.tokens = {tenant: secrets.token_hex(32) for tenant in spec.PRINCIPALS}
        self.originals = {}

    def remaining(self, requested=40):
        left = self.run_seconds - (time.monotonic() - self.started)
        require(left > 0, 'fixed overall actual workload deadline')
        require(shutil.disk_usage(self.private).free >= spec.BOUNDS['minimum_free_bytes'],
                'original running disk guard; retain failed evidence')
        require(self.proxy is None or not self.proxy.errors, 'proxy original capture failed')
        return min(left, requested)

    def start(self):
        self.backend.start()
        self.trace.emit('backend_started', processes=self.backend.identities(), capacity=self.backend.capacity)
        self.proxy = Proxy(self.backend.port, self.raw, Trace(self.evidence, 's3.jsonl'))
        environment = dict(os.environ, SCAP_RECOVERY_ACCESS=self.backend.access,
                           SCAP_RECOVERY_SECRET=self.backend.secret)
        self.environment = environment
        self.probe = Probe(self.args.node.resolve(), self.private, self.evidence,
                           {'source_root': str(ROOT), 'tokens': self.tokens,
                            'principals': spec.PRINCIPALS}, self.trace)

    def daemon(self, label, worker, permits=1, kernel=None):
        value = {
            'version': 1, 'listen': f'127.0.0.1:{free_port()}', 'worker_instance': str(worker),
            'cache_directory': str(self.private / label / 'cache'),
            's3': {'endpoint': self.proxy.endpoint, 'region': 'us-east-1', 'bucket': 'scap-test',
                   'access_key_env': 'SCAP_RECOVERY_ACCESS', 'secret_key_env': 'SCAP_RECOVERY_SECRET',
                   'session_token_env': None, 'allow_http': True, 'timeout_ms': spec.DEADLINES['s3_ms']},
            'admission': copy.deepcopy(spec.ADMISSION),
            'cache': {'pages_per_actor': spec.CACHE_PAGES, 'parallel_recoveries': permits},
            'transport': copy.deepcopy(spec.TRANSPORT), 'output': copy.deepcopy(spec.OUTPUT),
            'catalogue': copy.deepcopy(spec.RESTORE_ADMISSION), 'restore': copy.deepcopy(spec.RESTORE),
            'credentials': [{'sha256': __import__('hashlib').sha256(self.tokens[tenant].encode()).hexdigest(),
                             'deployment': '901', 'tenant': tenant, 'principal': principal, 'provision': True}
                            for tenant, principal in spec.PRINCIPALS.items()],
        }
        daemon = Daemon(label, self.args.server.resolve(), value, self.environment,
                        self.private, self.evidence, self.trace, kernel_fault=kernel)
        self.daemons.append(daemon)
        return daemon.start()

    def command(self, daemon, scope, identifier, operation, **fields):
        self.remaining()
        return {'id': identifier, 'scope': scope, 'endpoint': daemon.endpoint,
                'operation': operation, **fields}

    def call(self, daemon, scope, identifier, operation, *, expected=None, **fields):
        value = self.probe.call(self.command(daemon, scope, identifier, operation, **fields),
                                self.remaining(spec.DEADLINES['client_recovery_ms'] / 1000 + 5))
        if expected is None:
            require(value['ok'], 'original SDK call failed: ' + repr(value))
            return value['value']
        require(not value['ok'] and value['error']['code'] == expected,
                'rejected at the wrong original boundary: ' + repr(value))
        return value

    def seed(self, daemon, name, scope, *, hot=False):
        base = f'seed/{name}'
        created = self.call(daemon, scope, base + '/create', 'create', nonce='1')
        self.call(daemon, scope, base + '/activate', 'activate',
                  input={'expectedRevision': created['revision'], 'nonce': '2'})
        originals = [base + '/execute-1']
        self.call(daemon, scope, originals[0], 'execute', request_id='1', kind='schema')
        for batch in range(1 if hot else spec.SEED_BATCHES):
            identifier = base + '/execute-' + str(batch + 2)
            self.call(daemon, scope, identifier, 'execute', request_id=str(batch + 2),
                      kind='hot' if hot else 'bulk', first=batch * spec.SEED_BATCH_ROWS)
            originals.append(identifier)
        self.originals[name] = originals

    def verify_database(self, daemon, label, name, scope, *, original_name=None, hot=False):
        count = 1 if hot else spec.SEED_ROWS
        for first in range(0, count, 64):
            self.call(daemon, scope, f'{label}/rows/{name}/{first}', 'query', kind='rows',
                      first=first, last=min(count, first + 64))
        for index, original in enumerate(self.originals.get(original_name or name, [])):
            resolved = self.call(daemon, scope, f'{label}/lookup/{name}/{index}', 'lookup', original=original)
            require(resolved['state'] == 'committed', 'original ACK disappeared')

    def permits(self):
        self.proxy.set_phase('seed')
        seed = self.daemon('permits-seed', spec.WORKER_INSTANCES['permits_seed'], 2)
        for name, scope in spec.SCOPES.items():
            self.seed(seed, name, scope, hot=name == 'hot')
        source = spec.SCOPES['s2']
        status = self.call(seed, source, 'seed/s2/snapshot-status', 'status')
        snapshot = self.call(seed, source, 'seed/s2/snapshot-prepare', 'snapshot_prepare',
                             input={'creator': spec.PRINCIPALS[source['tenant']], 'operation': '9001',
                                    'expected_revision': status['revision'],
                                    'expected_head_serial': status['head_serial'], 'label': 'R3 original 32 MiB'})
        self.call(seed, source, 'seed/s2/snapshot-capture', 'snapshot_capture', prepared=snapshot)
        seed.close()
        for ordinal, (name, permits, roles) in enumerate(spec.PERMIT_CASES):
            self.trace.emit('case_begin', case=name, permits=permits, roles=roles)
            self.proxy.set_phase(name)
            daemon = self.daemon(name, spec.WORKER_INSTANCES['permits_cases'][ordinal], permits)
            self.call(daemon, spec.SCOPES['hot'], name + '/hot-open', 'open')
            commands, prepared, copy_plan = {}, None, None
            if 'copy' in roles:
                state = self.call(daemon, spec.SCOPES['copy'], name + '/copy-status', 'status')
                begun = self.call(daemon, spec.SCOPES['copy'], name + '/copy-begin', 'compact_begin',
                                  input={'expectedHeadSerial': state['head_serial']})
                copy_plan = begun['storage']['plan']['serial']
            if 's2' in roles:
                prepared = self.call(daemon, source, name + '/s2-prepare', 'prepare_restore',
                    input={'name': 'r3-' + name, 'restore_operation': str(10000 + ordinal),
                           'expected_name_revision': None, 'options': {'quota': {'mode': 'default'}},
                           'source_scope': source, 'snapshot': snapshot['reference']})
                for phase in spec.RESTORE_PHASES[:2]:
                    observed = self.call(daemon, source, name + '/s2-' + phase, 'resume_restore',
                                         reference=prepared['reference'])
                    require(observed['phase'] == phase, 'fixed original S2 preparation step')
            held = []
            pending = []
            for index, role in enumerate(roles):
                scope = spec.SCOPES[role]
                operation = 'compact_copy' if role == 'copy' else 'resume_restore' if role == 's2' else 'open'
                fields = {'input': {'planSerial': copy_plan}} if role == 'copy' else (
                    {'reference': prepared['reference']} if role == 's2' else {})
                command = self.command(daemon, scope, name + '/contender/' + role, operation, **fields)
                commands[role] = command
                if index < permits:
                    gate = self.proxy.arm(name + '/' + role, 'GET', self.proxy.first_chunk(head_path(scope)))
                    future = self.probe.submit(command)
                    self.proxy.wait(gate)
                    held.append(gate)
                    pending.append((role, future))
                else:
                    command['timeout_ms'] = spec.DEADLINES['probe_ms']
                    result = self.probe.call(command, self.remaining(6))
                    require(not result['ok'] and result['error']['code'] == spec.PERMIT_REJECTION,
                            'excess recovery did not reject at shared permit: ' + repr(result))
            probes = []
            for index in range(spec.PERMIT_PROBES['hot_query']):
                probes.append(self.command(daemon, spec.SCOPES['hot'], f'{name}/probe/hot/{index}',
                                           'query', kind='counts', timeout_ms=spec.DEADLINES['probe_ms']))
            for group, scope in (('same', spec.SCOPES[roles[0]]), ('cross', spec.SCOPES['hot'])):
                for index in range(2):
                    probes.append(self.command(daemon, scope, f'{name}/probe/{group}/{index}',
                                               'status', timeout_ms=spec.DEADLINES['probe_ms']))
            futures = [self.probe.submit(command) for command in probes]
            for future in futures:
                require(future.result(self.remaining(6))['ok'], 'short probe failed while recovery held')
            for gate in held:
                self.proxy.resolve(gate)
            for role, future in pending:
                require(future.result(self.remaining(1800))['ok'], 'original accepted recovery failed')
            for role in roles[permits:]:
                command = dict(commands[role], id=name + '/after-release/' + role)
                command.pop('timeout_ms', None)
                require(self.probe.call(command, self.remaining(1800))['ok'], 'recovery permit not reusable')
            if copy_plan is not None:
                self.call(daemon, spec.SCOPES['copy'], name + '/copy-abort', 'compact_abort',
                          input={'planSerial': copy_plan})
            if prepared is not None:
                for phase in spec.RESTORE_PHASES[3:]:
                    observed = self.call(daemon, source, name + '/s2-' + phase, 'resume_restore',
                                         reference=prepared['reference'])
                    require(observed['phase'] == phase, 'fixed original S2 finalization step')
                target = prepared['reference']['creation']['scope']
                state = self.call(daemon, target, name + '/s2-target-status', 'status')
                require(state['sequence'] == '0' and state['active'] is False, 'S2 new target authority')
                self.verify_database(daemon, name, 's2-target', target)
            for role in roles:
                self.verify_database(daemon, name, role, spec.SCOPES[role])
            daemon.close()
            self.trace.emit('case_end', case=name)

    def faults(self):
        for ordinal, case in enumerate(spec.FAULT_CASES):
            name = case['name']
            scope = dict(spec.SCOPES['cold-a'], database=str(801 + ordinal))
            hot = dict(spec.SCOPES['hot'], database=str(901 + ordinal))
            workers = spec.WORKER_INSTANCES['faults'][ordinal]
            self.trace.emit('case_begin', case=name, scope=scope, hot_scope=hot)
            self.proxy.set_phase(name + '/seed')
            seed = self.daemon(name + '-seed', workers[0])
            self.seed(seed, name, scope)
            self.seed(seed, name + '-hot', hot, hot=True)
            seed.close()
            self.proxy.set_phase(name)
            mode = 'memory' if case['fault'] == 'group_oom' else 'disk'
            victim = self.daemon(name + '-victim', workers[1], kernel=mode)
            victim.wait_pressure('pressure_ready')
            if name != 'enospc-cold-image':
                state = self.call(victim, scope, name + '/victim-status', 'status')
                taken = self.call(victim, scope, name + '/victim-takeover', 'takeover',
                                 input={'expectedRevision': state['revision'], 'nonce': '300'})
                self.call(victim, scope, name + '/victim-activate', 'activate',
                          input={'expectedRevision': taken['revision'], 'nonce': '301'})
            self.trace.emit('fault_basis', case=name, head=self.proxy.objects[head_path(scope)],
                            path=head_path(scope))
            if name == 'enospc-cold-image':
                gate = self.proxy.arm(name, 'GET', self.proxy.first_chunk(head_path(scope)))
                command = self.command(victim, scope, name + '/fault-open', 'open')
            else:
                gate = self.proxy.arm(name, 'PUT', head_path(scope),
                                      'before_forward' if name == 'oom-before-head' else 'after_response')
                command = self.command(victim, scope, name + '/pending', 'execute',
                                        request_id=str(spec.SEED_ACKS + 1), kind='update', first=0)
            future = self.probe.submit(command)
            self.proxy.wait(gate)
            victim.trigger()
            if mode == 'memory':
                victim.wait_oom()
                self.proxy.resolve(gate, discard=True)
            else:
                victim.wait_pressure('private_mount_full')
                self.proxy.resolve(gate)
            result = future.result(self.remaining(40))
            require(not result['ok'], 'original fault unexpectedly returned success')
            if mode == 'memory':
                require(result['error']['outcome'] == 'unknown', 'original OOM request lost UNKNOWN')
            elif name == 'enospc-after-head':
                require(result['error']['outcome'] in ('unknown', 'committed'),
                        'post-HEAD ENOSPC lost committed/unknown meaning')
            if mode == 'disk':
                victim.release_pressure()
            if name == 'enospc-cold-image':
                self.call(victim, hot, name + '/permit-reused', 'open')
            victim.close()
            self.proxy.set_phase(name + '/recovery')
            recovered = self.daemon(name + '-recovered', workers[2], kernel=mode + '-recovery')
            self.call(recovered, scope, name + '/cold-open', 'open')
            if name != 'enospc-cold-image':
                resolved = self.call(recovered, scope, name + '/pending-lookup', 'lookup', original=name + '/pending')
                if name == 'oom-before-head':
                    require(resolved['state'] == 'unknown', 'unforwarded HEAD unexpectedly committed')
                    cancelled = self.call(recovered, scope, name + '/pending-cancel', 'cancel', original=name + '/pending')
                    require(cancelled['state'] == 'cancelled', 'same original identity did not acquire cancellation barrier')
                else:
                    require(resolved['state'] == 'committed', 'upstream accepted HEAD was lost')
            self.verify_database(recovered, name, name, scope)
            self.verify_database(recovered, name, name + '-hot', hot, hot=True)
            recovered.close()
            self.trace.emit('case_end', case=name)

    def close(self):
        errors = []
        if self.proxy is not None:
            for gate in self.proxy.gates:
                if not gate.resolved.is_set():
                    self.proxy.resolve(gate, discard=True)
        for daemon in reversed(self.daemons):
            try:
                daemon.close()
            except BaseException as error:
                errors.append(repr(error))
        if self.probe is not None:
            try:
                self.probe.close()
            except BaseException as error:
                errors.append(repr(error))
        if self.proxy is not None:
            try:
                self.proxy.close()
            except BaseException as error:
                errors.append(repr(error))
        try:
            stopped = self.backend.stop()
            self.trace.emit('backend_stopped', processes=stopped)
        except BaseException as error:
            errors.append(repr(error))
        self.record['cleanup_errors'] = errors
        for path in self.private.rglob('credentials.env'):
            path.unlink()
        (self.private / 'probe.private.json').unlink(missing_ok=True)
        require(not errors, 'owned cleanup failed: ' + repr(errors))


def main(args):
    require(__debug__, 'assertions required')
    directory = args.evidence.resolve()
    directory.mkdir(parents=True, exist_ok=False, mode=0o700)
    trace = Trace(directory, 'events.jsonl')
    record = {'schema': 1, 'profile': args.profile, 'status': 'NOT_RUN',
              'started_monotonic_ns': str(time.monotonic_ns()), 'aws_standard': 'NOT_RUN',
              'device_cold_cache': 'NOT_RUN', 'production_slo_passed': False}
    suite = None
    try:
        persist(directory / 'plan.json', spec.PLAN)
        record['preflight'] = prerequisite(args.private_root or directory.parent, args.profile)
        persist(directory / 'preflight.json', record['preflight'])
        require(record['preflight']['qualified'], 'NOT_RUN: fixed disk/kernel/observer requirements unavailable')
        if args.preflight_only:
            record['status'] = 'PREREQUISITES_ONLY_NOT_ACTUAL'
            return
        record['commit'] = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip()
        record['fixture'] = archive_fixture(directory, record['commit'])
        require(args.build_record is not None and args.weed is not None, 'frozen actual build and backend required')
        if args.profile.startswith('capacity-'):
            capacity = module('recovery_capacity_orchestration', Path(__file__).with_name('capacity.py'))
            capacity.run(args, record, trace)
        else:
            require(args.server is not None and args.node is not None, 'formal daemon and Node required')
            verify_command(owned_command(['sudo', '-n', 'true'], directory, 'sudo-qualification', 5))
            record['tools'] = {name: {'path': str(safe_path(path)), 'sha256': digest(path)}
                               for name, path in (('server', args.server), ('node', args.node),
                                                  ('weed', args.weed), ('strace', Path(shutil.which('strace'))))}
            build = module('recovery_service_build', ROOT / 'experiments/object-service/build.py')
            receipt = build.verify(args.build_record, args.server)
            require(receipt['source_commit'] == record['commit'], 'build does not bind current frozen commit')
            (directory / 'build').mkdir()
            build.capture_receipt(args.build_record, args.server, directory / 'build')
            private = tempfile.mkdtemp(prefix='scap-r3-', dir=args.private_root)
            record['private_directory'] = private
            record['status'] = 'FAILED'
            suite = Suite(args, record, trace, private)
            suite.start()
            if args.profile == 'permits-v1':
                suite.permits()
            else:
                suite.faults()
            suite.close()
            suite = None
            build.verify(args.build_record, args.server)
        require(record['fixture']['inputs'] == fixture_inputs(), 'fixture changed during actual run')
        require(subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip() == record['commit'],
                'source commit changed during actual run')
        record['status'] = 'OBSERVED_NEEDS_INDEPENDENT_AUDIT'
    except BaseException as error:
        record['error'] = repr(error)
        raise
    finally:
        if suite is not None:
            try:
                suite.close()
            except BaseException as error:
                record['cleanup_error'] = repr(error)
        record['finished_monotonic_ns'] = str(time.monotonic_ns())
        persist(directory / 'run.json', record)
    oracle = module('recovery_independent_final', Path(__file__).with_name('oracle.py'))
    print(json.dumps(oracle.audit(directory), sort_keys=True))


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--profile', choices=spec.PLAN['profiles'], required=True)
    parser.add_argument('--evidence', type=Path, required=True)
    parser.add_argument('--private-root', type=Path)
    parser.add_argument('--preflight-only', action='store_true')
    parser.add_argument('--server', type=Path)
    parser.add_argument('--worker', type=Path)
    parser.add_argument('--weed', type=Path)
    parser.add_argument('--node', type=Path)
    parser.add_argument('--build-record', type=Path)
    main(parser.parse_args())
