#!/usr/bin/env python3
"""One bounded real-S3 invocation timing run; no retries or synthetic actuals."""
import argparse
import hashlib
import http.client
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import subprocess
import tempfile
import threading
import time

import fault_shared
import fault_spec as spec
import shared
import stages

original = fault_shared.runtime()
NET, build, sha = original.NET, original.build, original.sha


class Trace(original.Trace):
    def __init__(self, path, rows, size, request_event=None, requests=None):
        super().__init__(path)
        self.row_limit, self.byte_limit, self.bytes = rows, size, 0
        self.request_event, self.request_limit, self.requests = request_event, requests, 0

    def emit(self, event, **fields):
        with self.lock:
            row = {'schema': 1, 'sequence': self.sequence + 1, 'event': event,
                   'monotonic_ns': time.monotonic_ns(), **fields}
            data = (json.dumps(row, sort_keys=True) + '\n').encode()
            count = self.requests + (event == self.request_event)
            if self.sequence >= self.row_limit or self.bytes + len(data) > self.byte_limit \
                    or self.request_limit is not None and count > self.request_limit:
                raise ValueError('frozen trace/request budget: ' + self.path.name)
            with self.path.open('ab') as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
            self.sequence, self.bytes, self.requests = row['sequence'], self.bytes + len(data), count
            return row


class Hub(original.Hub):
    """Bounded storage initialization; original relay and one-shot rules intact."""
    def __init__(self, backend_port, evidence, events):
        self.backend_port, self.events = backend_port, events
        self.history = Trace(evidence / 'history.jsonl', spec.BOUNDS['history_rows'],
                             spec.BOUNDS['history_bytes'], 'object_request', spec.BOUNDS['s3_requests'])
        self.lock, self.http_serial, self.s3_serial = threading.RLock(), 0, 0
        self.rules, self.servers, self.errors, self.reads = {}, [], [], {}
        self.phase = 'setup'
        self.sink_url = self.start_sink()


class BudgetWatch:
    """Bounded sampling records actual spans; it is not a kernel disk quota."""
    def __init__(self, evidence, private, events):
        self.evidence, self.private, self.events = evidence, private, events
        self.stopped, self.errors = threading.Event(), []
        self.samples, self.peak_evidence, self.peak_backend, self.minimum_free, self.max_gap_ns = 0, 0, 0, None, 0
        self.peak_logs = {}
        self.previous = None
        self.final_sample = None
        self.events.emit('resource_observer_started', target_interval_ms=spec.BOUNDS['sample_interval_ms'],
                         maximum_gap_ms=spec.BOUNDS['sample_max_gap_ms'])
        self.thread = threading.Thread(target=self.sample, daemon=True)
        self.thread.start()

    @staticmethod
    def size(path):
        if not path.exists():
            return 0
        total = 0
        for item in path.rglob('*'):
            if item.is_symlink():
                raise ValueError('evidence/private symlink')
            try:
                total += item.stat().st_blocks * 512
            except FileNotFoundError:
                pass  # A private native file may be removed during sampling.
        return total

    def sample_once(self, final=False):
        if self.samples >= spec.BOUNDS['resource_samples']:
            raise ValueError('frozen resource sample denominator')
        now = time.monotonic_ns()
        gap = now - self.previous if self.previous is not None else 0
        allocated, backend = self.size(self.evidence), self.size(self.private / 'backend')
        free = shutil.disk_usage(self.evidence).free
        logs = {name: (self.private / name).stat().st_size for name in spec.CHILD_LOGS
                if (self.private / name).is_file()}
        completed = time.monotonic_ns()
        row = self.events.emit('resource_sample', sample=self.samples + 1, sample_started_ns=now,
            sample_completed_ns=completed, evidence_bytes=allocated, backend_bytes=backend,
            free_bytes=free, child_logs=logs, final=final)
        self.samples += 1
        self.previous, self.max_gap_ns = now, max(self.max_gap_ns, gap)
        self.peak_evidence, self.peak_backend = max(self.peak_evidence, allocated), max(self.peak_backend, backend)
        self.minimum_free = free if self.minimum_free is None else min(self.minimum_free, free)
        for path, size in logs.items():
            self.peak_logs[path] = max(self.peak_logs.get(path, 0), size)
        if final:
            self.final_sample = row
        if allocated > spec.BOUNDS['evidence_bytes'] or backend > spec.BOUNDS['backend_bytes'] \
                or free < spec.BOUNDS['minimum_free_bytes']:
            raise ValueError('frozen evidence/backend/free reserve')
        if any(size > spec.BOUNDS['child_log_bytes'] for size in logs.values()):
            raise ValueError('child log byte budget')
        if gap > spec.BOUNDS['sample_max_gap_ms'] * 10**6 or completed - now > spec.BOUNDS['sample_max_gap_ms'] * 10**6:
            raise ValueError('frozen resource observation gap/span')

    def sample(self):
        try:
            while not self.stopped.is_set():
                self.sample_once()
                self.stopped.wait(spec.BOUNDS['sample_interval_ms'] / 1000)
        except BaseException as error:
            self.errors.append(repr(error))

    def check(self):
        if self.errors:
            raise RuntimeError(self.errors)

    def close(self):
        self.events.emit('resource_observer_stop_requested')
        self.stopped.set()
        self.thread.join(timeout=2)
        if self.thread.is_alive():
            raise RuntimeError('budget observer did not finish')
        self.sample_once(final=True)
        self.events.emit('resource_observer_stopped', final_sample=self.samples)
        self.events.emit('resource_sample_summary', samples=self.samples, target_interval_ms=spec.BOUNDS['sample_interval_ms'],
            max_gap_ns=self.max_gap_ns, peak_evidence_bytes=self.peak_evidence,
            peak_backend_bytes=self.peak_backend, minimum_free_bytes=self.minimum_free,
            final_evidence_bytes=self.final_sample['evidence_bytes'], final_backend_bytes=self.final_sample['backend_bytes'],
            peak_child_log_bytes=self.peak_logs,
            errors=list(self.errors), hard_cap=False)
        self.check()


class Diagnostics:
    def __init__(self, evidence, events, token):
        self.evidence, self.events, self.token = evidence, events, token
        self.raw = shared.support.RawStore(evidence)
        self.gets, self.bytes, self.ledger_bytes = 0, {'invocation': 0, 'lifecycle': 0}, 0
        self.boundaries = []

    def boundary(self, name, worker, port):
        if name != spec.BOUNDARIES[len(self.boundaries)]:
            raise ValueError('unplanned diagnostic boundary order')
        self.boundaries.append(name)
        for kind in ('invocation', 'lifecycle'):
            if self.gets >= spec.BOUNDS['diagnostic_gets']:
                raise ValueError('diagnostic GET budget')
            self.gets += 1
            row = {'event': 'diagnostic_response', 'attempt': self.gets, 'boundary': name, 'worker': worker,
                'kind': kind, 'request_ns': time.monotonic_ns(), 'request': {'method': 'GET',
                'url': f'http://127.0.0.1:{port}/diagnostics/{kind}',
                'token_sha256': hashlib.sha256(self.token.encode()).hexdigest()}}
            connection = http.client.HTTPConnection('127.0.0.1', port, timeout=spec.DEADLINES['diagnostic_seconds'])
            error = None
            try:
                connection.request('GET', '/diagnostics/' + kind, headers={'Authorization': 'Bearer ' + self.token})
                response = connection.getresponse()
                body = response.read(spec.BOUNDS['diagnostic_response_bytes'] + 1)
                row.update(status=response.status, response=self.raw.save(body), content_type=response.getheader('Content-Type'))
                self.bytes[kind] += len(body)
                if response.status != 200 or len(body) > spec.BOUNDS['diagnostic_response_bytes'] \
                        or self.bytes[kind] > spec.BOUNDS['diagnostic_endpoint_bytes']:
                    raise ValueError('diagnostic status/byte budget')
                (stages.parse if kind == 'invocation' else shared.lifecycle.parse)(json.loads(body))
            except BaseException as observed:
                error = observed
                row.update(event='diagnostic_error', error=repr(observed))
            finally:
                row['response_ns'] = time.monotonic_ns()
                connection.close()
                encoded = (json.dumps(row, sort_keys=True) + '\n').encode()
                if self.ledger_bytes + len(encoded) > spec.BOUNDS['diagnostic_ledger_bytes']:
                    raise ValueError('diagnostic ledger budget')
                with (self.evidence / 'diagnostics.jsonl').open('ab') as stream:
                    stream.write(encoded)
                    stream.flush()
                    os.fsync(stream.fileno())
                self.ledger_bytes += len(encoded)
            if error is not None:
                raise error
            self.events.emit('diagnostic_boundary', boundary=name, kind=kind, attempt=row['attempt'],
                             response=row['response'], response_ns=row['response_ns'], worker=worker)


def start_worker(args, private, events, backend, worker, port, endpoint, token, diagnostic_token):
    cache = private / (worker + '-cache')
    cache.mkdir(mode=0o700)
    events.emit('empty_cache', worker=worker, entries=[])
    config = private / (worker + '.json')
    value = spec.configuration(worker, port, cache, endpoint, hashlib.sha256(token.encode()).hexdigest(),
                               hashlib.sha256(diagnostic_token.encode()).hexdigest())
    build.save_receipt(config, value)
    (args.evidence / (worker + '-config.json')).write_bytes(config.read_bytes())
    with (private / (worker + '.log')).open('wb') as log:
        requested = time.monotonic_ns()
        child = subprocess.Popen([str(args.binary), str(config)], stdout=log, stderr=log, stdin=subprocess.DEVNULL,
            env=dict(os.environ, SCAP_TEST_ACCESS=backend.access, SCAP_TEST_SECRET=backend.secret))
    identity = NET.process_identity(child)
    events.emit('service_started', worker=worker, identity=identity, spawn_requested_ns=requested,
                cache_directory=str(cache), binary_sha256=sha(args.binary), configuration_sha256=sha(config))
    until = time.monotonic() + spec.DEADLINES['startup_seconds']
    try:
        while time.monotonic() < until:
            if child.poll() is not None:
                raise RuntimeError('service exited during startup')
            connection = http.client.HTTPConnection('127.0.0.1', port, timeout=.3)
            try:
                connection.request('GET', '/healthz')
                response = connection.getresponse()
                body = response.read(4097)
                events.emit('readiness_probe', worker=worker, status=response.status,
                            body_sha256=hashlib.sha256(body).hexdigest(), body_bytes=len(body))
                if response.status == 200 and json.loads(body) == {'status': 'alive', 'protocol': 1}:
                    break
            except (OSError, ValueError, http.client.HTTPException):
                time.sleep(.02)
            finally:
                connection.close()
        else:
            raise TimeoutError('worker startup deadline')
    except BaseException:
        child.kill()
        NET.wait_child(child, spec.DEADLINES['kill_seconds'])
        raise
    events.emit('service_ready', worker=worker, identity=identity)
    return child, identity, cache


def preflight(args):
    if not __debug__ or os.environ.get('PYTHONOPTIMIZE'):
        raise ValueError('assertions are required')
    if any(key in os.environ for key in ('LLVM_PROFILE_FILE', 'NODE_V8_COVERAGE')) or any(
            'instrument-coverage' in os.environ.get(key, '') for key in ('RUSTFLAGS', 'CARGO_ENCODED_RUSTFLAGS')):
        raise ValueError('actual cannot use unit coverage instrumentation')
    startup_free = shutil.disk_usage(args.evidence.parent).free
    if startup_free < spec.BOUNDS['startup_free_bytes']:
        raise ValueError('frozen fault startup reserve')
    if subprocess.check_output([str(args.node), '--version'], text=True).strip() != 'v22.16.0':
        raise ValueError('Node must be exactly 22.16.0')
    tracked = set(subprocess.check_output(['git', 'ls-files'], cwd=shared.ROOT, text=True).splitlines())
    names = sorted(path.relative_to(shared.ROOT).as_posix() for path in shared.fixture_files())
    if not set(names) <= tracked:
        raise ValueError('publish all frozen sources before actual')
    subprocess.run(['git', 'diff', '--quiet', 'HEAD', '--', *names], cwd=shared.ROOT, check=True)
    build.verify(args.build_record, args.binary)
    return startup_free


def cleanup_step(errors, label, operation):
    """Retain the first failure and continue reaping every independently owned child."""
    try:
        operation()
    except BaseException as error:
        errors.append({'step': label, 'error': repr(error)})


def run(args):
    for name in ('binary', 'node', 'weed', 'build_record', 'evidence'):
        setattr(args, name, getattr(args, name).resolve())
    startup_free = preflight(args)
    args.evidence.mkdir(mode=0o700, parents=True, exist_ok=False)
    before, started = original.source(), time.monotonic_ns()
    events = Trace(args.evidence / 'events.jsonl', spec.BOUNDS['events_rows'], spec.BOUNDS['events_bytes'],
                   'http_request', spec.BOUNDS['http_posts'])
    report = {'status': 'FAILED', 'profile': spec.NAME, 'started_ns': started,
              'aws_standard': 'NOT_RUN', 'production_slo': 'NOT_RUN'}
    temporary = tempfile.TemporaryDirectory(prefix='scap-invocation-fault-', dir=args.evidence.parent)
    private = Path(temporary.name)
    service = probe = hub = backend = watch = None
    def expired(*_):
        raise TimeoutError('frozen 600-second fault deadline')
    previous_handler = signal.signal(signal.SIGALRM, expired)
    previous_timer = signal.setitimer(signal.ITIMER_REAL, spec.DEADLINES['run_seconds'])
    try:
        build.save_receipt(args.evidence / 'plan.json', spec.plan())
        original.archive_source(args.evidence, before)
        (args.evidence / 'build').mkdir()
        receipt = build.capture_receipt(args.build_record, args.binary, args.evidence / 'build')
        build.save_receipt(args.evidence / 'inputs.json', {
            'source_commit': subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=shared.ROOT, text=True).strip(),
            'source_manifest_sha256': sha(args.evidence / 'source.json'),
            'source_archive_sha256': sha(args.evidence / 'source.tar'), 'build_source_commit': receipt['source_commit'],
            'build_receipt_sha256': sha(args.evidence / 'build/build-receipt.json'),
            'tools': {name: {'path': str(path), 'sha256': sha(path)} for name, path in
                      (('scapd', args.binary), ('node', args.node), ('weed', args.weed))}})
        events.emit('run_started', started_ns=started, private_directory=str(private), startup_free_bytes=startup_free)
        watch = BudgetWatch(args.evidence, private, events)
        backend = NET.Backend(args.weed, private / 'backend', volume_size_mib=64, max_volumes=2)
        backend.start()
        events.emit('backend_started', identities=backend.identities(), binary_sha256=sha(args.weed))
        hub = Hub(backend.port, args.evidence, events)
        ports = {}
        for worker in spec.WORKERS:
            ports[worker] = NET.free_port(set(ports.values()))
        s3 = {worker: hub.s3(worker) for worker in spec.WORKERS}
        endpoints = {worker: hub.http(worker, ports[worker]) for worker in spec.WORKERS}
        token, diagnostic_token = secrets.token_hex(24), secrets.token_hex(32)
        events.emit('configuration', s3_endpoints=s3, endpoints=endpoints,
            access_key_sha256=hashlib.sha256(backend.access.encode()).hexdigest(),
            credential_sha256=hashlib.sha256(token.encode()).hexdigest(),
            diagnostic_sha256=hashlib.sha256(diagnostic_token.encode()).hexdigest())
        service, identity, cache = start_worker(args, private, events, backend, 'primary', ports['primary'],
                                               s3['primary'], token, diagnostic_token)
        client = private / 'client.json'
        build.save_receipt(client, {'evidence': str(args.evidence), 'endpoints': endpoints, 'token': token,
            'scope': spec.SCOPE, 'commands': spec.COMMANDS, 'seedSql': spec.SEED_SQL, 'finalRows': spec.FINAL_ROWS})
        probe = original.Probe(args.node, client, private, events)
        diag = Diagnostics(args.evidence, events, diagnostic_token)
        def boundary(name, worker='primary'):
            watch.check()
            if hub.errors:
                raise RuntimeError(hub.errors)
            diag.boundary(name, worker, ports[worker])
        hub.phase_to('seed')
        probe.call('seed')
        boundary('seed_end')
        for phase, command, gate, fields, held, ended in (
            ('head_hold', 'head_hold', 'head_put', {'method': 'PUT', 'path': spec.HEAD, 'nonce': '11'}, 'head_held', 'head_end'),
            ('put_hold', 'immutable_put_hold', 'immutable_put', {'method': 'PUT'}, 'put_held', 'put_end')):
            hub.phase_to(phase)
            hub.arm(gate, channel='s3', worker='primary', kind='hold', **fields)
            probe.send(command)
            hub.wait(gate)
            boundary(held)
            hub.release(gate)
            probe.wait(command)
            boundary(ended)
        hub.phase_to('readback_hold')
        hub.arm('readback_prepare', channel='s3', worker='primary', method='PUT', kind='hold')
        probe.send('immutable_readback_hold')
        witness = hub.wait('readback_prepare')
        requests = [json.loads(line) for line in (args.evidence / 'history.jsonl').read_bytes().splitlines()]
        request = next(row for row in requests if row['event'] == 'object_request'
                       and row['request_serial'] == witness['request_serial'])
        if not request['path'].startswith(spec.PREFIX) or request['if_none_match'] != '*':
            raise ValueError('readback preparation did not bind an original immutable PUT')
        hub.arm('immutable_readback', channel='s3', worker='primary', method='GET', path=request['path'], kind='hold')
        hub.release('readback_prepare')
        hub.wait('immutable_readback')
        boundary('readback_held')
        hub.release('immutable_readback')
        probe.wait('immutable_readback_hold')
        boundary('readback_end')
        hub.phase_to('sql_error')
        probe.call('sql_error')
        boundary('sql_error_end')
        hub.phase_to('group')
        hub.arm('queue_gate', channel='s3', worker='primary', method='GET', path=spec.HEAD, kind='hold')
        probe.send('group_blocker')
        hub.wait('queue_gate')
        for command in spec.GROUPS['group']:
            probe.send(command['id'])
            original.wait_forwarded(args.evidence / 'events.jsonl', command['id'])
        probe.call('overflow')
        boundary('queue_held')
        hub.arm('group_head', channel='s3', worker='primary', method='PUT', path=spec.HEAD, nonce='34', kind='hold')
        hub.release('queue_gate')
        probe.wait('group_blocker')
        hub.wait('group_head')
        boundary('group_head_held')
        hub.release('group_head')
        for command in spec.GROUPS['group']:
            probe.wait(command['id'])
        boundary('group_end')
        hub.phase_to('s3_blackhole')
        hub.arm('s3_blackhole', channel='s3', worker='primary', method='GET', path=spec.HEAD, kind='blackhole')
        probe.call('s3_blackhole')
        hub.wait('s3_blackhole')
        boundary('s3_error_end')
        hub.phase_to('response_loss')
        hub.arm('lost_member_reply', channel='http', worker='primary', command='http_response_loss', kind='drop')
        probe.call('http_response_loss')
        hub.wait('lost_member_reply')
        boundary('response_loss_end')
        boundary('before_crash')
        events.emit('crash_requested', worker='primary', identity=identity)
        service.kill()
        status, usage = NET.wait_child(service, spec.DEADLINES['kill_seconds'])
        events.emit('service_stopped', worker='primary', identity=identity, status=status, usage=usage)
        if status != -signal.SIGKILL:
            raise ValueError('primary was not killed')
        service = None
        discarded = [{'path': str(path.relative_to(cache)), 'bytes': path.stat().st_size, 'sha256': sha(path)}
                     for path in sorted(cache.rglob('*')) if path.is_file()]
        if not discarded:
            raise ValueError('no observed private image to discard')
        shutil.rmtree(cache)
        events.emit('cache_discarded', worker='primary', files=discarded, exists=cache.exists())
        hub.phase_to('restart')
        service, identity, cache = start_worker(args, private, events, backend, 'restarted', ports['restarted'],
                                               s3['restarted'], token, diagnostic_token)
        boundary('fresh_restart', 'restarted')
        probe.call('resume')
        hub.phase_to('lookup')
        for command in spec.COMMANDS:
            if command['operation'] in ('lookup', 'cancel'):
                probe.call(command['id'])
        boundary('after_settlement', 'restarted')
        probe.finish()
        probe = None
        events.emit('shutdown_requested', worker='restarted', identity=identity)
        service.send_signal(signal.SIGINT)
        status, usage = NET.wait_child(service, spec.DEADLINES['shutdown_seconds'])
        events.emit('service_stopped', worker='restarted', identity=identity, status=status, usage=usage)
        if status != 0 or list(cache.iterdir()):
            raise ValueError('service shutdown/cache cleanup failed')
        service = None
        events.emit('cache_cleaned', worker='restarted', entries=[])
        hub.close()
        if hub.errors:
            raise RuntimeError(hub.errors)
        hub = None
        events.emit('backend_stopped', processes=backend.stop(verify=True))
        backend = None
        watch.close()
        watch = None
        after = original.source()
        build.save_receipt(args.evidence / 'source-after.json', after)
        if after != before:
            raise ValueError('source changed during actual')
        build.verify(args.build_record, args.binary)
        report['status'] = 'OBSERVED_NOT_AUDITED'
    except BaseException as error:
        report['error'] = repr(error)
        raise
    finally:
        cleanup_errors = []
        signal.setitimer(signal.ITIMER_REAL, *previous_timer)
        signal.signal(signal.SIGALRM, previous_handler)
        if hub is not None:
            for rule in hub.rules.values():
                rule.released.set()
        if probe is not None:
            def stop_probe():
                if probe.child.poll() is None:
                    probe.child.kill()
                NET.wait_child(probe.child, spec.DEADLINES['kill_seconds'])
                probe.thread.join(timeout=3)
                probe.log.close()
            cleanup_step(cleanup_errors, 'probe', stop_probe)
        if service is not None:
            def stop_service():
                if service.poll() is None:
                    service.kill()
                NET.wait_child(service, spec.DEADLINES['kill_seconds'])
            cleanup_step(cleanup_errors, 'service', stop_service)
        if hub is not None:
            cleanup_step(cleanup_errors, 'hub', hub.close)
        if backend is not None:
            cleanup_step(cleanup_errors, 'backend', backend.stop)
        if watch is not None:
            cleanup_step(cleanup_errors, 'budget-observer', watch.close)
        for name in ('primary.log', 'restarted.log', 'probe.stderr.log'):
            path = private / name
            if path.exists():
                if path.stat().st_size > spec.BOUNDS['child_log_bytes']:
                    cleanup_errors.append({'step': name, 'error': 'child log byte budget; original retained privately'})
                else:
                    cleanup_step(cleanup_errors, name, lambda: shutil.copyfile(path, args.evidence / name))
        if cleanup_errors:
            report['status'] = 'FAILED'
        report['cleanup_errors'] = cleanup_errors
        report['finished_ns'] = time.monotonic_ns()
        report['final_free_bytes'] = shutil.disk_usage(args.evidence).free
        if report['final_free_bytes'] < spec.BOUNDS['minimum_free_bytes']:
            report['status'] = 'FAILED'
            report['cleanup_errors'].append({'step': 'final-free-reserve', 'error': 'runtime free reserve'})
        build.save_receipt(args.evidence / 'result.json', report)
        if BudgetWatch.size(args.evidence) > spec.BOUNDS['evidence_bytes']:
            report['status'] = 'FAILED'
            report['cleanup_errors'].append({'step': 'final-evidence', 'error': 'final evidence byte ceiling'})
            build.save_receipt(args.evidence / 'result.json', report)
        if report['status'] == 'OBSERVED_NOT_AUDITED':
            temporary.cleanup()
        else:
            temporary._finalizer.detach()
    if report['status'] != 'OBSERVED_NOT_AUDITED':
        raise RuntimeError(report['cleanup_errors'])
    print(json.dumps(report, sort_keys=True), flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('binary', 'build-record', 'weed', 'node', 'evidence'):
        parser.add_argument('--' + name, type=Path, required=True)
    run(parser.parse_args())
