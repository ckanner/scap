#!/usr/bin/env python3
"""Semantic counterexamples over an already fully audited original context.

Counterfactual copies are disposable hard links. Changed files are replaced,
never modified in place. Only the small changed-file patches are retained in
the output; native images are not copied or uploaded once per control.
"""
from __future__ import annotations

import argparse
import copy
import hashlib
import json
import os
from pathlib import Path
import shutil
import tarfile
import tempfile

import spec
import audit_context
import oracle
from audit_common import (canonical, descriptor, digest, equal, inventory, lines,
                          moment, parse, read, require, sha)

COMMON = ('missing-original-request', 'missing-slow-response', 'changed-request-identity',
          'changed-original-random-result', 'changed-one-blob', 'changed-budget',
          'replayed-original-execute', 'reused-worker-identity', 'surviving-cache',
          'unreaped-owned-process', 'wrong-binary-or-native-archive', 'changed-frozen-source',
          'missing-resource-samples')
PERMITS = ('excess-payload-get', 'excess-target-put', 'excess-local-image', 'late-control-response',
           'hot-query-restored-image', 'recovery-permit-never-returned')
FAULTS = ('helper-substituted-for-daemon', 'wrong-daemon-pid', 'no-kernel-group-oom',
          'controller-kill-substituted-for-oom', 'only-filler-enospc', 'unrelated-fd-enospc',
          'changed-head-fault-cut', 'removed-original-unknown')
DEFAULT = ('default-quota-shrunk', 'sparse-or-repeated-capacity-input', 'missing-capacity-ack',
           'missing-quota-tail', 'missing-over-quota-attempt', 'changed-capacity-page-count',
           'changed-quota-authority')


def applicable(profile):
    if profile == 'permits-v1':
        return COMMON + PERMITS
    if profile == 'daemon-faults-v1':
        return COMMON + FAULTS
    if profile == 'capacity-gib1-v1':
        return COMMON + ('removed-original-unknown', 'missing-capacity-ack')
    return COMMON + DEFAULT


class Edit:
    def __init__(self, directory, context):
        self.directory, self.context, self.changed = Path(directory), context, set()
        self.line_patches = {}

    def bytes(self, name, raw):
        require(not name.startswith('closed-image/'), 'counterfactual-context', 'controls cannot modify the audited native image')
        path = self.directory / name
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_name(path.name + '.counterfactual-new')
        with temporary.open('xb') as stream:
            stream.write(raw)
        os.replace(temporary, path)
        self.changed.add(name)

    def json(self, name, value):
        self.bytes(name, (canonical(value) + '\n').encode())

    def jsonl(self, name, values):
        self.bytes(name, b''.join((canonical(value) + '\n').encode() for value in values))

    def stream(self, name, alter):
        source = self.directory / name
        target = source.with_name(source.name + '.counterfactual-new')
        changed = 0
        patches = []
        with source.open('rb') as incoming, target.open('xb') as outgoing:
            for line_number, raw in enumerate(incoming, 1):
                value = parse(raw)
                replacement = alter(value)
                if replacement is not None:
                    changed += 1
                    patches.append({'line': line_number, 'original_sha256': sha(raw), 'replacement': replacement})
                    for row in replacement:
                        outgoing.write((canonical(row) + '\n').encode())
                else:
                    outgoing.write(raw)
        require(changed > 0, 'counterfactual-construction', 'no original row matched directed control')
        os.replace(target, source)
        self.changed.add(name)
        self.line_patches[name] = patches

    def raw(self, value, transform, prefix=''):
        raw = descriptor(self.directory / prefix, value)
        new = transform(raw)
        checksum = sha(new)
        name = ('pipe-raw/counterfactual-' if prefix else 'raw/') + checksum
        self.bytes(prefix + name, new)
        return {'file': name, 'bytes': len(new), 'sha256': checksum}

    def sdk(self):
        import audit_sdk
        return {name: lines(self.directory / name, optional=True) for name in audit_sdk.FILES}

    def save_sdk(self, files):
        ordered = sorted((row for values in files.values() for row in values), key=lambda row: (moment(row), row['serial']))
        for serial, row in enumerate(ordered, 1):
            row['serial'] = serial
        for name, rows in files.items():
            if rows or (self.directory / name).exists():
                self.jsonl(name, sorted(rows, key=lambda row: row['serial']))

    def events(self, rows):
        for serial, row in enumerate(rows, 1):
            row['serial'] = serial
        self.jsonl('events.jsonl', rows)

    def changed_syscall(self, label, transform):
        name = label + '.syscalls'
        old = (self.directory / name).read_text()
        new = transform(old)
        require(new != old, 'counterfactual-construction', 'syscall counterexample had no actual target')
        self.bytes(name, new.encode())
        events = lines(self.directory / 'events.jsonl')
        for row in events:
            if row['event'] == 'syscall_observer_reaped' and row['label'] == label:
                row['sha256'] = sha(new.encode())
        self.events(events)

    def bookkeeping(self):
        if (self.directory / 'raw-budget').exists():
            amount = sum(path.stat().st_size for path in (self.directory / 'raw').iterdir())
            self.bytes('raw-budget', (str(amount) + '\n').encode())
        if (self.directory / 'capacity-capture.json').exists():
            capture = read(self.directory / 'capacity-capture.json')
            original = capture['original_public_files']
            for name in self.changed:
                if name.startswith('capacity-actual/'):
                    path = self.directory / name
                    original[name.removeprefix('capacity-actual/')] = {'bytes': path.stat().st_size, 'sha256': digest(path)}
            self.json('capacity-capture.json', capture)

    def preserve_patch(self, output, name):
        location = output / name
        location.mkdir(mode=0o700)
        records = {}
        for relative in sorted(self.changed):
            source = self.directory / relative
            destination = location / 'changed' / relative
            destination.parent.mkdir(parents=True, exist_ok=True)
            records[relative] = {'bytes': source.stat().st_size, 'sha256': digest(source)}
            if relative in self.line_patches:
                patch = {'original': self.context.original[relative], 'replace_lines': self.line_patches[relative]}
                destination = destination.with_name(destination.name + '.line-patch.json')
                destination.write_text(canonical(patch) + '\n')
                records[relative]['patch'] = destination.relative_to(location).as_posix()
            else:
                shutil.copyfile(source, destination)
        (location / 'patch.json').write_text(canonical({'schema': 1, 'status': 'COUNTERFACTUAL_NOT_ACTUAL',
            'base_profile': self.context.profile, 'base_commit': self.context.commit, 'changed_files': records}) + '\n')


def one_call(files, predicate):
    return next(row for row in files['sdk.jsonl'] if row['event'] == 'call_started' and predicate(row['command']))


def inject_s3(edit, call, predicate):
    rows = lines(edit.directory / 's3.jsonl')
    by = {kind: {row['request_serial']: row for row in rows if row['event'] == kind}
          for kind in ('request', 'forwarded', 'response', 'delivered')}
    original = next(row for row in by['request'].values() if predicate(row)
                    and row['request_serial'] in by['delivered'])
    previous = original['request_serial']
    serial = max(by['request']) + 1
    begin, end = moment(call['request']), moment(call['terminal'])
    require(end - begin > 10, 'counterfactual-construction', 'no original interval for directed network counterexample')
    for index, kind in enumerate(('request', 'forwarded', 'response', 'delivered'), 1):
        row = copy.deepcopy(by[kind][previous])
        row.update(serial=len(rows)+1, request_serial=serial, monotonic_ns=str(begin+index), phase=call['command']['id'].split('/')[0])
        rows.append(row)
    edit.jsonl('s3.jsonl', rows)


def original_call(files, identifier):
    values = [row for row in files['sdk.jsonl'] if row['id'] == identifier]
    return {'command': next(row['command'] for row in values if row['event'] == 'call_started'),
            'request': next(row for row in values if row['event'] == 'http_request'),
            'terminal': next(row for row in values if row['event'] in ('http_response', 'http_error')),
            'finish': next(row for row in values if row['event'] == 'call_finished')}


def mutate_shared(edit, name):
    if name == 'changed-budget':
        value = read(edit.directory / 'plan.json'); value['deadlines']['ordinary_ms'] += 1
        edit.json('plan.json', value); return 'fixed-budget'
    if name == 'wrong-binary-or-native-archive':
        value = read(edit.directory / 'run.json')
        value['tools']['worker' if edit.context.profile.startswith('capacity-') else 'server']['sha256'] = '0'*64
        edit.json('run.json', value); return 'binary-provenance'
    if name == 'changed-frozen-source':
        value = read(edit.directory / 'run.json')
        original = edit.directory / value['fixture']['archive']
        target = original.with_name('counterfactual-source.tar.gz')
        manifest = value['fixture']['inputs']
        selected = 'experiments/resource-recovery-stress/spec.py'
        with tarfile.open(original, 'r:gz') as incoming, tarfile.open(target, 'w:gz') as outgoing:
            import io
            for member in incoming.getmembers():
                raw = incoming.extractfile(member).read()
                if member.name == selected:
                    raw += b'\n# counterfactual source mismatch\n'
                    member.size = len(raw)
                    manifest[selected] = sha(raw)
                outgoing.addfile(member, io.BytesIO(raw))
        edit.bytes(value['fixture']['archive'], target.read_bytes()); target.unlink()
        value['fixture']['archive_sha256'] = digest(original)
        value['fixture']['input_sha256'] = sha(canonical(manifest).encode())
        edit.json('run.json', value); return 'frozen-source'
    return None


def changed_original_random(raw):
    """Change the last statement's original i64 random value, leaving its shape."""
    require(raw[:8] == b'SCAPRES1' and raw[8:12] == b'\x02\0\0\0' and len(raw) > 25
            and raw[-25] == 1 and b'original_' in raw,
            'counterfactual-target', 'fixed original random i64 result shape missing')
    position = len(raw) - 24  # i64 value precedes the two final 8-byte counters.
    return raw[:position] + bytes([raw[position] ^ 1]) + raw[position+1:]


def mutate_service(edit, name):
    shared = mutate_shared(edit, name)
    if shared:
        return shared
    files = edit.sdk()
    first = one_call(files, lambda row: row['operation'] == 'execute' and row['kind'] == 'bulk')
    identifier = first['id']
    events = lines(edit.directory / 'events.jsonl')
    if name in ('missing-original-request', 'missing-slow-response'):
        kind = 'http_request' if name == 'missing-original-request' else 'http_response'
        files['sdk.jsonl'] = [row for row in files['sdk.jsonl'] if not (row['id'] == identifier and row['event'] == kind)]
        edit.save_sdk(files)
        return 'original-request' if kind == 'http_request' else 'original-slow-response'
    if name == 'changed-request-identity':
        row = original_call(files, identifier)['request']
        def change(raw):
            value = parse(raw); value['request']['id'] = str(int(value['request']['id'])+1)
            return canonical(value).encode()
        row['request'] = edit.raw(row['request'], change)
        edit.save_sdk(files); return 'original-identity'
    if name == 'changed-original-random-result':
        row = next(row for row in files['acks.jsonl'] if row['id'] == identifier)
        row['encoded_result'] = edit.raw(row['encoded_result'], changed_original_random)
        edit.save_sdk(files); return 'original-result'
    if name == 'changed-one-blob':
        files['rows.jsonl'][0]['rows'][0][1]['blob']['sha256'] = '0'*64
        edit.save_sdk(files); return 'every-original-blob'
    if name == 'replayed-original-execute':
        copied = copy.deepcopy(first); copied['serial'] = 10**9
        files['sdk.jsonl'].append(copied)
        events.append({'event': 'sdk_command_issued', 'command': copied['command'],
                       'monotonic_ns': copied['monotonic_ns'], 'wall_ns': copied['wall_ns']})
        edit.events(events); edit.save_sdk(files); return 'original-call-denominator'
    labels = [row['label'] for row in events if row['event'] == 'daemon_ready']
    label = labels[0]
    if name == 'reused-worker-identity':
        ready = [row for row in events if row['event'] == 'daemon_ready']
        ready[1]['worker_instance'] = ready[0]['worker_instance']
        edit.events(events); return 'worker-identity'
    if name in ('surviving-cache', 'helper-substituted-for-daemon', 'wrong-daemon-pid'):
        label = 'oom-before-head-victim' if name != 'surviving-cache' else label
        value = read(edit.directory / (label + '.preexec.json'))
        if name == 'surviving-cache': value['cache_entries'] = ['database.sqlite']
        elif name == 'helper-substituted-for-daemon': value['source'] = 'pressure_helper_self_report'
        else: value['reported_pid'] += 1
        edit.json(label + '.preexec.json', value)
        return 'cold-cache-empty' if name == 'surviving-cache' else 'daemon-identity'
    if name == 'unreaped-owned-process':
        edit.events([row for row in events if not (row['event'] == 'daemon_reaped' and row['label'] == label)])
        return 'owned-process-exit'
    if name == 'missing-resource-samples':
        edit.bytes(label + '.resources.jsonl', b''); return 'daemon-resources'
    if name in ('excess-payload-get', 'excess-target-put', 'hot-query-restored-image', 'bounded-s2-prepermit-metadata-gets'):
        if name == 'hot-query-restored-image':
            chosen = one_call(files, lambda row: '/probe/hot/' in row['id'])
        elif name == 'bounded-s2-prepermit-metadata-gets':
            chosen = one_call(files, lambda row: row['id'] == 'mixed-p1-copy/contender/s2')
        else:
            chosen = one_call(files, lambda row: row['id'] == 'cold-p1-n2/contender/cold-b')
        call = original_call(files, chosen['id'])
        scope = chosen['command']['scope']
        prefix = ('/scap-test/scap-object/v1/{deployment}/{tenant}/{database}/inc/{incarnation}/gen/{generation}/storage/').format(**scope)
        if name == 'bounded-s2-prepermit-metadata-gets':
            low, high = moment(call['request']), moment(call['terminal'])
            predicate = lambda row: row['method'] == 'GET' and low <= moment(row) <= high
        else:
            method = 'PUT' if name == 'excess-target-put' else 'GET'
            predicate = lambda row: row['method'] == method and row['path'].startswith(prefix)
        inject_s3(edit, call, predicate)
        return {'excess-payload-get': 'recovery-payload-io', 'excess-target-put': 'recovery-target-put',
                'hot-query-restored-image': 'hot-query-no-restore', 'bounded-s2-prepermit-metadata-gets': None}[name]
    if name == 'excess-local-image':
        chosen = original_call(files, 'cold-p1-n2/contender/cold-b')
        daemon = 'cold-p1-n2'; config = read(edit.directory / (daemon + '.config.json'))
        proof = read(edit.directory / (daemon + '.preexec.json'))
        timestamp = (int(chosen['request']['wall_ns']) + int(chosen['terminal']['wall_ns'])) // 2
        wall = f'{timestamp//1_000_000_000}.{timestamp%1_000_000_000:09}'
        line = f"{proof['reported_pid']} {wall} openat(AT_FDCWD, \"{config['cache_directory']}/counterfactual/database.sqlite\", O_RDWR|O_CREAT|O_EXCL, 0600) = 4095 <0.000001>\n"
        edit.changed_syscall(daemon, lambda raw: raw + line); return 'recovery-local-image'
    if name == 'late-control-response':
        chosen = original_call(files, 'cold-p1-n2/probe/hot/0')
        gates = lines(edit.directory / 's3.jsonl')
        released = next(row for row in gates if row['event'] == 'gate_released' and row['gate'] == 'cold-p1-n2/cold-a')
        chosen['finish']['monotonic_ns'] = str(moment(released)+1)
        edit.save_sdk(files); return 'control-during-recovery'
    if name == 'recovery-permit-never-returned':
        chosen = original_call(files, 'cold-p1-n2/after-release/cold-b')
        chosen['terminal']['response'] = edit.raw(chosen['terminal']['response'],
            lambda raw: canonical({'ok': False, 'error': {'code': 'RECOVERY_BUSY', 'message': 'RECOVERY_BUSY'}}).encode())
        chosen['terminal']['status'] = 503
        chosen['finish'].pop('value')
        chosen['finish'].update(ok=False, error={'name': 'ServiceError', 'code': 'RECOVERY_BUSY',
            'outcome': None, 'receipt': None, 'message': 'RECOVERY_BUSY'})
        edit.save_sdk(files); return 'original-outcome'
    if name == 'no-kernel-group-oom':
        label = 'oom-before-head-victim'
        before = read(edit.directory / (label + '.preexec.json'))
        after = read(edit.directory / (label + '.postexec.json'))
        after['controls']['memory.events'] = before['controls']['memory.events']
        edit.json(label + '.postexec.json', after); return 'daemon-group-oom'
    if name == 'controller-kill-substituted-for-oom':
        row = next(row for row in events if row['event'] == 'daemon_kernel_oom_observed')
        command = read(edit.directory / row['command_file'])
        name_out = command['stdout']['file']
        raw = descriptor(edit.directory, command['stdout']).replace(b'Result=oom-kill\n', b'Result=signal\n')
        edit.bytes(name_out, raw)
        command['stdout'].update(bytes=len(raw), sha256=sha(raw)); edit.json(row['command_file'], command)
        return 'daemon-group-oom'
    if name == 'only-filler-enospc':
        edit.changed_syscall('enospc-after-head-victim', lambda raw: raw.replace('ENOSPC', 'ENOBUFS'))
        return 'daemon-enospc-fd'
    if name == 'unrelated-fd-enospc':
        edit.changed_syscall('enospc-after-head-victim', lambda raw: raw.replace('database.sqlite-wal', 'unrelated-log')
                             .replace('database.sqlite', 'unrelated-image'))
        return 'daemon-enospc-fd'
    if name == 'changed-head-fault-cut':
        rows = lines(edit.directory / 's3.jsonl')
        arrived = next(row for row in rows if row['event'] == 'gate_arrived' and row['gate'] == 'oom-before-head')
        row = copy.deepcopy(next(row for row in rows if row['event'] == 'request' and row['request_serial'] == arrived['request_serial']))
        row.update(event='forwarded', serial=len(rows)+1, monotonic_ns=str(moment(arrived)+1))
        rows.append(row); edit.jsonl('s3.jsonl', rows); return 'original-s3-denominator'
    if name == 'removed-original-unknown':
        chosen = original_call(files, 'oom-before-head/pending')
        chosen['finish']['ok'] = True
        edit.save_sdk(files); return 'original-unknown'
    raise ValueError('unimplemented directed service control: ' + name)


def capacity_pipe(edit, predicate, change):
    ledger = lines(edit.directory / 'capacity-actual/capacity-pipes.jsonl')
    pending = {}
    for row in ledger:
        raw = descriptor(edit.directory / 'capacity-actual', row['raw'])
        value = parse(raw)
        if row['direction'] == 'request': pending[row['worker']] = value
        if predicate(row, value, pending.get(row['worker'])):
            row['raw'] = edit.raw(row['raw'], lambda raw: (canonical(change(parse(raw))) + '\n').encode(), prefix='capacity-actual/')
            edit.jsonl('capacity-actual/capacity-pipes.jsonl', ledger)
            return row, pending.get(row['worker'])
    raise ValueError('actual capacity target missing for directed control')


def mutate_capacity(edit, name):
    shared = mutate_shared(edit, name)
    if shared: return shared
    prefix = 'capacity-actual/'
    history = prefix + 'history.jsonl'
    if name in ('missing-original-request', 'missing-slow-response', 'replayed-original-execute'):
        rows = lines(edit.directory / (prefix + 'capacity-pipes.jsonl'))
        selected = next(index for index, row in enumerate(rows) if row['direction'] == 'request'
                        and parse(descriptor(edit.directory / prefix, row['raw'])).get('op') == 'session_execute')
        if name == 'missing-original-request': rows.pop(selected)
        elif name == 'missing-slow-response': rows.pop(selected+1)
        else: rows.insert(selected+1, copy.deepcopy(rows[selected]))
        for index, row in enumerate(rows, 1): row['serial'] = index
        edit.jsonl(prefix + 'capacity-pipes.jsonl', rows); return 'capacity-original-pipes'
    if name == 'changed-request-identity':
        capacity_pipe(edit, lambda row, value, pending: row['direction'] == 'request' and value.get('op') == 'session_execute',
                      lambda value: dict(value, id=value['id']+1))
        return 'capacity-original-pipes'
    if name == 'changed-original-random-result':
        def changed(value):
            value['value']['result']['encoded'] = list(changed_original_random(bytes(value['value']['result']['encoded'])))
            return value
        capacity_pipe(edit, lambda row, value, pending: row['direction'] == 'response' and pending
                      and pending['op'] == 'session_execute' and value['ok'], changed)
        return 'original-random-result'
    if name == 'changed-one-blob':
        def changed(value):
            value['value']['statements'][0]['rows'][0][1]['sha256'] = '0'*64
            return value
        capacity_pipe(edit, lambda row, value, pending: row['direction'] == 'response' and pending
                      and pending.get('hash_blobs') and value['value']['statements'][0]['rows'], changed)
        return 'every-original-blob'
    if name == 'reused-worker-identity':
        found = [False]
        def replace(row):
            if row['event'] == 'worker_started' and row['worker'] == 2:
                row['worker'] = 1; found[0] = True; return [row]
        edit.stream(history, replace); return 'capacity-original-pipes'
    if name == 'surviving-cache':
        edit.stream(history, lambda row: [dict(row, local_cache_deleted=False)] if row['event'] == 'all_compute_and_local_cache_lost' else None)
        return 'cold-cache-empty'
    if name == 'unreaped-owned-process':
        edit.stream(history, lambda row: [] if row['event'] == 'worker_stopped' and row['worker'] == 1 else None)
        return 'owned-process-exit'
    if name == 'missing-resource-samples':
        edit.bytes(prefix + 'worker-resources-1.jsonl', b''); return 'daemon-resources'
    if name == 'missing-capacity-ack':
        rows = lines(edit.directory / (prefix + 'ack-ledger.jsonl'))
        edit.jsonl(prefix + 'ack-ledger.jsonl', rows[:-1])
        return 'all-39-original-results' if edit.context.profile == 'capacity-gib1-v1' else 'capacity-all-original-acks'
    if name == 'removed-original-unknown':
        edit.stream(history, lambda row: [dict(row, ok=True, error=None)] if row['event'] == 'client_observed'
                    and row['operation'] == 'session_execute' and row['request_id'] == 39 else None)
        return 'capacity-original-pipes'
    if name == 'sparse-or-repeated-capacity-input':
        rows = lines(edit.directory / (prefix + 'input-ledger.jsonl'))
        selected = next(row for row in rows if row['event'] == 'input_prepared' and row['changes'])
        selected['changes'][0]['sha256'] = sha(bytes(spec.BLOB_BYTES))
        edit.jsonl(prefix + 'input-ledger.jsonl', rows); return 'capacity-independent-payload'
    if name in ('changed-capacity-page-count', 'default-quota-shrunk'):
        ledger = lines(edit.directory / (prefix + 'capacity-pipes.jsonl'))
        indices = []
        pending = None
        for index, row in enumerate(ledger):
            value = parse(descriptor(edit.directory / prefix, row['raw']))
            if row['direction'] == 'request': pending = value
            elif pending and pending['op'] == 'session_info': indices.append(index)
        index = indices[0] if name == 'changed-capacity-page-count' else indices[-1]
        def transform(raw):
            value = parse(raw)
            value['value']['page_count'] = spec.CACHE_PAGES - (32 + 18*511 if name == 'changed-capacity-page-count' else 1)
            return (canonical(value)+'\n').encode()
        ledger[index]['raw'] = edit.raw(ledger[index]['raw'], transform, prefix=prefix)
        edit.jsonl(prefix + 'capacity-pipes.jsonl', ledger)
        return 'capacity-page-progression' if name == 'changed-capacity-page-count' else 'capacity-default-quota'
    if name == 'missing-quota-tail':
        def changed(value):
            value['value']['statements'][0]['rows'].pop()
            return value
        capacity_pipe(edit, lambda row, value, pending: row['direction'] == 'response' and pending
                      and pending.get('sql') == "SELECT name FROM sqlite_schema WHERE name GLOB 'padding_*' ORDER BY name", changed)
        return 'capacity-quota-tail'
    if name == 'missing-over-quota-attempt':
        def changed(value):
            value['ok'] = True; value.pop('error', None); value['value'] = {'state': 'unknown'}
            return value
        _, pending = capacity_pipe(edit, lambda row, value, pending: row['direction'] == 'response' and pending
                      and pending['op'] == 'session_execute' and not value['ok'], changed)
        edit.stream(history, lambda row: [dict(row, ok=True, error=None)] if row['event'] == 'client_observed'
                    and row['operation'] == 'session_execute' and row['request_id'] == pending['id'] else None)
        return 'capacity-over-quota-attempt'
    if name == 'changed-quota-authority':
        seen = [0]
        def selected(row, value, pending):
            if row['direction'] == 'response' and pending and pending['op'] == 'authority_info':
                seen[0] += 1
                return seen[0] == 3
            return False
        def changed(value):
            value['value']['head']['revision'] += 1
            return value
        capacity_pipe(edit, selected, changed); return 'capacity-quota-authority'
    raise ValueError('unimplemented directed capacity control: ' + name)


def run(directory, output):
    directory, output = Path(directory).resolve(), Path(output).resolve()
    require(not output.is_relative_to(directory) and not output.exists(),
            'counterfactual-output', 'new output must be outside all original evidence')
    output.mkdir(parents=True, mode=0o700)
    context = audit_context.establish(directory)
    outcomes = []
    try:
        for name in applicable(context.profile) + ('irrelevant-summary-changed',) + (
                ('bounded-s2-prepermit-metadata-gets',) if context.profile == 'permits-v1' else ()):
            with tempfile.TemporaryDirectory(prefix='scap-r3-counterfactual-', dir=output.parent) as temporary:
                trial = Path(temporary) / 'evidence'
                shutil.copytree(directory, trial, copy_function=os.link)
                edit = Edit(trial, context)
                if name == 'irrelevant-summary-changed':
                    value = read(trial / 'run.json'); value['irrelevant_controller_summary'] = {'pretend_speed': 10**18}
                    edit.json('run.json', value); expected = None
                else:
                    expected = (mutate_capacity(edit, name) if context.profile.startswith('capacity-')
                                else mutate_service(edit, name))
                edit.bookkeeping()
                edit.preserve_patch(output, name)
                try:
                    observation = oracle.audit_counterfactual(trial, context)
                except Exception as error:
                    guard = getattr(error, 'guard', None)
                    require(expected is not None and guard == expected,
                            'counterfactual-wrong-guard', name + ': expected ' + str(expected) + ', got ' + repr(error))
                    outcomes.append({'name': name, 'status': 'REJECTED_COUNTERFACTUAL_NOT_ACTUAL',
                                     'expected_guard': expected, 'observed_guard': guard})
                else:
                    require(expected is None, 'counterfactual-accepted', 'negative control accepted: ' + name)
                    outcomes.append({'name': name, 'status': 'ACCEPTED_POSITIVE_COUNTERFACTUAL_NOT_ACTUAL'})
        # The same unmodified semantics are evaluated after every mutation;
        # this is not an optional native-skip actual entry point.
        unchanged = oracle.audit_counterfactual(directory, context)
        require(unchanged['status'] == 'COUNTERFACTUAL_ACCEPTED_NOT_ACTUAL', 'unchanged-positive', 'original semantics changed')
    finally:
        context.verify_originals()
    report = {'schema': 1, 'status': 'PASS_ACTUAL_BASELINE_AND_SEMANTIC_CONTROLS',
              'profile': context.profile, 'actual_baseline': context.report,
              'controls_are_actual_database_runs': False, 'controls': outcomes,
              'negative_count': len(applicable(context.profile)), 'unchanged_positive': 'PASSED',
              'original_bytes_rehashed_after_controls': True, 'production_slo_passed': False,
              'aws_standard': 'NOT_RUN'}
    (output / 'report.json').write_text(canonical(report) + '\n')
    return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('evidence', type=Path)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(run(args.evidence, args.output), sort_keys=True, indent=2))
