"""Independent exact workload denominators and real recovery/fault cuts."""
from __future__ import annotations

from collections import Counter

import spec
import audit_kernel
import audit_s3
from audit_common import (data_prefix, descriptor, equal, head_path, lines, moment,
                          object_frame, only, parse, read, require, seconds_fields, sha, stat_fields)
from audit_sdk import check_rows


class Contract:
    def __init__(self, directory, data, network, daemons, events, wire):
        self.directory, self.data, self.network = directory, data, network
        self.daemons, self.events, self.wire = daemons, events, wire
        self.used = set()
        self.seed_originals = {}
        self.row_total = 0

    def call(self, identifier, operation, scope, daemon, *, ok=True, **fields):
        require(identifier in self.data['calls'] and identifier not in self.used,
                'fixed-call-denominator', 'fixed original call missing/reused: ' + identifier)
        self.used.add(identifier)
        call = self.data['calls'][identifier]
        command = call['command']
        require(command['operation'] == operation and command['endpoint'] == self.daemons[daemon]['ready']['endpoint'],
                'fixed-call-denominator', 'original operation/daemon differs: ' + identifier)
        equal(command['scope'], scope, 'original-identity', 'fixed original Scope differs')
        for key, expected in fields.items():
            equal(command[key], expected, 'fixed-workload', 'fixed original input differs: ' + key)
        require(moment(call['start']) > moment(self.daemons[daemon]['ready']),
                'daemon-identity', 'request predates actual formal daemon')
        if ok is not None:
            require(call['finish']['ok'] is ok, 'original-outcome', 'unexpected original result: ' + identifier)
        return call

    @staticmethod
    def value(call):
        return call['finish']['value']

    def seed(self, name, scope, daemon, hot=False):
        base = 'seed/' + name
        create = self.call(base + '/create', 'create', scope, daemon, nonce='1')
        value = self.value(create)
        require(value['max_bytes'] == str(10*spec.GIB) and value['retention']['max_entries'] == 4096
                and value['retention']['max_result_bytes'] == str(256*spec.MIB),
                'fixed-budget', 'original default quota/retention changed')
        active = self.call(base + '/activate', 'activate', scope, daemon,
                          input={'expectedRevision': value['revision'], 'nonce': '2'})
        require(self.value(active)['active'] is True, 'original-outcome', 'seed owner never activated')
        originals = []
        previous = active
        for index in range(2 if hot else spec.SEED_ACKS):
            identifier = base + '/execute-' + str(index+1)
            kind = 'schema' if index == 0 else 'hot' if hot else 'bulk'
            fields = {'request_id': str(index+1), 'kind': kind}
            if index:
                fields['first'] = (index-1)*spec.SEED_BATCH_ROWS
            call = self.call(identifier, 'execute', scope, daemon, **fields)
            require(moment(previous['finish']) < moment(call['start']), 'original-call-denominator', 'seed original serial order')
            ack = only([row for row in self.data['acks'].get(identifier, []) if row['id'] == identifier],
                       'original-result', 'original seed ACK omitted')
            audit_s3.publication(self.directory, self.data['intents'][identifier], ack, call, self.network, self.wire)
            require(ack['receipt']['sequence'] == str(index+1), 'original-result', 'seed original sequence changed')
            originals.append(identifier)
            previous = call
        self.seed_originals[name] = originals
        return originals

    def verify(self, label, name, scope, daemon, *, source=None, hot=False, pending=None):
        source = source or name
        originals = self.seed_originals[source]
        ids = []
        for first in range(0, 1 if hot else spec.SEED_ROWS, 64):
            identifier = f'{label}/rows/{name}/{first}'
            self.call(identifier, 'query', scope, daemon, kind='rows', first=first,
                      last=min(1 if hot else spec.SEED_ROWS, first+64))
            ids.append(identifier)
        self.row_total += check_rows(self.data, ids, originals, pending)
        if name != 's2-target':
            for index, original in enumerate(originals):
                call = self.call(f'{label}/lookup/{name}/{index}', 'lookup', scope, daemon, original=original)
                require(self.value(call)['state'] == 'committed', 'original-result', 'original ACK vanished after cold recovery')

    def finish(self):
        require(self.used == set(self.data['calls']), 'fixed-call-denominator', 'extra original calls or hidden SQL replay')
        require({row['id'] for row in self.data['groups']['rows.jsonl']} == {
            identifier for identifier, value in self.data['calls'].items() if value['command']['operation'] == 'query'
            and value['command'].get('kind') == 'rows'}, 'every-original-blob', 'original query row record omitted')
        return {'original_sdk_calls': len(self.used), 'original_business_executes': len(self.data['intents']),
                'full_recovered_rows': self.row_total,
                'original_http_errors': sum(call['terminal']['event'] == 'http_error' for call in self.data['calls'].values()),
                'outcomes': dict(Counter('success' if call['finish']['ok'] else call['finish']['error']['code']
                                        for call in self.data['calls'].values()))}


def require_no_image(daemon, call):
    require(not any(audit_kernel.within(call, row) for row in daemon['syscalls']['created']),
            'recovery-local-image', 'excess recovery created an actual local image')


def permit_rejection(contract, call, role, source, prepared, daemon):
    require(call['finish']['error']['code'] == spec.PERMIT_REJECTION,
            'recovery-permit', 'excess contender rejected at the wrong admission layer')
    requests = audit_s3.requests_in(call, contract.network)
    payload = [row for row in requests if row['method'] == 'GET' and row['path'].startswith(data_prefix(source))]
    require(not payload, 'recovery-payload-io', 'excess recovery touched source payload objects')
    require(not any(row['method'] == 'PUT' for row in requests),
            'recovery-target-put', 'excess recovery performed an object PUT')
    require_no_image(contract.daemons[daemon], call)
    if role == 's2':
        creation = prepared['reference']['creation']
        prefix = f"/scap-test/scap-object/v1/{creation['scope']['deployment']}/{creation['scope']['tenant']}/catalogue/v1/"
        allowed = {prefix + f"create/{creation['creator']}/{creation['operation']}",
                   prefix + f"abort-proof/{creation['creator']}/{creation['operation']}",
                   prefix + f"restore-completion/{creation['creator']}/{creation['operation']}",
                   prefix + 'name/' + sha(creation['name'].encode()), head_path(creation['scope'])}
        require(all(row['method'] == 'GET' and row['path'] in allowed for row in requests)
                and len(requests) <= spec.S2_PREPERMIT_METADATA['gets'],
                's2-prepermit-metadata', 'excess S2 read unbound or too many metadata objects')
        size = sum(contract.network['response'][row['request_serial']]['response']['bytes'] for row in requests)
        require(size <= spec.S2_PREPERMIT_METADATA['bytes'], 's2-prepermit-metadata', 'prepermit S2 byte budget')
    else:
        require(not requests, 'recovery-payload-io', 'cold/COPY rejection performed unexpected remote work')


def filler_bound(full):
    require(type(full['allocated_bytes']) is int
            and 0 <= full['allocated_bytes'] <= spec.KERNEL['filler_max_bytes'],
            'daemon-enospc-fd', 'successful filler allocation exceeded the fixed bound')
    probe = full['bound_probe']
    require(probe is None or (full['allocated_bytes'] == spec.KERNEL['filler_max_bytes']
            and probe == {'offset': spec.KERNEL['filler_max_bytes'], 'bytes': 4096, 'errno': 28}),
            'daemon-enospc-fd', 'failure-only boundary probe exceeded its fixed shape')


def pressure_identity(proof, ready):
    helper = proof.get('owned_helper')
    require(helper is not None and helper['source'] == 'owned_pre_exec_Popen_child_same_unit'
            and helper['pid'] == ready['pid'] and ready['parent_pid'] == proof['reported_pid']
            and stat_fields(ready['stat'])['pid'] == ready['pid']
            and stat_fields(ready['stat'])['parent'] == proof['reported_pid']
            and stat_fields(helper['stat'])['pid'] == helper['pid']
            and stat_fields(helper['stat'])['parent'] == proof['reported_pid']
            and stat_fields(helper['stat'])['start_ticks'] == stat_fields(ready['stat'])['start_ticks'] == helper['start_ticks'] > 0
            and helper['argv'] == ready['cmdline'] and helper['argv'][3:] == ready['argv'],
            'daemon-kernel-fault', 'helper is not the unique original pre-exec child with matching actual argv')
    require(ready['pid'] != proof['reported_pid'] and ready['cgroup'] == helper['cgroup_membership'] == proof['cgroup_membership']
            and ready['mount_namespace'] == helper['mount_namespace'] == proof['mount_namespace']
            and ready['mount_namespace_inode'] == helper['mount_namespace_inode'] == proof['mount_namespace_inode']
            and ready['cgroup_identity'] == helper['cgroup_identity'] == proof['cgroup_identity']
            and {int(value) for value in ready['cgroup_procs'].split()} == {ready['pid'], proof['reported_pid']}
            and ready['scheduler'] == proof['scheduler'] == 0 and ready['oom_score_adj'] == proof['oom_score_adj'],
            'daemon-kernel-fault', 'helper is not in the original unique owned cgroup and private mount namespace')


def permits(contract):
    require(set(contract.daemons) == {'permits-seed'} | {row[0] for row in spec.PERMIT_CASES},
            'daemon-identity', 'fixed permits daemon denominator changed')
    seed_config = contract.daemons['permits-seed']['config']
    require(seed_config['worker_instance'] == str(spec.WORKER_INSTANCES['permits_seed'])
            and seed_config['cache']['parallel_recoveries'] == 2,
            'fixed-budget', 'seed recovery permit/instance changed')
    for name, scope in spec.SCOPES.items():
        contract.seed(name, scope, 'permits-seed', hot=name == 'hot')
    source = spec.SCOPES['s2']
    status = contract.call('seed/s2/snapshot-status', 'status', source, 'permits-seed')
    prepared_snapshot = contract.call('seed/s2/snapshot-prepare', 'snapshot_prepare', source, 'permits-seed',
        input={'creator': spec.PRINCIPALS[source['tenant']], 'operation': '9001',
               'expected_revision': contract.value(status)['revision'],
               'expected_head_serial': contract.value(status)['head_serial'], 'label': 'R3 original 32 MiB'})
    snapshot = contract.value(prepared_snapshot)
    contract.call('seed/s2/snapshot-capture', 'snapshot_capture', source, 'permits-seed', prepared=snapshot)
    used_gates = set()
    for ordinal, (name, count, roles) in enumerate(spec.PERMIT_CASES):
        daemon = contract.daemons[name]
        require(daemon['config']['cache']['parallel_recoveries'] == count
                and daemon['config']['worker_instance'] == str(spec.WORKER_INSTANCES['permits_cases'][ordinal]),
                'fixed-budget', 'case recovery permit/instance changed')
        hot = contract.call(name + '/hot-open', 'open', spec.SCOPES['hot'], name)
        prepared, plan = None, None
        if 'copy' in roles:
            status = contract.call(name + '/copy-status', 'status', spec.SCOPES['copy'], name)
            begun = contract.call(name + '/copy-begin', 'compact_begin', spec.SCOPES['copy'], name,
                                  input={'expectedHeadSerial': contract.value(status)['head_serial']})
            plan = contract.value(begun)['storage']['plan']['serial']
        if 's2' in roles:
            preparing = contract.call(name + '/s2-prepare', 'prepare_restore', source, name,
                input={'name': 'r3-' + name, 'restore_operation': str(10000+ordinal),
                       'expected_name_revision': None, 'options': {'quota': {'mode': 'default'}},
                       'source_scope': source, 'snapshot': snapshot['reference']})
            prepared = contract.value(preparing)
            for phase in spec.RESTORE_PHASES[:2]:
                resumed = contract.call(name + '/s2-' + phase, 'resume_restore', source, name,
                                        reference=prepared['reference'])
                require(contract.value(resumed)['phase'] == phase, 's2-original-phases', 'fixed S2 preparation phase changed')
        accepted, rejected, gates = [], [], []
        for index, role in enumerate(roles):
            scope = spec.SCOPES[role]
            operation = 'compact_copy' if role == 'copy' else 'resume_restore' if role == 's2' else 'open'
            fields = {'input': {'planSerial': plan}} if role == 'copy' else {'reference': prepared['reference']} if role == 's2' else {}
            call = contract.call(name + '/contender/' + role, operation, scope, name, ok=index < count, **fields)
            if index < count:
                gate_name = name + '/' + role
                used_gates.add(gate_name)
                gate = contract.network['gates'][gate_name]
                request = contract.network['request'][gate['arrived']['request_serial']]
                require(gate['armed']['method'] == 'GET' and gate['armed']['cut'] == 'before_forward'
                        and gate['resolved']['event'] == 'gate_released'
                        and request['path'].startswith(data_prefix(scope))
                        and contract.network['objects'][request['path']]['meta']['payload']['kind'] == 'chunk'
                        and audit_s3.in_call(call, gate['arrived'])
                        and moment(call['finish']) > moment(gate['resolved']),
                        'recovery-permit', 'accepted contender was not held at its real source chunk')
                if gates:
                    require(moment(gates[-1]['arrived']) < moment(call['start']),
                            'recovery-permit', 'next contender preceded actual prior permit hold')
                require(moment(hot['finish']) < moment(gate['armed']), 'recovery-permit', 'hot image was not opened before recovery contention')
                accepted.append(call)
                gates.append(gate)
            else:
                require(all(moment(gate['arrived']) < moment(call['start'])
                            and moment(call['finish']) < moment(gate['resolved']) for gate in gates),
                        'recovery-permit', 'rejected call ran outside original occupied permits')
                permit_rejection(contract, call, role, scope, prepared, name)
                rejected.append((role, operation, fields))
        for group, repetitions, scope, operation in (('hot', 4, spec.SCOPES['hot'], 'query'),
                                                    ('same', 2, spec.SCOPES[roles[0]], 'status'),
                                                    ('cross', 2, spec.SCOPES['hot'], 'status')):
            for index in range(repetitions):
                kwargs = {'kind': 'counts'} if group == 'hot' else {}
                call = contract.call(f'{name}/probe/{group}/{index}', operation, scope, name,
                                     timeout_ms=spec.DEADLINES['probe_ms'], **kwargs)
                require(moment(call['finish']) - moment(call['start']) <= spec.DEADLINES['probe_ms'] * 1_000_000
                        and all(moment(gate['arrived']) < moment(call['start'])
                                and moment(call['finish']) < moment(gate['resolved']) for gate in gates),
                        'control-during-recovery', 'short original probe was late or outside the held interval')
                require(any(row['method'] == 'GET' and row['path'] == head_path(scope)
                            for row in audit_s3.requests_in(call, contract.network)),
                        'fresh-hot-head', 'probe omitted its fresh authority read')
                if group == 'hot':
                    require(not audit_s3.data_gets(call, scope, contract.network),
                            'hot-query-no-restore', 'hot query downloaded data image')
                    equal(contract.value(call)['statements'][0]['rows'],
                          [[{'integer': '1'}, {'integer': '0'}]], 'hot-query-no-restore', 'hot original result changed')
        for role, operation, fields in rejected:
            followup = contract.call(name + '/after-release/' + role, operation, spec.SCOPES[role], name, **fields)
            require(all(moment(call['finish']) < moment(followup['start']) for call in accepted)
                    and all(moment(gate['resolved']) < moment(followup['start']) for gate in gates),
                    'recovery-permit-returned', 'management follow-up preceded actual permit return')
            if role == 's2':
                require(contract.value(followup)['phase'] == 'copied', 's2-original-phases', 'S2 recovery did not reach copied')
        for role, call in zip(roles[:count], accepted):
            if role == 's2':
                require(contract.value(call)['phase'] == 'copied', 's2-original-phases', 'accepted S2 did not copy')
        if plan is not None:
            contract.call(name + '/copy-abort', 'compact_abort', spec.SCOPES['copy'], name, input={'planSerial': plan})
        if prepared:
            for phase in spec.RESTORE_PHASES[3:]:
                resumed = contract.call(name + '/s2-' + phase, 'resume_restore', source, name, reference=prepared['reference'])
                require(contract.value(resumed)['phase'] == phase, 's2-original-phases', 'fixed S2 final phase changed')
            target = prepared['reference']['creation']['scope']
            status = contract.call(name + '/s2-target-status', 'status', target, name)
            value = contract.value(status)
            require(value['sequence'] == '0' and value['active'] is False and target != source,
                    's2-target-authority', 'S2 target reused source identity/authority')
            target_heads = [body for request, response, body in contract.network['heads'] if request['path'] == head_path(target)
                            and audit_s3.in_call(status, response)]
            require(target_heads and all(body['sequence'] == 0 and all(window['count'] == 0
                    and window['result_bytes'] == 0 for window in body['windows']) for body in target_heads),
                    's2-target-authority', 'S2 target retained source request identities')
            contract.verify(name, 's2-target', target, name, source='s2')
        for role in roles:
            contract.verify(name, role, spec.SCOPES[role], name)
    require(used_gates == set(contract.network['gates']), 'original-gate', 'extra or missing fixed recovery gate')
    return contract.finish()


def faults(contract):
    expected_daemons = {case['name'] + '-' + suffix for case in spec.FAULT_CASES for suffix in ('seed', 'victim', 'recovered')}
    require(set(contract.daemons) == expected_daemons, 'daemon-identity', 'formal fault daemon denominator changed')
    require(set(contract.network['gates']) == {case['name'] for case in spec.FAULT_CASES},
            'original-gate', 'original fault cut missing/extra')
    for ordinal, case in enumerate(spec.FAULT_CASES):
        name = case['name']
        scope = dict(spec.SCOPES['cold-a'], database=str(801+ordinal))
        hot = dict(spec.SCOPES['hot'], database=str(901+ordinal))
        seed, victim, recovered = (name + '-' + suffix for suffix in ('seed', 'victim', 'recovered'))
        contract.seed(name, scope, seed)
        contract.seed(name + '-hot', hot, seed, hot=True)
        for suffix, instance in zip((seed, victim, recovered), spec.WORKER_INSTANCES['faults'][ordinal]):
            require(contract.daemons[suffix]['config']['worker_instance'] == str(instance)
                    and contract.daemons[suffix]['config']['cache']['parallel_recoveries'] == 1,
                    'worker-identity', 'fault recovery identity/permit changed')
        if name != 'enospc-cold-image':
            state = contract.call(name + '/victim-status', 'status', scope, victim)
            takeover = contract.call(name + '/victim-takeover', 'takeover', scope, victim,
                                     input={'expectedRevision': contract.value(state)['revision'], 'nonce': '300'})
            contract.call(name + '/victim-activate', 'activate', scope, victim,
                          input={'expectedRevision': contract.value(takeover)['revision'], 'nonce': '301'})
        original = contract.call(name + '/fault-open' if name == 'enospc-cold-image' else name + '/pending',
            'open' if name == 'enospc-cold-image' else 'execute', scope, victim, ok=False,
            **({} if name == 'enospc-cold-image' else {'request_id': str(spec.SEED_ACKS+1), 'kind': 'update', 'first': 0}))
        gate = contract.network['gates'][name]
        require(audit_s3.in_call(original, gate['arrived']), 'original-head-fault-cut', 'fault gate outside original operation')
        selected = contract.network['request'][gate['arrived']['request_serial']]
        if name == 'enospc-cold-image':
            require(selected['method'] == 'GET' and selected['path'].startswith(data_prefix(scope))
                    and contract.network['objects'][selected['path']]['meta']['payload']['kind'] == 'chunk',
                    'original-head-fault-cut', 'cold ENOSPC gate was not actual source chunk')
            require(any(row['wall_ns'] < int(gate['arrived']['wall_ns']) for row in contract.daemons[victim]['syscalls']['created']),
                    'daemon-enospc-fd', 'image was not created before filler pressure')
            require(not any(row['method'] == 'PUT' and row['path'] == head_path(scope)
                            for row in audit_s3.requests_in(original, contract.network)),
                    'original-head-fault-cut', 'failed cold Open published HEAD')
        else:
            require(selected['method'] == 'PUT' and selected['path'] == head_path(scope)
                    and gate['armed']['cut'] == ('before_forward' if name == 'oom-before-head' else 'after_response'),
                    'original-head-fault-cut', 'wrong original HEAD fault cut')
        pressure = lines(contract.directory / (victim + '.pressure.jsonl'))
        ready = only([row for row in pressure if row['event'] == 'pressure_ready'], 'daemon-kernel-fault', 'pressure helper missing')
        triggered = only([row for row in pressure if row['event'] == 'pressure_triggered'], 'daemon-kernel-fault', 'actual pressure not triggered')
        proof = contract.daemons[victim]['proof']
        pressure_identity(proof, ready)
        require(moment(gate['arrived']) < moment(triggered) < moment(gate['resolved']),
                'daemon-kernel-fault', 'pressure occurred outside the original actual cut')
        if name.startswith('oom-'):
            require(original['finish']['error']['outcome'] == 'unknown'
                    and gate['resolved']['event'] == 'gate_discarded'
                    and ready['mode'] == 'memory' and ready['maximum_bytes'] == spec.KERNEL['pressure_max_bytes']
                    and not any(row['event'] == 'pressure_finished_without_oom' for row in pressure),
                    'original-unknown', 'actual group OOM lost original UNKNOWN')
            observed = only([row for row in contract.events if row['event'] == 'daemon_kernel_oom_observed' and row['label'] == victim],
                            'daemon-group-oom', 'formal daemon did not have an actual kernel OOM exit')
            command, raw = audit_kernel.command(contract.directory, observed['command_file'])
            fields = dict(line.split('=', 1) for line in raw.splitlines() if '=' in line)
            require(command['exit_code'] == 0 and fields['Result'] == 'oom-kill'
                    and fields['ExecMainStatus'] == '9' and int(fields['ExecMainPID']) == proof['reported_pid']
                    and moment(triggered) < moment(observed) < moment(gate['resolved']),
                    'daemon-group-oom', 'helper/controller exit substituted for original kernel-killed daemon')
            post = read(contract.directory / (victim + '.postexec.json'))
            before = seconds_fields(proof['controls']['memory.events']['text'])
            after = seconds_fields(post['controls']['memory.events']['text'])
            require(int(after['oom_kill']) > int(before['oom_kill'])
                    and int(after['oom_group_kill']) > int(before['oom_group_kill']),
                    'daemon-group-oom', 'actual original kernel group-OOM counters did not advance')
        else:
            full = only([row for row in pressure if row['event'] == 'private_mount_full'],
                        'daemon-enospc-fd', 'private mount never actually filled')
            filler_bound(full)
            require(full['errno'] == 28 and full['after']['available_blocks'] == 0
                    and full['before']['device'] == full['after']['device'] == proof['mounts'][contract.daemons[victim]['config']['cache_directory']]['device']
                    and ready['mode'] == 'disk' and ready['maximum_bytes'] == spec.KERNEL['filler_max_bytes']
                    and moment(triggered) < moment(full) < moment(gate['resolved']),
                    'daemon-enospc-fd', 'filler did not observe actual same private mount ENOSPC')
            cache = contract.daemons[victim]['config']['cache_directory']
            affected = [row for row in contract.daemons[victim]['syscalls']['records']
                        if row['errno'] == 'ENOSPC' and audit_kernel.within(original, row)]
            require(affected and any(row['path'] and row['path'].startswith(cache + '/')
                    and (row['path'].endswith('database.sqlite') or row['path'].endswith('database.sqlite-wal'))
                    and row['name'] in ('write', 'writev', 'pwrite64', 'ftruncate', 'fallocate') for row in affected),
                    'daemon-enospc-fd', 'only filler/unrelated fd failed; no actual daemon database/image ENOSPC')
            removed = only([row for row in pressure if row['event'] == 'private_filler_removed'],
                           'recovery-permit-returned', 'private filler survived')
            require(removed['space']['available_blocks'] > 0, 'recovery-permit-returned', 'private mount space not returned')
            if name == 'enospc-cold-image':
                probe = contract.call(name + '/permit-reused', 'open', hot, victim)
                require(moment(original['finish']) < moment(removed) < moment(probe['start']),
                        'recovery-permit-returned', 'cold failed Open did not release permit before distinct recovery')
            else:
                require(original['finish']['error']['outcome'] in ('unknown', 'committed'),
                        'original-unknown', 'post-HEAD native failure changed durable outcome')
        contract.call(name + '/cold-open', 'open', scope, recovered)
        pending = None
        if name != 'enospc-cold-image':
            lookup = contract.call(name + '/pending-lookup', 'lookup', scope, recovered, original=name + '/pending')
            if name == 'oom-before-head':
                require(contract.value(lookup)['state'] == 'unknown', 'original-unknown', 'unforwarded HEAD acquired a commit')
                cancel = contract.call(name + '/pending-cancel', 'cancel', scope, recovered, original=name + '/pending')
                require(contract.value(cancel)['state'] == 'cancelled', 'original-unknown', 'same original identity did not get cancellation barrier')
            else:
                require(contract.value(lookup)['state'] == 'committed', 'original-result', 'actual accepted HEAD lost original result')
                pending = name + '/pending'
                ack = only(contract.data['acks'].get(pending, []), 'original-result', 'original fault result was not recovered once')
                audit_s3.publication(contract.directory, contract.data['intents'][pending], ack, original,
                                     contract.network, contract.wire)
        contract.verify(name, name, scope, recovered, pending=pending)
        contract.verify(name, name + '-hot', hot, recovered, hot=True)
    return contract.finish()
