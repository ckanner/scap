"""Independent capacity pipe, original ACK, all-BLOB and closed-image audit.

Only independent readers are reused. The original capacity runner, Worker,
database implementation and new tee/runner are never imported here.
"""
from __future__ import annotations

from collections import Counter, defaultdict
import math
from pathlib import Path
import re
import sqlite3

import spec
from audit_common import (descriptor, digest, equal, imported, inventory, lines,
                          moment, only, parse, read, require, sha)


def independent():
    directory = Path(__file__).resolve().parents[1]
    old = imported('recovery_independent_capacity_gib1',
                   directory / 'object-capacity-audit/audit_capacity_gib1_v2.py')
    # lifecycle_oracle uses this ordinary sibling import. Load the exact frozen
    # reader explicitly: neither the caller's cwd/PYTHONPATH nor a previously
    # imported module may select its implementation.
    head = imported('head5_audit', directory / 'object-network/head5_audit.py')
    lifecycle = imported('recovery_independent_capacity_results',
                         directory / 'object-network/lifecycle_oracle.py')
    require(lifecycle.head5_audit is head, 'frozen-source', 'capacity HEAD reader binding changed')
    return old, lifecycle


def pipes(directory, history, old):
    rows = lines(directory / 'capacity-pipes.jsonl')
    require(0 < len(rows) <= spec.BOUNDS['capacity_pipe_rows']
            and [row['serial'] for row in rows] == list(range(1, len(rows) + 1)),
            'capacity-original-pipes', 'pipe sequence/denominator missing')
    started = {row['worker']: row for row in history if row['event'] == 'worker_started'}
    initial, pending, complete = {}, {}, []
    total = 0
    for row in rows:
        worker = row['worker']
        require(worker in started and row['pid'] == started[worker]['pid'],
                'capacity-original-pipes', 'pipe bound to wrong owned worker')
        raw = descriptor(directory, row['raw'], maximum=spec.BOUNDS['capacity_pipe_line_bytes'])
        total += len(raw)
        require(raw.endswith(b'\n') and raw.count(b'\n') == 1, 'capacity-original-pipes', 'not one actual original line')
        value = parse(raw)
        if row['direction'] == 'request':
            require(worker in initial and worker not in pending, 'capacity-original-pipes', 'overlapping/orphan original pipe request')
            pending[worker] = (row, value)
        elif row['direction'] == 'response':
            if worker not in initial:
                require(value['ready'] is True and moment(row) <= started[worker]['monotonic_ns'],
                        'capacity-original-pipes', 'original ready response missing')
                equal(value['resources'], started[worker]['resources'], 'capacity-original-pipes', 'ready process resources changed')
                initial[worker] = row
            else:
                require(worker in pending, 'capacity-original-pipes', 'unsolicited original pipe response')
                request, body = pending.pop(worker)
                require(moment(request) < moment(row), 'capacity-original-pipes', 'pipe response predates original input')
                complete.append({'request_event': request, 'response_event': row, 'request': body, 'response': value})
        else:
            require(False, 'capacity-original-pipes', 'unplanned pipe direction')
    require(not pending and total <= spec.BOUNDS['capacity_pipe_total_bytes'],
            'capacity-original-pipes', 'missing original slow response or byte bound exceeded')
    pairs = old.pairs(history)
    by_worker = defaultdict(list)
    for call in complete:
        by_worker[call['request_event']['worker']].append(call)
    bound = []
    for first, last in pairs:
        require(by_worker[first['worker']], 'capacity-original-pipes', 'history has no original pipe call')
        call = by_worker[first['worker']].pop(0)
        request, response = call['request'], call['response']
        require(request['op'] == first['operation'] and response['ok'] is last['ok']
                and response.get('error') == last['error']
                and first['monotonic_ns'] <= moment(call['request_event']) < moment(call['response_event']) <= last['monotonic_ns'],
                'capacity-original-pipes', 'original raw pipe differs from observed lifecycle')
        require(request.get('budget_ms', 8000) == first['budget_ms'], 'fixed-budget', 'original capacity deadline changed')
        equal(request.get('id', request.get('identity', {}).get('id')), first['request_id'],
              'capacity-original-pipes', 'pipe original request identity changed')
        call['begin'], call['end'] = first, last
        bound.append(call)
    require(not any(by_worker.values()) and len(bound) == len(complete),
            'capacity-original-pipes', 'extra original capacity call')
    return bound


def processes(history, binary, profile, build_audit):
    starts = [row for row in history if row['event'] == 'worker_started']
    stops = [row for row in history if row['event'] == 'worker_stopped']
    count = 3 if profile == 'gib1' else 2
    require(len(starts) == len(stops) == count and {row['worker'] for row in starts} == set(range(1, count + 1)),
            'owned-process-exit', 'capacity worker denominator changed')
    children = build_audit.OwnedChildren()
    for start in starts:
        stop = only([row for row in stops if row['worker'] == start['worker']],
                    'owned-process-exit', 'capacity child exit missing')
        equal(start['binary'], binary, 'binary-provenance', 'capacity worker not frozen release binary')
        finish_child(children, start, stop, stop['monotonic_ns'])
    lost = only([row for row in history if row['event'] == 'all_compute_and_local_cache_lost'],
                'cold-cache-empty', 'all-compute loss missing')
    require(lost['local_cache_deleted'] is True and lost['process_signal'] == 'SIGKILL'
            and {row['worker'] for row in lost['processes']} == set(range(1, count)),
            'cold-cache-empty', 'old capacity cache/process survived')
    for value in lost['processes']:
        stop = only([row for row in stops if row['worker'] == value['worker']], 'owned-process-exit', 'warm child missing')
        equal(value, {key: stop[key] for key in value}, 'owned-process-exit', 'warm original exit replaced')
        require(stop['fault'] is True and stop['monotonic_ns'] < lost['monotonic_ns'],
                'owned-process-exit', 'cache deletion precedes real owned exit')
    first = only([row for row in history if row['event'] == 'backend_started'], 'owned-process-exit', 'backend start missing')
    killed = only([row for row in history if row['event'] == 'backend_processes_killed'], 'owned-process-exit', 'backend fault missing')
    second = only([row for row in history if row['event'] == 'backend_restarted'], 'owned-process-exit', 'backend restart missing')
    ended = only([row for row in history if row['event'] == 'backend_stopped'], 'owned-process-exit', 'backend survived')
    require(first['directory_identity'] == killed['directory_identity'] == second['directory_identity']
            and killed['signal'] == 'SIGKILL'
            and lost['monotonic_ns'] < killed['monotonic_ns'] < second['monotonic_ns'],
            'cold-cache-empty', 'backend state or complete loss boundary changed')
    cold = only([row for row in starts if row['worker'] == count], 'owned-process-exit', 'new cold worker missing')
    require(cold['spawn_monotonic_ns'] > second['monotonic_ns'], 'worker-identity', 'reused warm process for cold recovery')
    for start_group, end_group in ((first, killed), (second, ended)):
        require(len(start_group['processes']) == len(end_group['processes']) == 4,
                'owned-process-exit', 'all four actual backend exits required')
        for start in start_group['processes']:
            stop = only([row for row in end_group['processes'] if row['role'] == start['role']],
                        'owned-process-exit', 'backend role exit missing')
            finish_child(children, start, stop, end_group['monotonic_ns'])
    return {'compute_incarnations': count, 'backend_incarnations': 8,
            'last_exit_monotonic_ns': max([row['monotonic_ns'] for row in stops] + [ended['monotonic_ns']])}


def finish_child(children, start, stop, end):
    require(start['pid_source'] == stop['pid_source'] == 'owned_Popen_child'
            and start['pid'] == stop['pid'] and start['spawn_monotonic_ns'] == stop['spawn_monotonic_ns']
            and stop['wait_status'] == -9 and stop['kernel_usage']['available'] is True
            and stop['kernel_usage']['source'] == 'kernel_wait4_owned_child',
            'owned-process-exit', 'original child lacks actual SIGKILL/wait4 exit')
    children.register(start, end)


def default_data(data, calls, old, lifecycle):
    history, entries, acks = data['history'], data['inputs'], data['acks']
    creation = only([call for call in calls if call['request']['op'] == 'create'],
                    'fixed-budget', 'one original default creation required')
    head = creation['response']['value']
    require(creation['response']['ok'] and head['quota']['max_bytes'] == 10*spec.GIB
            and head['retention']['max_entries'] == 4096 and head['retention']['max_result_bytes'] == 256*spec.MIB,
            'fixed-budget', 'actual original default quota/retention differs')
    inputs = [row for row in entries if row['event'] == 'input_prepared']
    prepared = [row['invocation'] for row in entries if row['event'] == 'invocation_prepared']
    require(len(inputs) == len(prepared) and len(acks) + 1 == len(inputs)
            and [row['event'] for row in entries] == ['input_prepared', 'invocation_prepared'] * len(inputs)
            and [row['id'] for row in inputs] == [row['id'] for row in prepared] == list(range(1, len(inputs) + 1)),
            'capacity-all-original-acks', 'default quota original Execute denominator')
    require([row['ordinal'] for row in acks] == list(range(1, len(acks) + 1)),
            'capacity-all-original-acks', 'original ACK omitted')
    mutations = {call['request']['id']: call for call in calls if call['request']['op'] == 'session_execute'}
    preparations = {call['request']['id']: call for call in calls if call['request']['op'] == 'prepare_request'}
    require(len(mutations) == len(preparations) == len(inputs)
            and set(mutations) == set(preparations) == set(range(1, len(inputs) + 1)),
            'capacity-all-original-acks', 'original business SQL replayed/omitted')
    expected, tables, seen_hashes = {}, [], set()
    for entry, intent in zip(inputs, prepared):
        rid, kind = entry['id'], entry['operation']
        call, preparation = mutations[rid], preparations[rid]
        require(call['begin']['worker'] == preparation['begin']['worker'] == 1
                and call['request']['epoch'] == preparation['request']['epoch'] == 1,
                'original-identity', 'original capacity business identity changed')
        equal(preparation['response']['value'], intent['request'], 'original-identity', 'raw prepared Request differs')
        equal(call['request']['statements'], preparation['request']['statements'],
              'original-identity', 'prepared statement differs from original Execute')
        equal(intent['scope'], old.SCOPE, 'original-identity', 'complete capacity Scope differs')
        require(intent['principal'] == intent['request']['principal'] == 17
                and intent['epoch'] == intent['request']['epoch'] == 1 and intent['request']['id'] == rid,
                'original-identity', 'complete original capacity identity changed')
        require([statement['sql'] for statement in call['request']['statements']] == entry['sql']
                and entry['sql'][-1] == 'SELECT random() AS original_nonce',
                'original-random-result', 'original capacity SQL/random witness changed')
        changes = entry['changes']
        if kind == 'create_payloads':
            require(rid == 1 and not changes and entry['sql'][0] ==
                    'CREATE TABLE payloads(id INTEGER PRIMARY KEY, payload BLOB NOT NULL)',
                    'fixed-workload', 'capacity schema changed')
        elif kind == 'insert':
            require(0 < len(changes) <= 512 and [row['id'] for row in changes] == list(range(len(expected)+1, len(expected)+1+len(changes)))
                    and entry['sql'][0] == 'INSERT INTO payloads(id,payload) VALUES ' + ','.join(['(?,?)'] * len(changes)),
                    'capacity-independent-payload', 'bulk original row/SQL shape changed')
        elif kind == 'update':
            require(len(changes) == 1 and changes[0]['id'] == len(expected) // 2
                    and entry['sql'][0] == 'UPDATE payloads SET payload=? WHERE id=?',
                    'fixed-workload', 'at-quota same-size UPDATE changed')
        elif kind.startswith('create_padding_'):
            table = kind.removeprefix('create_')
            require(table == f'padding_{len(tables)+1:03}' and not changes
                    and entry['sql'][0] == f'CREATE TABLE {table}(value INTEGER)',
                    'capacity-quota-tail', 'missing/reordered real metadata tail')
            tables.append(table)
        else:
            require(kind == 'beyond_default_quota' and rid == len(inputs) and not changes
                    and entry['sql'][0] == 'CREATE TABLE beyond_default_quota(value INTEGER)',
                    'capacity-over-quota-attempt', 'one original extra-page attempt required')
        require(entry['input_file_bytes'] == len(changes) * spec.BLOB_BYTES,
                'capacity-independent-payload', 'input byte denominator changed')
        parameters = call['request']['statements'][0].get('parameters', [])
        for index, change in enumerate(changes):
            require(change['bytes'] == spec.BLOB_BYTES and re.fullmatch('[0-9a-f]{64}', change['sha256']) is not None
                    and change['sha256'] not in seen_hashes and change['sha256'] != sha(bytes(spec.BLOB_BYTES)),
                    'capacity-independent-payload', 'sparse/repeated/missing independent input')
            seen_hashes.add(change['sha256'])
            integer, blob = (parameters[1], parameters[0]) if kind == 'update' else parameters[index*2:index*2+2]
            require(integer == {'type': 'integer', 'value': change['id']} and blob['type'] == 'blob_file'
                    and blob['length'] == change['bytes'] and blob['sha256'] == change['sha256'],
                    'capacity-independent-payload', 'actual original worker parameters differ from pre-input manifest')
            expected[change['id']] = {'blob_bytes': spec.BLOB_BYTES, 'sha256': change['sha256']}
        if kind == 'beyond_default_quota':
            require(call['response']['ok'] is False and 'code: DiskFull, extended_code: 13' in call['response']['error'],
                    'capacity-over-quota-attempt', 'original full-quota failure missing')
        else:
            ack = acks[rid - 1]
            require(call['response']['ok'] is True and ack['first_observed_via'] == 'execute',
                    'capacity-all-original-acks', 'original ACK disappeared/rewritten')
            equal(ack['invocation'], intent, 'original-identity', 'original ACK identity differs')
            equal(call['response']['value']['receipt'], ack['receipt'], 'original-result', 'actual original receipt differs')
            equal(call['response']['value']['result']['encoded'], ack['encoded_result'],
                  'original-random-result', 'actual original random result differs')
            decoded = lifecycle.decoded_result(ack['encoded_result'])
            require(lifecycle.result_hash(ack['receipt'], ack['encoded_result']) == ack['receipt']['result_hash']
                    and decoded[1]['columns'] == ['original_nonce'] and len(decoded[1]['rows']) == 1,
                    'original-random-result', 'complete original non-deterministic result missing')
            equal(decoded, ack['observed_statements'], 'original-random-result', 'typed original result differs')
    require(len(expected) * spec.BLOB_BYTES > 9 * spec.GIB and 0 < len(tables) <= 64,
            'capacity-default-quota', 'default 10 GiB contract was shrunk')
    progression(calls, inputs, expected, tables)
    cold_worker = 2
    lookups = [call for call in calls if call['begin']['worker'] == cold_worker and call['request']['op'] == 'lookup_identity']
    require(len(lookups) == len(acks) + 1, 'capacity-all-original-acks', 'missing original cold ACK or rejected Request lookup')
    for ack, call in zip(acks, lookups[:-1]):
        equal(call['request']['identity'], ack['invocation']['request'], 'original-identity', 'cold lookup changed original identity')
        equal(call['response']['value'], {'state': 'committed', 'receipt': ack['receipt'], 'encoded': ack['encoded_result']},
              'original-random-result', 'cold recovery changed the complete original result')
    require(lookups[-1]['request']['identity'] == prepared[-1]['request']
            and lookups[-1]['response']['value'] == {'state': 'unknown'},
            'capacity-over-quota-attempt', 'rejected original identity acquired an effect')
    queries = [call for call in calls if call['begin']['worker'] == cold_worker and call['request']['op'] == 'session_query']
    batch_count = math.ceil(len(expected) / 64)
    require(len(queries) == batch_count + 4, 'every-original-blob', 'full original cold query denominator')
    found = 0
    for query in queries[:batch_count]:
        request, response = query['request'], query['response']
        require(request['hash_blobs'] is True and request['sql'] ==
                f'SELECT id,payload FROM payloads WHERE id > {found} ORDER BY id LIMIT 64',
                'every-original-blob', 'full original cold query changed')
        require(response['ok'] is True, 'every-original-blob', 'original full query failed')
        rows = response['value']['statements'][0]['rows']
        require(len(rows) == min(64, len(expected) - found), 'every-original-blob', 'cold row batch omitted')
        for rid, payload in rows:
            require(rid == found + 1, 'every-original-blob', 'missing/duplicate original cold row')
            equal(payload, expected[rid], 'every-original-blob', 'recovered full BLOB hash differs from original input')
            found += 1
    require(queries[batch_count]['response']['value']['statements'][0]['rows'] == [],
            'every-original-blob', 'complete cold scan has no observed empty terminal')
    require(queries[batch_count+1]['response']['value']['statements'][0]['rows'] == [[name] for name in tables],
            'capacity-quota-tail', 'cold image lost a real metadata tail table')
    require(queries[batch_count+2]['request']['sql'] == "SELECT name FROM sqlite_schema WHERE name='beyond_default_quota'"
            and queries[batch_count+2]['response']['value']['statements'][0]['rows'] == [],
            'capacity-over-quota-attempt', 'extra-page rejected table exists after recovery')
    require(queries[-1]['request']['budget_ms'] == 200 and not queries[-1]['response']['ok']
            and queries[-1]['response']['error'] == 'Store(Unknown)', 'capacity-fresh-head', 'hot cache bypassed blackholed HEAD')
    require(sum(call['request']['op'] == 'session_execute' for call in calls) == len(inputs),
            'original-identity', 'original SQL replayed during recovery')
    allowed = Counter(create=1, activate_session=2, prepare_request=len(inputs), session_execute=len(inputs),
                      session_info=sum(call['request']['op'] == 'session_info' for call in calls),
                      authority_info=4, status=1, takeover=1, lookup_identity=len(acks)+1,
                      session_query=batch_count+4)
    require(Counter(call['request']['op'] for call in calls) == allowed,
            'fixed-workload', 'unplanned extra or missing default-quota operation')
    return {'original_inputs': len(inputs), 'execute_acks': len(acks), 'original_unknowns': 0,
            'over_quota_attempts': 1, 'blob_rows': len(expected), 'blob_bytes': len(expected)*spec.BLOB_BYTES,
            'metadata_tail_tables': len(tables), 'expected_blobs': expected, 'tables': tables,
            'client_calls': len(calls)}


def progression(calls, inputs, expected, tables):
    """Use actual original page_count responses, not controller summary/counts."""
    writer = [call for call in calls if call['begin']['worker'] == 1]
    maximum = 10 * spec.GIB // spec.PAGE_BYTES
    information = [call for call in writer if call['request']['op'] == 'session_info']
    require(information and all(call['response']['ok'] is True for call in information),
            'capacity-page-progression', 'actual page_count response missing')
    inserts = [entry for entry in inputs if entry['operation'] == 'insert']
    tail = [entry for entry in inputs if entry['operation'].startswith('create_padding_')]
    require(len(information) == len(inserts) + len(tail) + 4,
            'capacity-page-progression', 'original page-count call denominator changed')
    for index, entry in enumerate(inserts):
        count = information[index]['response']['value']['page_count']
        target = min(512, max(0, (maximum - count - 32) // 18))
        require(type(count) is int and 0 < count < maximum and len(entry['changes']) == target > 0,
                'capacity-page-progression', 'bulk size was not derived from original physical page count')
        execution = only([call for call in writer if call['request']['op'] == 'session_execute' and call['request']['id'] == entry['id']],
                         'capacity-page-progression', 'bulk original attempt missing')
        require(information[index]['end']['monotonic_ns'] < execution['begin']['monotonic_ns']
                < information[index+1]['begin']['monotonic_ns'], 'capacity-page-progression', 'bulk/page boundary chronology changed')
    boundary = information[len(inserts)]['response']['value']['page_count']
    require(max(0, (maximum - boundary - 32)//18) == 0, 'capacity-page-progression', 'bulk filling stopped before fixed boundary')
    tail_info = information[len(inserts)+1:]
    require(len(tail_info) == len(tail)+3, 'capacity-quota-tail', 'metadata tail page observations missing')
    for index, entry in enumerate(tail):
        before, after = (tail_info[index]['response']['value']['page_count'],
                         tail_info[index+1]['response']['value']['page_count'])
        require(before < maximum and after == before + 1, 'capacity-quota-tail', 'tail is not actual single-page schema growth')
    require(all(call['response']['value']['page_count'] == maximum for call in tail_info[-3:]),
            'capacity-default-quota', 'physical database never reached unchanged default 10 GiB')
    authorities = [call for call in writer if call['request']['op'] == 'authority_info']
    require(len(authorities) == 4, 'capacity-quota-authority', 'original authority response denominator changed')
    for call in authorities:
        value = call['response']['value']
        require(call['response']['ok'] and value['database_bytes'] == 10*spec.GIB
                and value['head']['quota']['max_bytes'] == 10*spec.GIB,
                'capacity-default-quota', 'quota or physical image bytes changed')
    equal(authorities[1]['response']['value'], authorities[2]['response']['value'],
          'capacity-quota-authority', 'rejected extra page changed the complete original HEAD/Manifest')
    rejected = only([call for call in writer if call['request']['op'] == 'session_execute'
                     and not call['response']['ok']], 'capacity-over-quota-attempt', 'quota rejection disappeared')
    require(authorities[1]['end']['monotonic_ns'] < rejected['begin']['monotonic_ns']
            < rejected['end']['monotonic_ns'] < authorities[2]['begin']['monotonic_ns'],
            'capacity-quota-authority', 'before/after authority not bound to original rejected attempt')


def check_image(path, expected, tables, profile, old):
    before = old.image_inventory(path)
    connection = sqlite3.connect(path.resolve().as_uri() + '?mode=ro&immutable=1', uri=True)
    try:
        connection.execute('PRAGMA query_only=ON')
        require(list(connection.execute('PRAGMA integrity_check')) == [('ok',)],
                'native-integrity', 'actual complete closed image is corrupt')
        require([row[0] for row in connection.execute("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")] == sorted(['payloads'] + tables),
                'capacity-quota-tail', 'closed image has unexpected/missing real table')
        require(connection.execute('PRAGMA page_size').fetchone()[0] == spec.PAGE_BYTES,
                'capacity-default-quota', 'SQLite physical page size changed')
        if profile == 'default-quota':
            require(connection.execute('PRAGMA page_count').fetchone()[0] == spec.CACHE_PAGES
                    and before['']['bytes'] == 10*spec.GIB, 'capacity-default-quota', 'closed default quota image shrunk')
        count = total = 0
        for rid, payload in connection.execute('SELECT id,payload FROM payloads ORDER BY id'):
            require(type(rid) is int and rid == count+1 and isinstance(payload, bytes),
                    'every-native-blob', 'actual closed image row identity changed')
            equal({'blob_bytes': len(payload), 'sha256': sha(payload)}, expected.get(rid),
                  'every-native-blob', 'closed image full bytes differ from original pre-input witness')
            count += 1
            total += len(payload)
        require(count == len(expected) and total == count*spec.BLOB_BYTES,
                'every-native-blob', 'closed full-image denominator missing')
    finally:
        connection.close()
        equal(old.image_inventory(path), before, 'original-unchanged', 'read-only audit changed closed image/sidecar')
    return {'integrity_check': 'ok', 'mode': 'ro&immutable=1', 'rows_rehashed': count,
            'blob_bytes_rehashed': total, 'image_bytes': before['']['bytes'], 'image_sha256': before['']['sha256']}


def audit(directory, run, build_audit, context=None):
    capacity = run['capacity']
    profile = 'gib1' if run['profile'] == 'capacity-gib1-v1' else 'default-quota'
    require(capacity['profile'] == profile, 'fixed-workload', 'original capacity profile changed')
    actual = directory / capacity['original']
    old, lifecycle = independent()
    build = build_audit.receipt(actual, profile='network', require_artifacts=True,
                                source_root=Path(__file__).resolve().parents[2])
    receipt = read(actual / 'build-receipt.json')
    require(receipt['source_commit'] == run['commit'], 'binary-provenance', 'capacity source commit differs')
    equal(run['tools']['worker'], build['binary'], 'binary-provenance', 'capacity original tool identity differs from build')
    data = {'inputs': lines(actual / 'input-ledger.jsonl'), 'acks': lines(actual / 'ack-ledger.jsonl')}
    from capacity_history import scan, PREFIX
    selected_keys = {PREFIX + ack['receipt']['result_hash'] for ack in data['acks']}
    data['history'], streamed = scan(actual / 'history.jsonl', selected_keys)
    if profile == 'gib1':
        # The established independent gib1 auditor expects its complete original
        # history. This small profile has an explicit separate finite ceiling.
        require((actual / 'history.jsonl').stat().st_size <= spec.GIB,
                'capacity-original-network', 'gib1 historical-reader memory bound')
        with (actual / 'history.jsonl').open('rb') as stream:
            data['history'] = [parse(line) for line in stream]
    history = data['history']
    require(sum(row['event'] == 'capacity_verification_passed' for row in history) == 1
            and not any(row['event'] in ('capacity_verification_failed', 'transport_fixture_failed',
                                        'resource_sampler_failed', 'client_transport_failed',
                                        'client_invocation_lost_with_process') for row in history),
            'capacity-actual-complete', 'original actual incomplete or failed')
    calls = pipes(actual, history, old)
    process = processes(history, build['binary'], profile, build_audit)
    network = streamed['selected']
    if profile == 'gib1':
        baseline = old.audit_data(data, lifecycle, build['binary'])
        baseline['tables'] = []
        for ack in data['acks']:
            rid = ack['invocation']['id']
            original = only([call for call in calls if call['request']['op'] == 'session_execute'
                             and call['request']['id'] == rid], 'capacity-all-original-acks', 'original pipe Execute omitted')
            if rid != 39:
                equal(original['response']['value']['result']['encoded'], ack['encoded_result'],
                      'original-random-result', 'raw pipe original result differs')
        batches = [row for row in history if row['event'] == 'blob_batch_audited']
        queries = [call for call in calls if call['begin']['worker'] == 3 and call['request']['op'] == 'session_query']
        for batch, call in zip(batches, queries):
            equal(call['response']['value']['statements'][0]['rows'], batch['rows'],
                  'every-original-blob', 'actual original capacity query bytes differ from the independently audited row witnesses')
    else:
        baseline = default_data(data, calls, old, lifecycle)
        for ack in data['acks']:
            call = only([call for call in calls if call['request']['op'] == 'session_execute'
                         and call['request']['id'] == ack['invocation']['id']],
                        'capacity-all-original-acks', 'original Execute missing')
            publication = only([row for row in network['object_response'].values() if row['method'] == 'PUT'
                and row['path'] == old.HEAD and row['status'] == 200
                and call['begin']['monotonic_ns'] < row['monotonic_ns'] < call['end']['monotonic_ns']],
                'original-publication', 'original ACK lacks one accepted HEAD')
            reads = [row for row in network['object_response'].values() if row['method'] == 'GET'
                and row['path'] == PREFIX + ack['receipt']['result_hash'] and row['status'] == 200
                and call['begin']['monotonic_ns'] < row['monotonic_ns'] <
                    network['object_request'][publication['request_serial']]['monotonic_ns']]
            require(reads and not publication['suppressed'], 'original-publication', 'original full Result not read back before HEAD')
        require(selected_keys <= streamed['cold_keys'] and
                streamed['phases']['cold_recovery']['get_bytes'] >= baseline['blob_bytes'],
                'cold-cache-empty', 'complete cold dependency fetch is missing')
        point = streamed['phases']['point_at_default_quota']
        require(point['get_bytes'] < 8*spec.MIB and point['put_bytes'] < 8*spec.MIB
                and point['get_requests'] < 512 and point['put_requests'] < 64,
                'capacity-incremental-update', 'point update transferred too much of full database')
    capture = read(directory / capacity['capture'])
    image = directory / capacity['image']
    require(capture['status'] == 'CAPTURED_CLOSED_IMAGE' and capture['source_commit'] == run['commit']
            and capture['source_unchanged'] is True
            and int(capture['started_monotonic_ns']) > process['last_exit_monotonic_ns'],
            'closed-image', 'image copied before all original owned exits')
    equal(capture['source_before'], capture['source_after'], 'closed-image', 'source changed during capture')
    equal(capture['source_before'], capture['copied'], 'closed-image', 'image copy differs')
    if context is None:
        actual_image = old.image_inventory(image)
    else:
        context.native_result(image, profile)
        actual_image = {suffix: context.original.get(capacity['image'] + suffix)
                        for suffix in ('', '-wal', '-shm', '-journal')}
    equal(capture['copied'], actual_image, 'closed-image', 'retained closed image/sidecars changed')
    equal(capture['original_public_files'], inventory(actual), 'original-unchanged', 'original capacity files changed after capture')
    native = (check_image(image, baseline['expected_blobs'], baseline['tables'], profile, old)
              if context is None else context.native_result(image, profile))
    samples = lines(actual / 'resource-samples.jsonl')
    require(samples, 'daemon-resources', 'capacity resource samples missing')
    for started in [row for row in history if row['event'] == 'worker_started']:
        worker_samples = lines(actual / f"worker-resources-{started['worker']}.jsonl")
        require(worker_samples, 'daemon-resources', 'original worker self resource samples missing')
        for sample in worker_samples:
            resource = sample['resources']
            require(sample['worker'] == started['worker'] and resource['namespace_pid'] == started['pid']
                    and resource['proc_pid'] == started['self_proc_pid'] and resource['start_ticks'] == started['self_start_ticks']
                    and resource['hwm_kib'] >= resource['rss_kib'] > 0,
                    'daemon-resources', 'capacity original sample belongs to another process or lost RSS')
    for name in ('expected_blobs', 'blob_origin_requests', 'tables', 'processes'):
        baseline.pop(name, None)
    return {'profile': profile, 'original': baseline, 'native': native, 'processes': process,
            's3_requests': streamed['requests'], 'original_pipe_calls': len(calls),
            'limitations': {'full_independent_s3_graph': 'NOT_CLAIMED_original_proxy_has_hashes_not_all_bodies',
                            'deleted_historical_blob_versions': 'NOT_REHASHABLE_FROM_FINAL_IMAGE',
                            'production_slo': 'NOT_RUN', 'aws_standard': 'NOT_RUN'}}
