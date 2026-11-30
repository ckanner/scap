"""Independent original public HTTP/SQL identity and full-result audit."""
from __future__ import annotations

from collections import defaultdict
import re

import spec
from audit_common import (descriptor, equal, lines, moment, only, parse, require,
                          sha, typed_result)


FILES = ('sdk.jsonl', 'intents.jsonl', 'inputs.jsonl', 'management-intents.jsonl',
         'acks.jsonl', 'rows.jsonl')


def command_body(command, body):
    """Bind immutable management/query inputs to their actual original HTTP body."""
    operation = command['operation']
    expected = {'version': 1, 'operation': operation}
    if operation not in ('prepare_restore', 'resume_restore'):
        expected['scope'] = command['scope']
    if operation == 'create':
        expected['nonce'] = command['nonce']
    elif operation in ('activate', 'takeover'):
        expected.update(expected_revision=command['input']['expectedRevision'], nonce=command['input']['nonce'])
        if 'expectedWorkerInstance' in command['input']:
            expected['expected_worker_instance'] = command['input']['expectedWorkerInstance']
    elif operation == 'compact_begin':
        expected['expected_head_serial'] = command['input']['expectedHeadSerial']
    elif operation in ('compact_copy', 'compact_abort'):
        expected['plan_serial'] = command['input']['planSerial']
    elif operation == 'snapshot_prepare':
        expected['input'] = command['input']
    elif operation == 'snapshot_capture':
        expected['reference'] = command['prepared']['reference']
    elif operation == 'prepare_restore':
        expected.update(command['input'])
    elif operation == 'resume_restore':
        expected['reference'] = command['reference']
    elif operation == 'query':
        if command['kind'] == 'counts':
            sql, parameters = 'SELECT count(*) AS n,coalesce(sum(id),0) AS total FROM recovery_rows', []
        else:
            require(command['kind'] == 'rows', 'fixed-workload', 'unknown original query')
            sql = 'SELECT id,payload FROM recovery_rows WHERE id>=? AND id<? ORDER BY id'
            parameters = [{'type': 'integer', 'value': str(command[key])} for key in ('first', 'last')]
        expected['statements'] = [{'sql': sql, 'params': parameters}]
    elif operation in ('execute', 'lookup', 'cancel'):
        # Complete business identity/statements bind to the pre-execute saved
        # original later, after all invocation records have been loaded.
        expected['request'] = body['request']
        if operation == 'execute':
            expected['statements'] = body['statements']
    else:
        require(operation in ('open', 'status'), 'fixed-workload', 'unplanned public operation')
    equal(body, expected, 'original-identity', 'original HTTP input differs from frozen command')


def read_data(directory, events, wire):
    groups = {name: lines(directory / name, optional=name != 'sdk.jsonl') for name in FILES}
    ordered = sorted((row for values in groups.values() for row in values), key=lambda row: row['serial'])
    require([row['serial'] for row in ordered] == list(range(1, len(ordered) + 1)),
            'original-call-denominator', 'SDK original global sequence missing/duplicated')
    require(all(moment(a) <= moment(b) for a, b in zip(ordered, ordered[1:])),
            'original-call-denominator', 'SDK original clock/order changed')
    starts = [row for row in groups['sdk.jsonl'] if row['event'] == 'call_started']
    issued = [row for row in events if row['event'] == 'sdk_command_issued']
    require(len(starts) == len(issued) <= spec.BOUNDS['sdk_calls']
            and len({row['id'] for row in starts}) == len(starts),
            'original-call-denominator', 'missing, repeated or unbounded SDK command')
    require({row['command']['id'] for row in issued} == {row['id'] for row in starts},
            'original-call-denominator', 'controller command differs from real SDK execution')
    calls = {}
    for started in starts:
        identifier, command = started['id'], started['command']
        issue = only([row for row in issued if row['command']['id'] == identifier],
                     'original-call-denominator', 'missing original command')
        equal(command, issue['command'], 'original-call-denominator', 'actual SDK command changed')
        rows = [row for row in groups['sdk.jsonl'] if row['id'] == identifier]
        request = only([row for row in rows if row['event'] == 'http_request'],
                       'original-request', 'each SDK operation must issue exactly one original POST')
        finished = only([row for row in rows if row['event'] == 'call_finished'],
                        'original-slow-response', 'missing original SDK terminal')
        terminal = only([row for row in rows if row['event'] in ('http_response', 'http_error')],
                        'original-slow-response', 'missing original HTTP terminal, including slow responses')
        require(len(rows) == 4 and finished['posts'] == 1, 'original-call-denominator', 'unplanned SDK event/retry')
        require(moment(issue) <= moment(started) <= moment(request) < moment(terminal)
                and moment(request) < moment(finished), 'original-call-denominator', 'original HTTP chronology')
        require(request['method'] == 'POST' and request['redirect'] == 'error'
                and request['endpoint'] == command['endpoint'] + ('/v1/catalogue' if command['operation'] in
                    ('prepare_restore', 'resume_restore') else '/v1'),
                'original-request', 'actual public transport changed')
        equal(request['scope'], command['scope'], 'original-identity', 'request observer Scope changed')
        require(request['principal'] == spec.PRINCIPALS[command['scope']['tenant']],
                'original-identity', 'principal changed')
        body = parse(descriptor(directory, request['request']))
        require(body['version'] == 1 and body['operation'] == command['operation'],
                'original-request', 'actual wire operation differs from original')
        if command['operation'] not in ('prepare_restore', 'resume_restore'):
            equal(body['scope'], command['scope'], 'original-identity', 'complete original wire Scope changed')
        command_body(command, body)
        operation = command['operation']
        expected_admission = ('catalogue' if operation == 'prepare_restore' else
                              'recovery' if operation in ('open', 'activate', 'compact_copy', 'resume_restore') else
                              'data' if operation in ('create', 'execute', 'query') else 'control')
        require(request['admission'] == expected_admission, 'original-request', 'original admission class changed')
        observed = None
        if terminal['event'] == 'http_response':
            observed = parse(descriptor(directory, terminal['response']))
            require(terminal['complete'] is True and terminal['content_type'].split(';')[0] == 'application/json',
                    'original-slow-response', 'incomplete original HTTP response')
            require(observed['ok'] is finished['ok'], 'original-response', 'SDK rewrote original HTTP success/error')
            if observed['ok']:
                require(terminal['status'] == 200 and moment(terminal) <= moment(finished),
                        'original-response', 'successful HTTP response not completed before SDK result')
                value = observed['value']
                if command['operation'] == 'query':
                    decoded = wire.result(wire.b64(value['result']))
                    equal(typed_result(decoded), finished['value'], 'original-query', 'SDK result differs from original bytes')
                elif value.get('state') == 'committed':
                    raw, decoded = wire.committed(value)
                    equal(finished['value'], {'state': 'committed', 'receipt': value['receipt'],
                          'rawResult': {'blob': {'bytes': len(raw), 'sha256': sha(raw)}},
                          'result': typed_result(decoded)}, 'original-result', 'SDK committed bytes differ')
                else:
                    equal(value, finished['value'], 'original-response', 'SDK metadata differs from original wire')
            else:
                require(observed['error']['code'] == finished['error']['code'],
                        'original-response', 'original error code changed')
        else:
            require(finished['ok'] is False and finished['error']['outcome'] == 'unknown',
                    'original-unknown', 'HTTP loss must preserve original UNKNOWN')
        calls[identifier] = {'command': command, 'start': started, 'request': request,
                             'terminal': terminal, 'finish': finished, 'wire': body,
                             'response': observed}
    management = groups['management-intents.jsonl']
    require(len({row['id'] for row in management}) == len(management)
            and {row['id'] for row in management} == {identifier for identifier, call in calls.items()
                if call['command']['operation'] in ('snapshot_prepare', 'prepare_restore')},
            'original-identity', 'original management intent missing or duplicated')
    for row in management:
        call = calls[row['id']]
        command = call['command']
        require(row['operation'] == command['operation'] and moment(row) < moment(call['request']),
                'original-identity', 'management intent was not saved before actual request')
        if command['operation'] == 'snapshot_prepare':
            expected = {'version': 1, 'scope': command['scope'], 'input': command['input']}
        else:
            expected = {'version': 1, 'deployment': command['scope']['deployment'], 'tenant': command['scope']['tenant'],
                        'principal': spec.PRINCIPALS[command['scope']['tenant']],
                        'action': {'operation': 'prepare_restore', **command['input']}}
        equal(parse(descriptor(directory, row['serialized'])), expected,
              'original-identity', 'original saved management intent differs from wire/command')
    intents, inputs = {}, {}
    for row in groups['inputs.jsonl']:
        require(row['id'] not in inputs and row['event'] == 'input_before_prepare',
                'original-input', 'duplicate pre-invocation input')
        inputs[row['id']] = row
    for row in groups['intents.jsonl']:
        identifier = row['id']
        require(identifier not in intents and identifier in calls, 'original-identity', 'duplicate/unbound original Request')
        call = calls[identifier]
        require(call['command']['operation'] == 'execute' and moment(row) < moment(call['request']),
                'original-identity', 'original Request was not durably captured before execute')
        original = parse(descriptor(directory, row['serialized']))
        equal(original, {key: call['wire'][key] for key in ('scope', 'request', 'statements')},
              'original-identity', 'saved original Request/input differs from actual Execute')
        request = original['request']
        require(request['epoch'] == '1' and request['id'] == call['command']['request_id']
                and request['principal'] == spec.PRINCIPALS[original['scope']['tenant']]
                and wire.fingerprint(original['statements']) == request['fingerprint'],
                'original-identity', 'complete original identity/fingerprint differs')
        validate_sql(call, inputs.get(identifier), original, row, wire)
        intents[identifier] = original
    require(set(intents) == {key for key, value in calls.items() if value['command']['operation'] == 'execute'},
            'original-identity', 'missing or extra original Execute intent')
    require(set(inputs) == {key for key, value in calls.items() if value['command']['operation'] == 'execute'
                           and value['command']['kind'] != 'schema'}, 'original-input', 'input set differs from fixed SQL')
    ack_rows = defaultdict(list)
    for ack in groups['acks.jsonl']:
        identifier, original = ack['id'], ack['original']
        require(identifier in calls and original in intents, 'original-result', 'ACK has no original Request')
        call = calls[identifier]
        require(call['finish']['ok'] and call['response']['value']['state'] == 'committed',
                'original-result', 'ACK is not a real original committed response')
        equal(ack['receipt'], call['response']['value']['receipt'], 'original-result', 'receipt changed')
        raw = descriptor(directory, ack['encoded_result'])
        require(raw == wire.b64(call['response']['value']['result']), 'original-result', 'full original result bytes changed')
        equal(ack['receipt']['scope'], intents[original]['scope'], 'original-identity', 'result Scope differs')
        equal(ack['receipt']['request'], intents[original]['request'], 'original-identity', 'result Request differs')
        require(moment(call['terminal']) < moment(ack) <= moment(call['finish']),
                'original-result', 'ACK record chronology')
        for prior in ack_rows[original]:
            equal(prior['receipt'], ack['receipt'], 'original-result', 'recovery changed original receipt')
            require(prior['encoded_result'] == ack['encoded_result'], 'original-result', 'recovery changed original random result')
        ack_rows[original].append(ack)
    require({row['id'] for rows in ack_rows.values() for row in rows} == {
        key for key, value in calls.items() if value['finish']['ok']
        and value['response']['value'].get('state') == 'committed'},
        'original-result', 'missing real committed original result')
    for call in calls.values():
        command = call['command']
        if command['operation'] in ('lookup', 'cancel'):
            original = intents[command['original']]
            equal(call['wire']['request'], original['request'], 'original-identity', 'lookup/cancel changed original identity')
            equal(command['scope'], original['scope'], 'original-identity', 'lookup/cancel changed Scope')
    return {'calls': calls, 'intents': intents, 'inputs': inputs, 'acks': dict(ack_rows), 'groups': groups}


def validate_sql(call, input_row, original, saved, wire):
    command, statements = call['command'], original['statements']
    kind = command['kind']
    if kind == 'schema':
        equal(statements, [{'sql': 'CREATE TABLE recovery_rows(id INTEGER PRIMARY KEY,payload BLOB NOT NULL)',
                            'params': []}], 'fixed-workload', 'schema input changed')
        require(input_row is None, 'original-input', 'schema unexpectedly has payload')
        return
    require(input_row is not None and moment(input_row) < moment(saved),
            'original-input', 'payload witness was not captured before request preparation')
    count = spec.SEED_BATCH_ROWS if kind == 'bulk' else 1
    size = 4096 if kind == 'hot' else spec.BLOB_BYTES
    require(kind in ('bulk', 'hot', 'update') and len(statements) == 2,
            'fixed-workload', 'unplanned SQL operation')
    equal(statements[1], {'sql': 'SELECT random() AS original_witness', 'params': []},
          'original-random-result', 'original non-deterministic witness SQL changed')
    sql = ('UPDATE recovery_rows SET payload=? WHERE id=?' if kind == 'update' else
           'INSERT INTO recovery_rows(id,payload) VALUES' + ','.join(['(?,?)'] * count))
    require(statements[0]['sql'] == sql, 'fixed-workload', 'original mutation SQL changed')
    parameters = statements[0]['params']
    require(len(parameters) == count * 2 and len(input_row['changes']) == count,
            'original-input', 'input row/parameter denominator changed')
    first = command.get('first', 0)
    for index, change in enumerate(input_row['changes']):
        identity, payload = (parameters[1], parameters[0]) if kind == 'update' else parameters[index * 2:index * 2 + 2]
        equal(identity, {'type': 'integer', 'value': str(first + index)}, 'original-input', 'original row identity changed')
        require(payload['type'] == 'blob' and set(payload) == {'type', 'base64'}, 'original-input', 'BLOB parameter shape')
        raw = wire.b64(payload['base64'])
        equal(change, {'id': first + index, 'bytes': size, 'sha256': sha(raw)},
              'original-input', 'before-input hash does not match original raw request')
        require(len(raw) == size and len(set(raw)) > 128, 'original-input', 'sparse/constant payload substituted')


def call_window(call, row):
    return moment(call['request']) <= moment(row) <= moment(call['terminal'])


def check_rows(data, ids, source_originals, pending=None):
    expected = {}
    for identifier in source_originals + ([pending] if pending else []):
        require(identifier in data['acks'], 'original-result', 'original committed result missing')
        for change in data['inputs'].get(identifier, {}).get('changes', []):
            expected[change['id']] = {'blob': {'bytes': change['bytes'], 'sha256': change['sha256']}}
    observed = []
    for identifier in ids:
        call = data['calls'][identifier]
        row = only([item for item in data['groups']['rows.jsonl'] if item['id'] == identifier],
                   'every-original-blob', 'missing original recovered row batch')
        actual = call['finish']['value']['statements'][0]['rows']
        equal(row['rows'], actual, 'every-original-blob', 'row ledger differs from actual full query')
        require(call['wire']['statements'][0]['sql'] ==
                'SELECT id,payload FROM recovery_rows WHERE id>=? AND id<? ORDER BY id',
                'every-original-blob', 'row query changed')
        for identity, payload in actual:
            require(identity == {'integer': str(len(observed))}, 'every-original-blob', 'missing/extra/reordered recovered row')
            equal(payload, expected.get(len(observed)), 'every-original-blob', 'recovered BLOB differs from original input')
            observed.append(identity)
    require(len(observed) == len(expected) and len(expected) in (1, spec.SEED_ROWS),
            'every-original-blob', 'full recovered payload denominator missing')
    return len(observed)
