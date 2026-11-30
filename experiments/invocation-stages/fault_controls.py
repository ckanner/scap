#!/usr/bin/env python3
"""Directed immutable projections after one complete real-fault byte audit."""
import argparse
from copy import deepcopy
import json
from pathlib import Path

import fault_oracle as oracle
import fault_spec as spec
import shared
import stages


def reject(name, expected, operation):
    try:
        operation()
    except ValueError as error:
        observed = getattr(error, 'rule', str(error))
        if observed != expected:
            raise AssertionError(f'{name}: expected {expected!r}, got {observed!r}') from error
        return {'name': name, 'expected': expected, 'observed': observed}
    raise AssertionError('negative projection accepted: ' + name)


def check(evidence):
    evidence = Path(evidence)
    original = oracle.verify(evidence)
    read = lambda name: oracle.original.read(evidence / name)
    events, history, client, probe = (read(name) for name in
        ('events.jsonl', 'history.jsonl', 'http-client-ledger.jsonl', 'probe.jsonl'))
    calls, by_command, acknowledgements = oracle.http(events, client, probe)
    held = oracle.gates(events, history, calls, by_command)
    rows = read('diagnostics.jsonl')
    parsed, windows = {}, {}
    total = {'invocation': 0, 'lifecycle': 0}
    for row in rows:
        kind, name = row['kind'], row['boundary']
        raw = shared.reader(True).raw(evidence, row['response'])
        total[kind] += len(raw)
        parsed.setdefault(name, {})[kind] = (stages.parse(oracle.parse(raw)) if kind == 'invocation'
                                             else shared.lifecycle.parse(oracle.parse(raw)))
        windows.setdefault(name, {})[kind] = row
    cases = []
    changed = [*events, dict(events[-1], event='unplanned_actual')]
    cases.append(reject('unknown-event', 'unexpected event kind: events',
        lambda: oracle.inventory(changed, history, client, probe)))
    changed = [row for row in events if not (row['event'] == 'http_request' and row['command'] == 'overflow')]
    for index, row in enumerate(changed, 1):
        changed[index - 1] = dict(row, sequence=index)
    cases.append(reject('missing-original-overflow', 'fixed 37 POST denominator changed',
        lambda: oracle.inventory(changed, history, client, probe)))
    duplicate = [*client, deepcopy(next(row for row in client if row['event'] == 'http_request'))]
    cases.append(reject('duplicate-sdk-post', 'missing/duplicate exact SDK POST',
        lambda: oracle.http(events, duplicate, probe)))
    changed_probe = deepcopy(probe)
    next(row for row in changed_probe if row['event'] == 'command_finished'
         and row['command'] == 'http_response_loss')['outcome'] = 'ok'
    cases.append(reject('lost-reply-claimed-original-ack', 'SDK outcome differs from fixed command',
        lambda: oracle.http(events, client, changed_probe)))
    changed = deepcopy(events)
    arm = next(row for row in changed if row['event'] == 'fault_armed' and row['id'] == 'lost_member_reply')
    request = calls[by_command['http_response_loss'][0]]['request']
    arm['monotonic_ns'] = oracle.moment(request) + 1
    cases.append(reject('lost-reply-armed-after-request', 'lost reply fault was not armed before original request',
        lambda: oracle.http(changed, client, probe)))
    changed = deepcopy(events)
    next(row for row in changed if row['event'] == 'fault_released'
         and row['id'] == 'immutable_readback')['request_serial'] += 1
    cases.append(reject('readback-gate-released-another-serial', 'fault released another original serial',
        lambda: oracle.gates(changed, history, calls, by_command)))
    changed = deepcopy(history)
    head_serial = held['group_head']['request_serial']
    for row in changed:
        if row.get('request_serial') == head_serial:
            row['if_match'] = 'unobserved-original-etag'
    cases.append(reject('unobserved-original-head-etag', 'CAS has no original accepted predecessor',
        lambda: oracle.authority(events, changed, calls, by_command, acknowledgements)))
    changed_rows = deepcopy(rows)
    changed_rows[0]['request']['token_sha256'] = '0' * 64
    cases.append(reject('foreign-diagnostic-credential', 'fault diagnostic auth/URL',
        lambda: oracle.diagnostics(evidence, events, history, changed_rows, held)))
    cases.append(reject('extra-diagnostic-get', 'fault diagnostic GET denominator',
        lambda: oracle.diagnostics(evidence, events, history, [*rows, rows[0]], held)))
    for kind in ('invocation', 'lifecycle'):
        window = next(row for row in rows if row['kind'] == kind)
        inside = window['request_ns'] + (window['response_ns'] - window['request_ns']) // 2
        request = deepcopy(next(row for row in history if row['event'] == 'object_request' and row['method'] == 'GET'))
        request['monotonic_ns'] = inside
        cases.append(reject(kind + '-diagnostic-induced-s3-get', 'diagnostic window issued S3 request',
            lambda: oracle.diagnostics(evidence, events, [*history, request], rows, held)))
        post = deepcopy(next(row for row in events if row['event'] == 'http_request'))
        post['monotonic_ns'] = inside
        cases.append(reject(kind + '-diagnostic-overlapped-business-post', 'diagnostic window issued business POST',
            lambda: oracle.diagnostics(evidence, [*events, post], history, rows, held)))
    for gate in ('head_put', 'immutable_put', 'immutable_readback', 'queue_gate', 'group_head'):
        changed_holds = deepcopy(held)
        changed_holds[gate]['held_ns'] = 2**64 - 1
        cases.append(reject('unattributed-' + gate + '-hold', 'stage omitted original relay hold duration',
            lambda: oracle.timing_semantics(parsed, windows, changed_holds, total)))
    changed = deepcopy(parsed)
    changed['head_held']['invocation']['single_execute']['stages']['head_cas']['calls'] += 1
    cases.append(reject('active-stage-prefix-exported', 'active root exported unfinished stage prefix',
        lambda: oracle.timing_semantics(changed, windows, held, total)))
    changed = deepcopy(parsed)
    changed['sql_error_end']['invocation']['single_execute']['incomplete'] = 1
    cases.append(reject('ordinary-error-marked-incomplete', 'ordinary errors were censored/incomplete',
        lambda: oracle.timing_semantics(changed, windows, held, total)))
    changed = deepcopy(parsed)
    for name in ('group_end', 's3_error_end', 'response_loss_end', 'before_crash'):
        changed[name]['invocation']['group_attempt']['stages']['native_sql']['reached_invocations'] = 4
    cases.append(reject('group-members-counted-as-root-reach', 'group timing duplicated per-member root',
        lambda: oracle.timing_semantics(changed, windows, held, total)))
    changed = deepcopy(parsed)
    changed['fresh_restart']['invocation']['single_execute']['stages']['native_sql']['calls'] = 1
    cases.append(reject('ephemeral-stage-inherited-after-restart', 'cold process inherited ephemeral observation',
        lambda: oracle.timing_semantics(changed, windows, held, total)))
    unchanged = oracle.timing_semantics(parsed, windows, held, total)
    oracle.equal(unchanged, original['invocation'], 'unchanged positive timing projection')
    oracle.equal(oracle.diagnostics(evidence, events, history, rows, held), original['invocation'],
                 'unchanged original diagnostic isolation')
    resource = [row for row in events if row['event'] == 'resource_sample']
    removed = resource[1]['sample']
    changed = [row for row in events if row['event'] != 'resource_sample' or row['sample'] != removed]
    cases.append(reject('deleted-original-resource-sample', 'resource sample denominator',
        lambda: oracle.resource_samples(changed)))
    for field in ('peak_evidence_bytes', 'minimum_free_bytes', 'max_gap_ns'):
        changed = deepcopy(events)
        next(row for row in changed if row['event'] == 'resource_sample_summary')[field] += 1
        cases.append(reject('forged-resource-summary-' + field, 'resource summary differs from original samples',
            lambda: oracle.resource_samples(changed)))
    changed = deepcopy(events)
    sample = next(row for row in changed if row['event'] == 'resource_sample' and row['sample'] == 2)
    first = next(row for row in changed if row['event'] == 'resource_sample' and row['sample'] == 1)
    sample['sample_started_ns'] = first['sample_started_ns'] + spec.BOUNDS['sample_max_gap_ms'] * 10**6 + 1
    sample['sample_completed_ns'] = sample['sample_started_ns'] + 1
    sample['monotonic_ns'] = sample['sample_completed_ns'] + 1
    cases.append(reject('unobserved-resource-gap', 'resource sample gap', lambda: oracle.resource_samples(changed)))
    changed = deepcopy(events)
    sample = next(row for row in changed if row['event'] == 'resource_sample' and row['final'])
    stopped = oracle.moment(oracle.one(changed, 'resource_observer_stop_requested'))
    sample.update(sample_started_ns=stopped - 3, sample_completed_ns=stopped - 2, monotonic_ns=stopped - 1)
    cases.append(reject('missing-resource-tail-coverage', 'resource sample tail coverage',
        lambda: oracle.resource_samples(changed)))
    oracle.equal(oracle.resource_samples(events), original['resources'], 'unchanged positive resource projection')
    return {'audit': original, 'controls': {'status': 'PASSED', 'negative_controls': cases,
        'positive_controls': 1, 'actual_originals_rerun': False,
        'interpretation': 'Read-only counterfactual projections of the one audited actual; never additional observations.'}}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('evidence', type=Path)
    print(json.dumps(check(parser.parse_args().evidence), sort_keys=True, indent=2))
