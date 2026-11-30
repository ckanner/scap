#!/usr/bin/env python3
"""Versioned full-byte read-reuse ABBA audit; all R1 invocation checks remain."""
import argparse
from bisect import bisect_right
from contextlib import contextmanager
import json
import math
from pathlib import Path
import time

import adapter
import shared
import spec
import stages

base = shared.reader(False)
Rejected, need, same, raw, one = base.Rejected, base.need, base.same, base.raw, base.one
REJECTIONS = tuple(shared.reader(flag).Rejected for flag in spec.ARMS)
common = shared.auditor(False)
deadline = common.deadline


@contextmanager
def normalized():
    try:
        yield
    except (*REJECTIONS, shared.lifecycle.Invalid, stages.Invalid) as error:
        if type(error) is Rejected:
            raise
        raise Rejected(error.rule) from error


def configuration(value, contract):
    with normalized():
        adapter.configuration(value, contract)


def snapshots(directory, config, contract, events, rows, lifecycle_rows, s3, sdk):
    """Both reuse arms retain the exact same two enabled, hash-bound bodies."""
    need(len(rows) == spec.STAGE_BOUNDS['gets'], 'invocation-get-denominator')
    same([row['attempt'] for row in rows], [1, 2], 'invocation-get-order')
    same([row['boundary'] for row in rows], ['baseline', 'end'], 'invocation-boundary-order')
    need(sum(row['event'] == 'invocation_boundary' for row in events) == 2,
         'invocation-boundary-denominator')
    observations, total, intervals = {}, 0, []
    expected_status = 200 if contract.invocation_stages else 404
    for row in rows:
        boundary = row['boundary']
        need(row['event'] == 'invocation_response' and row.get('status') == expected_status,
             'invocation-endpoint-status')
        same(row['request'], {'method': 'GET', 'url': 'http://' + config['listen'] + '/diagnostics/invocation',
            'token_sha256': config['lifecycle_diagnostics']['token_sha256']}, 'invocation-request-source')
        body = raw(directory, row['response'])
        need(len(body) <= spec.STAGE_BOUNDS['response_bytes'], 'invocation-body-budget')
        total += len(body)
        need(type(row['request_ns']) is int and type(row['response_ns']) is int
             and 0 < row['response_ns'] - row['request_ns'] <= spec.STAGE_BOUNDS['request_seconds'] * 10**9,
             'invocation-clock')
        marker = one([item for item in events if item['event'] == 'invocation_boundary'
                      and item['boundary'] == boundary], 'invocation-boundary')
        for key in ('attempt', 'response', 'response_ns'):
            same(marker[key], row[key], 'invocation-boundary-source')
        need(row['response_ns'] <= base.moment(marker), 'invocation-marker-clock')
        previous = one([item for item in events if item['event'] == 'diagnostic_boundary'
                        and item['boundary'] == boundary], 'diagnostic-boundary')
        original = one([item for item in lifecycle_rows if item['attempt'] == previous['attempt']],
                       'diagnostic-boundary-source')
        phase = 'load' if boundary == 'baseline' else 'verify'
        following = one([item for item in events if item['event'] == 'phase_started' and item['phase'] == phase],
                        'invocation-following-phase')
        need(original['response_ns'] <= base.moment(previous) < row['request_ns']
             < row['response_ns'] <= base.moment(marker) < base.moment(following), 'invocation-boundary-window')
        # No business phase can run in this quiescent gap. A new request here
        # would invalidate the endpoint's pure-memory cost/isolation claim.
        need(not any(item['event'] == 'request' and original['response_ns'] < base.moment(item)
                     <= row['response_ns'] for item in s3), 'invocation-diagnostic-s3-isolation')
        need(not any(item['event'] == 'http_request' and original['response_ns'] < base.moment(item)
                     <= row['response_ns'] for item in sdk), 'invocation-diagnostic-business-isolation')
        if contract.invocation_stages:
            need(row.get('content_type') == 'application/json', 'invocation-content-type')
            observations[boundary] = stages.parse(base.wire.parse(body))
            stages.complete(observations[boundary])
        intervals.append({'boundary': boundary, 'request_ns': row['request_ns'],
                          'response_ns': row['response_ns'], 'elapsed_ns': row['response_ns'] - row['request_ns'],
                          'status': row['status'], 'response_bytes': len(body)})
    need(total <= spec.STAGE_BOUNDS['body_bytes'], 'invocation-total-budget')
    return observations, {'get_attempts': len(rows), 'response_bytes': total, 'requests': intervals}


def leaves(delta, s3, planned, calls):
    """Wire-exact counts apply only to the declared all-ACK-or-intake workload."""
    for key, item in planned.items():
        if item['phase'] != 'load' or item['operation'] != 'execute':
            continue
        call = calls[key]
        rejection = call['rejection']
        need(call['finish']['ok'] or (rejection is not None
             and rejection['reason'].startswith('intake_data_')), 'invocation-wire-denominator-unresolved')
    requests = [row for row in s3 if row['event'] == 'request' and row['phase'] == 'load']
    immutable = [row for row in requests if row['method'] == 'PUT' and row['path'].startswith(base.PREFIX)]
    heads = [row for row in requests if row['method'] == 'PUT' and row['path'] == base.HEAD]
    values = {'immutable_put': len(immutable), 'immutable_readback': len(immutable), 'head_cas': len(heads)}
    for label, count in values.items():
        same(sum(item['stages'][label]['calls'] for item in delta.values()), count, 'invocation-wire-' + label)
    acks = sum(call['finish']['ok'] for key, call in calls.items()
               if key in planned and planned[key]['phase'] == 'load' and planned[key]['operation'] == 'execute')
    need(sum(item['stages']['native_sql']['calls'] for item in delta.values()) >= acks,
         'invocation-sql-ack-denominator')
    status_acks = 0
    for key, item in planned.items():
        if item['phase'] != 'load' or item['operation'] != 'status':
            continue
        call = calls[key]
        rejection = call['rejection']
        need(call['finish']['ok'] or (rejection is not None
             and rejection['reason'].startswith('intake_control_')),
             'read-reuse-control-denominator-unresolved')
        status_acks += int(call['finish']['ok'])
    actual_gets = sum(row['method'] == 'GET' for row in requests)
    observed_gets = sum(item['stages']['object_read']['calls']
                       + item['stages']['immutable_readback']['calls'] for item in delta.values())
    same(actual_gets, observed_gets + status_acks, 'read-reuse-wire-get-denominator')
    return {**values, 'original_execute_acks': acks, 'actual_gets': actual_gets,
            'observed_execute_gets': observed_gets, 'accepted_status_head_gets': status_acks}


def publication_reads(directory, s3, phase='load'):
    """Every original immutable PUT has its own following exact GET; every
    load publication has a later independent final Manifest GET. These are
    original relay facts, not an inference from internal cache/stage counters.
    """
    need(phase in ('load', 'seed_rows'), 'read-reuse-publication-phase')
    requests = [row for row in s3 if row['event'] == 'request' and row['phase'] == phase]
    responses = {row['request_serial']: row for row in s3 if row['event'] == 'response'}
    objects = [row for row in requests if row['path'].startswith(base.PREFIX)]
    puts = sorted((row for row in objects if row['method'] == 'PUT'), key=base.moment)
    gets = sorted((row for row in objects if row['method'] == 'GET'), key=base.moment)
    get_times = [base.moment(row) for row in gets]
    put_times = [base.moment(row) for row in puts]
    by_path = {}
    for row in gets:
        by_path.setdefault(row['path'], []).append(row)
    readbacks = set()
    for put in puts:
        reply = responses[put['request_serial']]
        following = bisect_right(get_times, base.moment(reply))
        need(following < len(gets), 'read-reuse-exact-readback')
        get = gets[following]
        body = responses[get['request_serial']]
        need(get['path'] == put['path'] and body['status'] == 200
             and get['request_serial'] not in readbacks, 'read-reuse-exact-readback')
        same(raw(directory, put['request']), raw(directory, body['response']), 'read-reuse-exact-readback')
        readbacks.add(get['request_serial'])
    publications = sorted((row for row in requests if row['method'] == 'PUT' and row['path'] == base.HEAD),
                          key=base.moment)
    after = 0
    for publication in publications:
        body = base.wire.parse(raw(directory, publication['request']))
        candidates = puts[bisect_right(put_times, after):bisect_right(put_times, base.moment(publication) - 1)]
        need(candidates, 'read-reuse-final-manifest')
        dependency_end = max(base.moment(responses[row['request_serial']]) for row in candidates)
        name = base.PREFIX + body['data_root']
        manifests = [row for row in by_path.get(name, []) if dependency_end < base.moment(row)
                     and base.moment(responses[row['request_serial']]) < base.moment(publication)
                     and responses[row['request_serial']]['status'] == 200
                     and row['request_serial'] not in readbacks]
        need(manifests, 'read-reuse-final-manifest')
        after = base.moment(responses[publication['request_serial']])
    return {'immutable_puts': len(puts), 'distinct_exact_readbacks': len(readbacks),
            'independent_final_manifest_gets': len(publications)}


def audit_cell(directory, contract, projections=None):
    directory, projections = Path(directory), projections or {}
    reader, original = shared.reader(contract.invocation_object_read_reuse), shared.auditor(contract.invocation_object_read_reuse)
    with normalized():
        report = adapter.audit_cell(directory, contract, projections)
        def load(name, row_limit, byte_limit):
            value = original.ledger(directory / name, row_limit, byte_limit)
            value = projections.get(name, value)
            need(len(value) <= row_limit, 'ledger-row-budget')
            return value
        config = projections.get('service-config.json', reader.wire.parse((directory / 'service-config.json').read_bytes()))
        events = load('events.jsonl', spec.BOUNDS['events_rows'], spec.BOUNDS['events_bytes'])
        same(one([row for row in events if row['event'] == 'cell_started'], 'cell-start')['name'], directory.name,
             'observed-cell-name')
        rows = load('invocation.jsonl', spec.STAGE_BOUNDS['gets'], spec.STAGE_BOUNDS['ledger_bytes'])
        lifecycle_rows = load('diagnostics.jsonl', spec.BOUNDS['diagnostic_gets'], spec.BOUNDS['diagnostic_ledger_bytes'])
        s3 = load('s3.jsonl', spec.BOUNDS['trace_rows'], spec.BOUNDS['trace_bytes'])
        sdk = load('sdk.jsonl', spec.BOUNDS['sdk_rows'], spec.BOUNDS['sdk_bytes'])
        values, transport = snapshots(directory, config, contract, events, rows, lifecycle_rows, s3, sdk)
        attribution = {'status': 'DISABLED', 'transport': transport}
        if contract.invocation_stages:
            intents = load('intents.jsonl', contract.retained_entries, spec.BOUNDS['intent_bytes'])
            planned, calls, _ = reader.client(directory, config, sdk, intents, contract)
            delta = stages.cohort(values['baseline'], values['end'], report['lifecycle']['delta'])
            selected = report['lifecycle']['baseline_attempt']
            seed_lifecycle = shared.lifecycle.parse(reader.wire.parse(raw(directory,
                one([row for row in lifecycle_rows if row['attempt'] == selected], 'diagnostic-boundary-source')['response'])))
            seed_count = sum(item['phase'] in ('seed', 'seed_rows') and item['operation'] == 'execute'
                             for item in planned.values())
            baseline = values['baseline']
            same(baseline['single_execute']['started'] + seed_lifecycle['groups']['consumed'], seed_count,
                 'invocation-seed-denominator')
            same(baseline['group_attempt']['started'], seed_lifecycle['groups']['attempts'],
                 'invocation-seed-group-denominator')
            need(sum(item['stages']['native_sql']['calls'] for item in baseline.values()) >= seed_count,
                 'invocation-seed-sql-denominator')
            attribution = {'status': 'PASSED', 'transport': transport, 'delta': delta,
                'denominators': stages.bind(delta, report['lifecycle']['delta']),
                'wire_denominators': leaves(delta, s3, planned, calls),
                'seed_execute_count': seed_count,
                'interpretation': 'Closed observed wall time; only stage exclusive values are additive. Ordinary errors return. Histograms bind returned-inclusive time.'}
        preserved = publication_reads(directory, s3)
    return {**report, 'invocation_stages': True, 'preserved_publication_reads': preserved,
            'invocation_object_read_reuse': contract.invocation_object_read_reuse, 'invocation': attribution}


def comparison(baseline_cell, candidate_cell):
    need(baseline_cell['invocation_object_read_reuse'] is False
         and candidate_cell['invocation_object_read_reuse'] is True
         and baseline_cell['invocation_stages'] is candidate_cell['invocation_stages'] is True
         and baseline_cell['group_commit'] is candidate_cell['group_commit'] is True
         and baseline_cell['rate'] == candidate_cell['rate'], 'comparison-arms')
    baseline, candidate = (cell['measurements']['load'] for cell in (baseline_cell, candidate_cell))
    def metrics(value, cell):
        acks = value['original_ack_count']
        delta = cell['invocation']['delta']
        reads = sum(cohort['stages']['object_read']['calls'] for cohort in delta.values())
        inclusive = sum(cohort['stages']['object_read']['inclusive_ns'] for cohort in delta.values())
        return {'original_ack': acks,
            'offer_window_ack': value['original_ack_within_offer_window'],
            'success_p99_ms': value['scheduled_to_terminal_ms'].get('success', {}).get('p99'),
            'control_p99_ms': value['control_scheduled_to_terminal_ms'].get('p99'),
            'observed_object_read_calls_per_ack': reads / acks if acks else None,
            'observed_object_read_inclusive_ns_per_ack': inclusive / acks if acks else None,
            **{'s3_' + key + '_per_ack': value['cost_per_original_ack'][key]
               for key in ('requests', 'request_body_bytes', 'response_body_bytes')}}
    left, right = metrics(baseline, baseline_cell), metrics(candidate, candidate_cell)
    rows = []
    for label in left:
        before, after = left[label], right[label]
        valid = all(type(value) in (int, float) and math.isfinite(value) and value >= 0 for value in (before, after))
        rows.append({'metric': label, 'off': before, 'on': after,
                     'on_over_off': after / before if valid and before > 0 else None})
    return {'comparisons': rows,
        'diagnostic_transport': {key: value['invocation']['transport'] for key, value in
                                (('off', baseline_cell), ('on', candidate_cell))},
        'interpretation': 'Same binary, cap8, finite growth. Observation is enabled in both arms. This compares the optional bounded read-reuse candidate; no gain or statistical significance is inferred from correctness alone.'}


def validate_cells(rows):
    fields = ('name', 'group_commit', 'rate', 'invocation_stages', 'invocation_object_read_reuse', 'contract')
    need(type(rows) is list and all(type(row) is dict and set(fields) <= set(row)
         and row['group_commit'] is True and type(row['rate']) is int and row['invocation_stages'] is True
         and type(row['invocation_object_read_reuse']) is bool for row in rows),
         'cell-order')
    same([{key: row[key] for key in fields} for row in rows], spec.cells(), 'cell-order')


def matrix_inputs(directory):
    same(base.wire.parse((directory / 'plan.json').read_bytes()), spec.matrix_plan(), 'fixed-matrix-plan')
    result = base.wire.parse((directory / 'result.json').read_bytes())
    need(result['status'] == 'OBSERVED_NOT_AUDITED' and result['profile'] == spec.NAME
         and result['aws_standard'] == result['production_slo'] == 'NOT_RUN', 'run-completion')
    validate_cells(result['cells'])
    need(all(row['status'] == 'OBSERVED_NOT_AUDITED' and not row['cleanup_errors'] for row in result['cells']),
         'cell-completion')
    inputs = base.provenance(directory)
    common.validate_round_order(common.round_boundaries(directory))
    private = []
    for cell in spec.cells():
        events = base.rows(directory / cell['name'] / 'events.jsonl')
        private.append(one([row for row in events if row['event'] == 'cell_started'], 'cell-start')['private_directory'])
    need(len(set(private)) == len(spec.cells()), 'fresh-private-cell-directories')
    need(type(inputs['matrix_start_ns']) is int and type(result['finished_ns']) is int
         and 0 < result['finished_ns'] - inputs['matrix_start_ns'] <= spec.DEADLINES['run_seconds'] * 1_000_000_000,
         'matrix-deadline')
    return inputs


def verify(directory):
    directory = Path(directory)
    extra_started = time.monotonic()
    with deadline(spec.DEADLINES['matrix_audit_seconds']):
        inputs = matrix_inputs(directory)
    extra_used = time.monotonic() - extra_started
    audited, seed = {}, None
    for cell in spec.cells():
        contract = spec.CONTRACTS[cell['rate'], cell['invocation_object_read_reuse']]
        with deadline(spec.DEADLINES['audit_seconds']):
            report = audit_cell(directory / cell['name'], contract)
        same(report['binary'], inputs['tools']['scapd'], 'observed-service-binary')
        geometry = report['geometry_and_cost']['seed']
        if seed is None:
            seed = geometry
        same(geometry, seed, 'equal-seed-geometry')
        audited[cell['name']] = report
    extra_started = time.monotonic()
    remaining = spec.DEADLINES['matrix_audit_seconds'] - extra_used
    need(remaining > 0, 'independent-audit-deadline')
    with deadline(remaining):
        pairs = []
        for rate in spec.RATES:
            for suffix in ('1', '2'):
                baseline, candidate = f'rate-{rate}-off-{suffix}', f'rate-{rate}-on-{suffix}'
                pairs.append({'rate': rate, 'baseline': baseline, 'candidate': candidate,
                              **comparison(audited[baseline], audited[candidate])})
        allocated = inodes = 0
        for path in directory.rglob('*'):
            need(not path.is_symlink(), 'evidence-symlink')
            inodes += 1
            allocated += path.stat().st_blocks * 512
        need(allocated <= spec.BOUNDS['matrix_bytes'] and inodes <= spec.BOUNDS['matrix_inodes'], 'matrix-final-budget')
    extra_used += time.monotonic() - extra_started
    plan = spec.matrix_plan()
    return {'status': 'PASSED', 'profile': spec.NAME, 'cells': audited, 'pairs': pairs,
            'read_reuse_candidate_only': True, 'default_enabled': False,
            'measured_inserts': plan['measured_inserts'], 'seed_inserts': plan['seed_inserts'], 'equal_seed': seed,
            'runtime_commit': inputs['build_source_commit'], 'aws_standard': 'NOT_RUN',
            'production_slo': 'NOT_RUN', 'finite_growth_not_steady_state': True,
            'evidence_allocated_bytes': allocated, 'evidence_inodes': inodes,
            'matrix_extra_audit_seconds_used': extra_used}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('evidence', type=Path)
    print(json.dumps(verify(parser.parse_args().evidence), indent=2, sort_keys=True))
