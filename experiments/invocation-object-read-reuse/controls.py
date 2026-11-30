#!/usr/bin/env python3
"""Directed projections of verified originals; one full audit and no SQL rerun."""
import argparse
import copy
import json
from pathlib import Path

import oracle
import shared
import spec
import stages

lifecycle = shared.lifecycle
with shared.siblings(oracle=shared.auditor(True), lifecycle=lifecycle, spec=spec):
    _legacy = shared.module('baseline_controls', shared.ROOT / 'experiments/equal-seed-load/controls.py')
ledger_cases = _legacy.ledger_cases


def reject(name, rule, operation):
    try:
        with oracle.normalized():
            operation()
    except oracle.Rejected as error:
        if error.rule != rule:
            raise AssertionError(f'{name}: expected {rule}, reached {error.rule}') from error
        return {'name': name, 'expected': rule, 'observed': error.rule}
    raise AssertionError('directed mutation accepted: ' + name)


def missing_hook_projection(baseline, end, load_successes):
    """Remove a proven successful body hook, preferring load over seed ACKs."""
    if type(load_successes) is not int or load_successes < 0:
        raise ValueError('invalid original load success count')
    source = 'load' if load_successes else 'seed_baseline'
    changed = copy.deepcopy(end if load_successes else baseline)
    body = changed['lanes'][0]['intervals'][0]
    old = (baseline['lanes'][0]['intervals'][0] if load_successes else
           {'completed': '0', 'buckets': ['0'] * len(spec.BUCKETS_US), 'total_us': '0'})
    amount = int(body['completed']) - int(old['completed'])
    if amount <= 0:
        raise AssertionError('actual positive completed-body control unavailable: ' + source)
    body['not_reached'] = str(int(body['not_reached']) + amount)
    for key in ('completed', 'buckets', 'total_us'):
        body[key] = copy.deepcopy(old[key])
    lifecycle.parse(changed)
    return {'source_phase': source, 'snapshot': changed}


def invocation_controls(cell, contract, config, events, lifecycle_rows, original):
    reader = shared.reader(True)
    rows, s3 = reader.rows(cell / 'invocation.jsonl'), reader.rows(cell / 's3.jsonl')
    sdk = reader.rows(cell / 'sdk.jsonl')
    bodies = {row['boundary']: reader.wire.parse(reader.raw(cell, row['response'])) for row in rows}
    cases = []
    def mutate(name, rule, change, check=stages.parse):
        value = copy.deepcopy(bodies['baseline'])
        change(value)
        cases.append(reject(name, rule, lambda: check(value)))
    mutate('invocation-invalid-flag', 'invocation-invalid', lambda value: value.update(valid=False))
    mutate('invocation-unit-changed', 'invocation-version', lambda value: value.update(unit='microseconds'))
    mutate('invocation-numeric-counter', 'invocation-integer', lambda value: value['cohorts'][0].update(started=0))
    mutate('invocation-extra-field', 'invocation-shape', lambda value: value.update(reset=True))
    mutate('invocation-cohort-order', 'invocation-cohorts', lambda value: value['cohorts'].reverse())
    mutate('invocation-stage-order', 'invocation-stages', lambda value: value['cohorts'][0]['stages'].reverse())
    mutate('invocation-exclusive-double-count', 'invocation-exclusive-conservation',
        lambda value: value['cohorts'][0]['stages'][0].update(exclusive_ns='0'),
        # Guarantee an exclusive mismatch independently of timer resolution.
        check=lambda value: exclusive_mutation(value))
    mutate('invocation-histogram-denominator', 'invocation-histogram-denominator',
        lambda value: value['cohorts'][0]['buckets'].__setitem__(0, str(int(value['cohorts'][0]['buckets'][0]) + 1)))
    mutate('invocation-unreached-called-stage', 'invocation-reached-denominator',
        lambda value: value['cohorts'][0]['stages'][0].update(reached_invocations='0'))
    def active(value):
        root = value['cohorts'][0]
        root['started'] = str(int(root['started']) + 1)
        root['active'] = '1'
    mutate('invocation-active-attribution', 'invocation-nonquiescent', active,
           check=lambda value: stages.complete(stages.parse(value)))
    wrong = copy.deepcopy(config)
    wrong['lifecycle_diagnostics']['invocation_stages'] = False
    cases.append(reject('invocation-config-arm-mismatch', 'invocation-diagnostic-profile',
                        lambda: oracle.configuration(wrong, contract)))
    omitted = copy.deepcopy(config)
    del omitted['lifecycle_diagnostics']['invocation_stages']
    cases.append(reject('invocation-config-field-deleted', 'invocation-diagnostic-profile',
                        lambda: oracle.configuration(omitted, contract)))
    grouped_off = copy.deepcopy(config)
    grouped_off['admission']['group_commit'] = None
    cases.append(reject('invocation-group-disabled', 'paired-configuration',
                        lambda: oracle.configuration(grouped_off, contract)))
    for label, mutate in (
            ('wrong-arm', lambda value: value['execution'].update(invocation_object_read_reuse=False)),
            ('numeric-arm', lambda value: value['execution'].update(invocation_object_read_reuse=1)),
            ('erased-arm', lambda value: value['execution'].pop('invocation_object_read_reuse')),
            ('extra-budget', lambda value: value['execution'].update(invocation_object_read_reuse_bytes=524288)),
            ('changed-result-budget', lambda value: value['execution'].update(result_memory_bytes=268435456))):
        changed_config = copy.deepcopy(config)
        mutate(changed_config)
        cases.append(reject('read-reuse-' + label, 'read-reuse-execution-profile',
                            lambda: oracle.configuration(changed_config, contract)))
    def check_rows(projected, projected_events=events, projected_s3=s3, projected_sdk=sdk):
        return oracle.snapshots(cell, config, contract, projected_events, projected, lifecycle_rows,
                                projected_s3, projected_sdk)
    cases.append(reject('invocation-extra-get', 'invocation-get-denominator', lambda: check_rows([*rows, rows[-1]])))
    wrong_rows = copy.deepcopy(rows)
    wrong_rows[0]['status'] = 404
    cases.append(reject('invocation-enabled-404', 'invocation-endpoint-status', lambda: check_rows(wrong_rows)))
    foreign = copy.deepcopy(rows)
    foreign[0]['request']['token_sha256'] = config['credentials'][0]['sha256']
    cases.append(reject('invocation-business-token', 'invocation-request-source', lambda: check_rows(foreign)))
    wrong_hash = copy.deepcopy(rows)
    wrong_hash[0]['response']['sha256'] = '0' * 64
    cases.append(reject('invocation-raw-digest-changed', 'raw-path', lambda: check_rows(wrong_hash)))
    changed = copy.deepcopy(events)
    marker = next(row for row in changed if row['event'] == 'invocation_boundary')
    marker['response_ns'] += 1
    cases.append(reject('invocation-boundary-rebound', 'invocation-boundary-source',
                        lambda: check_rows(rows, changed)))
    shifted = copy.deepcopy(rows)
    shifted[0]['response_ns'] = shifted[0]['request_ns']
    cases.append(reject('invocation-empty-interval', 'invocation-clock', lambda: check_rows(shifted)))
    intruder = copy.deepcopy(next(row for row in s3 if row['event'] == 'request'))
    intruder['monotonic_ns'] = rows[0]['request_ns'] + 1
    cases.append(reject('invocation-diagnostic-issued-s3', 'invocation-diagnostic-s3-isolation',
                        lambda: check_rows(rows, events, [*s3, intruder])))
    post = copy.deepcopy(next(row for row in sdk if row['event'] == 'http_request'))
    post['monotonic_ns'] = rows[0]['request_ns']
    cases.append(reject('invocation-diagnostic-new-business-post', 'invocation-diagnostic-business-isolation',
                        lambda: check_rows(rows, events, s3, [*sdk, post])))
    delta = original['cells'][cell.name]['invocation']['delta']
    lifecycle_delta = copy.deepcopy(original['cells'][cell.name]['lifecycle']['delta'])
    lifecycle_delta['groups']['attempts'] += 1
    cases.append(reject('invocation-group-member-root-duplication', 'invocation-group-denominator',
                        lambda: stages.bind(delta, lifecycle_delta)))
    lifecycle_delta = copy.deepcopy(original['cells'][cell.name]['lifecycle']['delta'])
    lifecycle_delta['lanes']['data']['intervals']['invocation']['completed'] += 1
    cases.append(reject('invocation-missing-single-root', 'invocation-single-denominator',
                        lambda: stages.bind(delta, lifecycle_delta)))
    disabled = cell.parent / 'rate-32-off-1'
    off_rows = reader.rows(disabled / 'invocation.jsonl')
    off_rows[0]['status'] = 404
    off_config = reader.wire.parse((disabled / 'service-config.json').read_bytes())
    cases.append(reject('reuse-off-still-requires-invocation-200', 'invocation-endpoint-status', lambda: oracle.snapshots(
        disabled, off_config, spec.CONTRACTS[32, False], reader.rows(disabled / 'events.jsonl'), off_rows,
        reader.rows(disabled / 'diagnostics.jsonl'), reader.rows(disabled / 's3.jsonl'),
        reader.rows(disabled / 'sdk.jsonl'))))
    with oracle.normalized():
        unchanged, transport = check_rows(rows)
        result = stages.cohort(unchanged['baseline'], unchanged['end'],
                              original['cells'][cell.name]['lifecycle']['delta'])
    oracle.same(result, delta, 'invocation-positive-control')
    oracle.same(transport, original['cells'][cell.name]['invocation']['transport'], 'invocation-positive-transport')
    return cases


def exclusive_mutation(value):
    # Remove all exclusive allocation and add one nanosecond to Other. The
    # parser must reject exactly the additive equation, not rely on nonzero CPU.
    root = value['cohorts'][0]
    for item in root['stages']:
        item['exclusive_ns'] = '0'
    root['stages'][0]['exclusive_ns'] = str(int(root['observed_ns']) - 1)
    return stages.parse(value)


def publication_source(rows):
    """A zero-ACK load still has the fixed, independently verified seed prefix."""
    for phase in ('load', 'seed_rows'):
        if any(row['event'] == 'request' and row['phase'] == phase
               and row['method'] == 'PUT' and row['path'].startswith(oracle.base.PREFIX) for row in rows):
            return phase
    raise oracle.Rejected('read-reuse-publication-positive-source')


def projected_controls(directory, original):
    directory = Path(directory)
    cell = directory / 'rate-32-on-1'
    contract = spec.CONTRACTS[32, True]
    reader, auditor = shared.reader(True), shared.auditor(True)
    configuration = reader.wire.parse((cell / 'service-config.json').read_bytes())
    sdk, intents = reader.rows(cell / 'sdk.jsonl'), reader.rows(cell / 'intents.jsonl')
    with oracle.normalized():
        planned, calls, original_measurements = reader.client(cell, configuration, sdk, intents, contract)
    events, rows = reader.rows(cell / 'events.jsonl'), reader.rows(cell / 'diagnostics.jsonl')

    def check_projection(projection):
        if 'sdk.jsonl' in projection:
            history = projection['sdk.jsonl']
            oracle.need(len(history) <= spec.BOUNDS['sdk_rows'], 'ledger-row-budget')
            oracle.need(sum(row['event'] == 'http_request' for row in history)
                        <= spec.BOUNDS['http_posts'], 'http-post-budget')
            reader.client(cell, configuration, history, intents, contract)
        elif 'service-config.json' in projection:
            oracle.configuration(projection['service-config.json'], contract)
        elif 's3.jsonl' in projection:
            auditor.s3_exchanges(projection['s3.jsonl'])
            auditor.head_conditions(cell, projection['s3.jsonl'])
        else:
            auditor.diagnostic_cohort(cell, configuration,
                projection.get('events.jsonl', events), projection.get('diagnostics.jsonl', rows), planned, calls)

    cases = [reject(name, rule, lambda: check_projection(projection))
             for name, rule, projection in ledger_cases(cell)]
    selected = {row['boundary']: row['attempt'] for row in events if row['event'] == 'diagnostic_boundary'}
    snapshots = {boundary: reader.wire.parse(reader.raw(cell,
        next(row['response'] for row in rows if row['attempt'] == attempt))) for boundary, attempt in selected.items()}
    before, after = (lifecycle.parse(snapshots[name]) for name in ('baseline', 'end'))
    expected = original['cells'][cell.name]['lifecycle']['expected_acquires']
    invalid = copy.deepcopy(snapshots['end'])
    invalid['valid'] = False
    cases.append(reject('invalid-snapshot', 'lifecycle-invalid', lambda: lifecycle.parse(invalid)))
    wrong = dict(expected, data=expected['data'] + 1)
    cases.append(reject('wrong-acquire-cohort', 'lifecycle-cohort-denominator',
                        lambda: lifecycle.cohort(before, after, wrong)))
    active = copy.deepcopy(snapshots['end'])
    active['lanes'][0]['acquired'] = str(int(active['lanes'][0]['acquired']) + 1)
    active['lanes'][0]['active'] = '1'
    cases.append(reject('nonquiescent-end', 'lifecycle-nonquiescent',
                        lambda: lifecycle.cohort(before, lifecycle.parse(active), expected)))
    changed_baseline = copy.deepcopy(snapshots['baseline'])
    changed_baseline['lanes'][0]['acquired'] = str(int(changed_baseline['lanes'][0]['acquired']) + 1)
    changed_baseline['lanes'][0]['active'] = '1'
    cases.append(reject('baseline-seed-cohort-missing', 'lifecycle-seed-cohort-denominator',
        lambda: auditor.seed_baseline(lifecycle.parse(changed_baseline), planned, calls)))
    missing = missing_hook_projection(snapshots['baseline'], snapshots['end'],
                                      original['cells'][cell.name]['lifecycle']['proven_complete_successes']['data'])
    missing_parsed = lifecycle.parse(missing['snapshot'])
    if missing['source_phase'] == 'load':
        delta = lifecycle.cohort(before, missing_parsed, expected)
        check_missing_hook = lambda: auditor.complete_intervals(delta, planned, calls)
    else:
        check_missing_hook = lambda: auditor.seed_baseline(missing_parsed, planned, calls)
    cases.append(reject('missing-hook-with-conserved-counts', 'lifecycle-success-interval-complete',
                        check_missing_hook))
    envelope = reader.rows(cell / 'envelope.jsonl')
    starts, ends = auditor.owned_inventory(events)
    sample = copy.deepcopy(next(row for row in envelope
        if any(process['role'] == 'backend' for process in row['processes'])))
    sample['processes'] = [row for row in sample['processes'] if row['role'] not in ('backend', 'node', 'observer')]
    for role in ('backend', 'node', 'observer'):
        sample['totals'][role] = {'rss_bytes': 0, 'fds': 0, 'tasks': 0}
    cases.append(reject('deleted-live-role-samples-with-zero-totals', 'resource-live-process-denominator',
                        lambda: auditor.process_presence(sample, starts, ends)))
    duplicate = [*events, copy.deepcopy(next(iter(starts.values())))]
    cases.append(reject('duplicate-owned-process-start', 'resource-process-denominator',
                        lambda: auditor.owned_inventory(duplicate)))
    boundaries = auditor.round_boundaries(directory)
    boundaries[0], boundaries[3] = boundaries[3], boundaries[0]
    cases.append(reject('swapped-off-cells', 'round-run-order', lambda: auditor.validate_round_order(boundaries)))
    manifest = copy.deepcopy(reader.wire.parse((directory / 'inputs.json').read_bytes())['fixture'])
    manifest[next(iter(manifest))] = '0' * 64
    cases.append(reject('changed-fixture-source', 'fixture-control-source',
        lambda: reader.archive(directory / 'fixture-source.tar', manifest, 'fixture-control-source')))

    cases.extend(invocation_controls(cell, contract, configuration, events, rows, original))
    s3 = reader.rows(cell / 's3.jsonl')
    delta = original['cells'][cell.name]['invocation']['delta']
    changed_reads = copy.deepcopy(delta)
    changed_reads['single_execute']['stages']['object_read']['calls'] += 1
    cases.append(reject('extra-stage-read-with-unchanged-wire-get', 'read-reuse-wire-get-denominator',
                        lambda: oracle.leaves(changed_reads, s3, planned, calls)))
    oracle.same(oracle.leaves(delta, s3, planned, calls),
                original['cells'][cell.name]['invocation']['wire_denominators'], 'read-reuse-positive-wire-leaves')
    ledger = {row['request_serial']: row for row in s3 if row['event'] == 'response'}
    source_phase = publication_source(s3)
    selected = [row for row in s3 if row['event'] == 'request' and row['phase'] == source_phase]
    put = next(row for row in selected if row['method'] == 'PUT' and row['path'].startswith(reader.PREFIX))
    readback = min((row for row in selected if row['method'] == 'GET' and row['path'].startswith(reader.PREFIX)
                    and reader.moment(row) > reader.moment(ledger[put['request_serial']])), key=reader.moment)
    changed = [row for row in s3 if row['request_serial'] != readback['request_serial']]
    cases.append(reject('deleted-exact-put-readback', 'read-reuse-exact-readback',
                        lambda: oracle.publication_reads(cell, changed, source_phase)))
    head = next(row for row in selected if row['method'] == 'PUT' and row['path'] == reader.HEAD)
    current = reader.wire.parse(reader.raw(cell, head['request']))
    key = reader.PREFIX + current['data_root']
    manifest = max((row for row in selected if row['method'] == 'GET' and row['path'] == key
                    and reader.moment(ledger[row['request_serial']]) < reader.moment(head)), key=reader.moment)
    changed = [row for row in s3 if row['request_serial'] != manifest['request_serial']]
    cases.append(reject('deleted-independent-final-manifest', 'read-reuse-final-manifest',
                        lambda: oracle.publication_reads(cell, changed, source_phase)))
    positive_publication = oracle.publication_reads(cell, s3, source_phase)
    oracle.same(oracle.publication_reads(cell, s3), original['cells'][cell.name]['preserved_publication_reads'],
                'read-reuse-positive-publication-reads')
    with oracle.normalized():
        unchanged = auditor.diagnostic_cohort(cell, configuration, events, rows, planned, calls)
    oracle.same(unchanged, original['cells'][cell.name]['lifecycle'], 'positive-control')
    for phase, measured in original_measurements.items():
        oracle.same(measured, {key: original['cells'][cell.name]['measurements'][phase][key] for key in measured},
                    'positive-client-projection')
    return {'status': 'PASSED', 'negative_controls': cases, 'positive_controls': 1,
            'actual_originals_rerun': False, 'projection_deadline_seconds': spec.DEADLINES['matrix_audit_seconds'],
            'missing_hook_source_phase': missing['source_phase'],
            'publication_controls_source_phase': source_phase,
            'positive_publication_controls': positive_publication,
            'positive_control_scope': 'unchanged verified client, lifecycle and invocation projections',
            'runtime_commit': original['runtime_commit']}


def check(directory):
    # The only full eight-cell original audit; controls use immutable projections
    # and the remainder of the same frozen matrix-extra audit budget.
    original = oracle.verify(directory)
    remaining = spec.DEADLINES['matrix_audit_seconds'] - original['matrix_extra_audit_seconds_used']
    oracle.need(remaining > 0, 'independent-audit-deadline')
    with oracle.deadline(remaining):
        controls = projected_controls(directory, original)
    return {'audit': original, 'controls': controls}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('evidence', type=Path)
    print(json.dumps(check(parser.parse_args().evidence), indent=2, sort_keys=True))
