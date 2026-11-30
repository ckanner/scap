"""Versioned read-reuse-v1 adapter for the complete original cell audit.

Only configuration schema acceptance changes. The explicit orchestration below
is copied from invocation-stages/adapter.py at 4c4b5ce, retaining the complete
equal-seed-load/oracle.py orchestration and all original
workload, protocol, native image, lifecycle, resource and provenance checks.
It never deletes fields from captured config, patches an imported function, or
loads a process runner. Every config byte remains bound to its launch digest.
"""
from pathlib import Path
import re

import shared
import spec


def configuration(config, contract):
    base = shared.reader(contract.invocation_object_read_reuse)
    profile = config.get('lifecycle_diagnostics', {})
    base.need(type(profile) is dict and set(profile) == {'version', 'token_sha256', 'invocation_stages'}
        and type(profile['version']) is int and profile['version'] == 1
        and type(profile['token_sha256']) is str
        and re.fullmatch('[0-9a-f]{64}', profile['token_sha256']) is not None
        and type(profile['invocation_stages']) is bool
        and profile['invocation_stages'] is contract.invocation_stages, 'invocation-diagnostic-profile')
    execution = config.get('execution')
    base.need(type(execution) is dict
        and set(execution) == {'result_memory_bytes', 'invocation_object_read_reuse'}
        and type(execution['result_memory_bytes']) is int
        and execution['result_memory_bytes'] == spec.RESULT_MEMORY_BYTES
        and type(execution['invocation_object_read_reuse']) is bool
        and execution['invocation_object_read_reuse'] is contract.invocation_object_read_reuse,
        'read-reuse-execution-profile')
    expected = spec.configuration(config['listen'], config['cache_directory'], config['s3']['endpoint'],
        config['credentials'][0]['sha256'], True, contract, profile['token_sha256'])
    base.same(config, expected, 'paired-configuration')


def audit_cell(directory, contract, projections=None):
    enabled = True
    original = shared.auditor(contract.invocation_object_read_reuse)
    base = shared.reader(contract.invocation_object_read_reuse)
    need, same, moment, raw, one = base.need, base.same, base.moment, base.raw, base.one
    ledger, seed_ack = original.ledger, original.seed_ack
    stage_deadlines, diagnostic_cohort = original.stage_deadlines, original.diagnostic_cohort
    resource_envelope, s3_exchanges = original.resource_envelope, original.s3_exchanges
    head_conditions, geometry_and_cost = original.head_conditions, original.geometry_and_cost
    directory, projections = Path(directory), projections or {}
    def load(name, limit, size):
        rows = ledger(directory / name, limit, size)
        value = projections.get(name, rows)
        need(len(value) <= limit, 'ledger-row-budget')
        return value
    config = projections.get('service-config.json', base.wire.parse((directory / 'service-config.json').read_bytes()))
    configuration(config, contract)
    workload = base.wire.parse((directory / 'workload.json').read_bytes())
    same(workload['plan'], contract.plan, 'fixed-plan')
    same(workload['calls'], spec.calls(contract), 'fixed-workload')
    same(workload['final_sql'], spec.ALL_ROWS, 'fixed-final-query')
    wanted = {str(item['row']) for item in spec.calls(contract) if 'row' in item}
    same(set(workload['payloads']), wanted, 'payload-denominator')
    for row, description in workload['payloads'].items():
        same(raw(directory, description), spec.payload(int(row)), 'fixed-payload')
    sdk = load('sdk.jsonl', spec.BOUNDS['sdk_rows'], spec.BOUNDS['sdk_bytes'])
    intents = load('intents.jsonl', contract.retained_entries, spec.BOUNDS['intent_bytes'])
    need(sum(row['event'] == 'http_request' for row in sdk) <= spec.BOUNDS['http_posts'], 'http-post-budget')
    planned, calls, measured = base.client(directory, config, sdk, intents, contract)
    seed_ack(planned, calls)
    committed, cancelled, final_rows = base.settlement(planned, calls)
    events = load('events.jsonl', spec.BOUNDS['events_rows'], spec.BOUNDS['events_bytes'])
    stage_deadlines(events, contract)
    started = one([row for row in events if row['event'] == 'service_started'], 'owned-service')
    stopped = one([row for row in events if row['event'] == 'service_stopped'], 'owned-service')
    launched = one([row for row in events if row['event'] == 'service_start_requested'], 'owned-service-config')
    cell_started = one([row for row in events if row['event'] == 'cell_started'], 'cell-start')
    need(launched['empty_cache'] is True and launched['group_commit'] is enabled, 'fresh-cell-cache')
    same(config['cache_directory'], str(Path(cell_started['private_directory']) / 'cache'), 'cell-cache-directory')
    need(launched['configuration_sha256'] == base.digest((directory / 'service-config.json').read_bytes()), 'observed-config-bytes')
    inputs = base.wire.parse((directory.parent / 'inputs.json').read_bytes())
    backend = one([row for row in events if row['event'] == 'backend_started'], 'owned-backend')
    need(backend['binary_sha256'] == inputs['tools']['weed']['sha256'], 'observed-backend-binary')
    need(started['identity'] == stopped['identity'] and stopped['status'] == 0 and stopped['cache_empty'], 'service-cleanup')
    for phase in ('seed', *contract.phases, 'verify'):
        begin = one([row for row in events if row['event'] == 'node_started' and row['phase'] == phase], 'owned-node')
        end = one([row for row in events if row['event'] == 'node_stopped' and row['phase'] == phase], 'owned-node')
        need(begin['identity'] == end['identity'] and end['status'] == 0, 'node-cleanup')
        need(begin['binary_sha256'] == inputs['tools']['node']['sha256'], 'observed-node-binary')
    diagnostic = diagnostic_cohort(directory, config, events,
        load('diagnostics.jsonl', spec.BOUNDS['diagnostic_gets'], spec.BOUNDS['diagnostic_ledger_bytes']), planned, calls)
    samples = load('resources.jsonl', spec.BOUNDS['samples'], spec.BOUNDS['sample_bytes'])
    envelope = load('envelope.jsonl', spec.BOUNDS['samples'], spec.BOUNDS['sample_bytes'])
    need(sum((directory / name).stat().st_size for name in ('resources.jsonl', 'envelope.jsonl'))
         <= spec.BOUNDS['sample_bytes'], 'resource-aggregate-byte-budget')
    need(samples and all(row['identity'] == started['identity'] and moment(started) < moment(row) < moment(stopped)
                        for row in samples), 'resource-identity')
    monitored = resource_envelope(directory, events, envelope, samples, inputs)
    s3 = load('s3.jsonl', spec.BOUNDS['trace_rows'], spec.BOUNDS['trace_bytes'])
    need(sum(row['event'] == 'request' for row in s3) <= spec.BOUNDS['s3_requests'], 's3-attempt-budget')
    s3_exchanges(s3)
    head_conditions(directory, s3)
    net = base.network(directory, s3, events, committed, cancelled, calls, final_rows, enabled, contract)
    geometry = geometry_and_cost(directory, s3, events, contract, committed)
    for phase, row in measured.items():
        row['s3'] = net['phases'].get(phase, {})
        row['settled_committed'] = sum(key in committed for key, item in planned.items()
                                       if item['phase'] == phase and item['operation'] == 'execute')
        row['settled_cancelled'] = sum(key in cancelled for key, item in planned.items()
                                       if item['phase'] == phase and item['operation'] == 'execute')
        need(row['settled_committed'] + row['settled_cancelled'] == row['offered_transactions'], 'settled-denominator')
        origin = int(one([event for event in sdk if event['event'] == 'phase_started' and event['phase'] == phase],
                         'phase-boundary')['origin_ns'])
        end = origin + contract.phases[phase]['duration_ms'] * 1000000
        row['original_ack_count'] = row['terminal_counts'].get('success', 0)
        row['original_ack_within_offer_window'] = sum(call['finish']['ok'] and int(call['finish']['sdk_terminal_ns']) < end
            for key, call in calls.items() if key in planned and planned[key]['phase'] == phase
            and planned[key]['operation'] == 'execute')
        for denominator, count in (('offered', row['offered_transactions']), ('original_ack', row['original_ack_count'])):
            row['cost_per_' + denominator] = {key: row['s3'][key] / count if count else None
                for key in ('requests', 'request_body_bytes', 'response_body_bytes')}
    need(sum(path.stat().st_size for path in (directory / 'raw').iterdir()) <= spec.BOUNDS['raw_bytes'], 'raw-total-budget')
    return {'group_commit': enabled, 'rate': contract.rate, 'measurements': measured,
            'lifecycle': diagnostic, 'geometry_and_cost': geometry, 'resources': monitored,
            's3_total': net, 'originals_verified': len(committed) + len(cancelled) - 1,
            'committed_rows': len(final_rows), 'binary': started['binary']}
