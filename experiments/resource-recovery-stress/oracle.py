#!/usr/bin/env python3
"""Read-only audit of the complete fixed actual contract; synthetic is not PASS."""
from __future__ import annotations

import argparse
from collections import Counter
import json
from pathlib import Path
import sys

import spec
import audit_capacity
import audit_kernel
import audit_matrix
import audit_s3
import audit_sdk
from audit_common import (ROOT, Rejected, digest, equal, inventory, lines, moment,
                          only, read, readers, require, source_provenance)


def backend_processes(events, build_audit):
    first = only([row for row in events if row['event'] == 'backend_started'],
                 'owned-process-exit', 'original authenticated backend start missing')
    final = only([row for row in events if row['event'] == 'backend_stopped'],
                 'owned-process-exit', 'original authenticated backend exit missing')
    require(len(first['processes']) == len(final['processes']) == 4
            and {row['role'] for row in first['processes']} == {'master', 'volume', 'filer', 's3'},
            'owned-process-exit', 'backend denominator changed')
    children = build_audit.OwnedChildren()
    for start in first['processes']:
        end = only([row for row in final['processes'] if row['role'] == start['role']],
                   'owned-process-exit', 'original backend role exit omitted')
        audit_capacity.finish_child(children, start, end, moment(final))
    probe = only([row for row in events if row['event'] == 'probe_spawned'], 'owned-process-exit', 'real Node SDK process missing')
    end = only([row for row in events if row['event'] == 'probe_reaped'], 'owned-process-exit', 'real Node SDK process survived')
    require(probe['pid'] == end['pid'] and end['exit_code'] == 0 and moment(probe) < moment(end),
            'owned-process-exit', 'original Node process not reaped successfully')
    return {'backend_incarnations': 4, 'node_incarnations': 1}


def audit(directory):
    return _audit(directory, None)


def audit_counterfactual(directory, context):
    from audit_context import Context
    require(isinstance(context, Context), 'counterfactual-context', 'full original baseline context required')
    result = _audit(directory, context)
    result['status'] = 'COUNTERFACTUAL_ACCEPTED_NOT_ACTUAL'
    return result


def _audit(directory, context):
    require(not sys.flags.optimize, 'audit-runtime', 'validation requires assertions enabled')
    directory = Path(directory).resolve()
    run = read(directory / 'run.json')
    source = source_provenance(directory, run)
    observe_inventory = inventory if context is None else context.inventory_without_rescanning_image
    before = observe_inventory(directory)
    wire, build_audit = readers()
    try:
        if run['profile'].startswith('capacity-'):
            report = audit_capacity.audit(directory, run, build_audit, context)
        else:
            events = lines(directory / 'events.jsonl')
            require([row['serial'] for row in events] == list(range(1, len(events)+1)),
                    'original-call-denominator', 'controller original sequence gap')
            build = build_audit.receipt(directory / 'build', profile='service',
                                        require_artifacts=True, source_root=ROOT)
            receipt = read(directory / 'build/build-receipt.json')
            require(receipt['source_commit'] == run['commit'], 'binary-provenance', 'actual build not current frozen source')
            require(run['tools']['server'] == build['binary'], 'binary-provenance', 'formal daemon binary changed')
            daemons = audit_kernel.audit(directory, events, build['binary'])
            processes = backend_processes(events, build_audit)
            network = audit_s3.audit(directory)
            claims = [row for row in network['request'].values() if row['path'].startswith('/scap-test/scap-worker/v1/instances/')]
            require(len(claims) == len(daemons)*2, 'worker-identity', 'each original worker must claim and exact-readback once')
            for daemon in daemons.values():
                worker = daemon['config']['worker_instance']
                path = '/scap-test/scap-worker/v1/instances/' + worker
                claim = only([row for row in claims if row['path'] == path and row['method'] == 'PUT'],
                             'worker-identity', 'permanent original worker claim missing')
                readback = only([row for row in claims if row['path'] == path and row['method'] == 'GET'],
                                'worker-identity', 'permanent original worker readback missing')
                from audit_common import descriptor
                expected = b'SCAP-WORKER-INSTANCE-v1\0' + int(worker).to_bytes(8, 'big')
                claim_result, read_result = network['response'][claim['request_serial']], network['response'][readback['request_serial']]
                require(claim['if_none_match'] == '*' and claim['if_match'] is None
                        and claim_result['status'] == read_result['status'] == 200
                        and claim_result['etag'] == read_result['etag']
                        and descriptor(directory, claim['request']) == descriptor(directory, read_result['response']) == expected
                        and moment(claim_result) < moment(readback) < moment(read_result) < moment(daemon['ready']),
                        'worker-identity', 'original worker identity was reused, unverified or exposed before readback')
            data = audit_sdk.read_data(directory, events, wire)
            contract = audit_matrix.Contract(directory, data, network, daemons, events, wire)
            matrix = audit_matrix.permits(contract) if run['profile'] == 'permits-v1' else audit_matrix.faults(contract)
            require((directory / 'raw-budget').read_text().strip().isdigit(), 'original-format', 'raw budget record missing')
            raw_files = {name: value for name, value in before.items() if name.startswith('raw/')}
            total = sum(value['bytes'] for value in raw_files.values())
            require(total == int((directory / 'raw-budget').read_text()) <= spec.BOUNDS['raw_bytes'],
                    'original-format', 'original raw evidence byte accounting differs')
            require(all(name == 'raw/' + value['sha256'] for name, value in raw_files.items()),
                    'original-format', 'original raw content-addressed file changed')
            report = {'matrix': matrix, 'processes': {**processes, 'formal_daemon_incarnations': len(daemons)},
                      's3': {'original_requests': len(network['request']),
                             'status_counts': dict(Counter(str(row['status']) for row in network['response'].values())),
                             'request_body_bytes': sum(row['request']['bytes'] for row in network['request'].values()),
                             'response_body_bytes': sum(row['response']['bytes'] for row in network['response'].values())},
                      'resources': {name: {**{field: value[field] for field in ('samples', 'rss_samples', 'terminal_unavailable_samples',
                                            'maximum_sample_gap_ns', 'rss_sampled_max_bytes', 'vmhwm_observed_max_bytes',
                                            'fd_sampled_max', 'thread_sampled_max')},
                                           'observer': 'original_preexec_proc_directory_fd', 'peak': 'sampled_not_a_hard_peak'}
                                    for name, value in daemons.items()},
                      'raw_unique_bytes': total}
        duration = int(run['finished_monotonic_ns']) - int(run['started_monotonic_ns'])
        require(duration > 0, 'actual-qualified', 'actual run has no observed duration')
        return {'schema': 1, 'status': 'PASS_INDEPENDENT_RESOURCE_RECOVERY_ACTUAL',
                'profile': run['profile'], 'source': source, 'observations': report,
                'original_files_unchanged': True, 'aws_standard': 'NOT_RUN',
                'device_cold_cache': 'NOT_RUN', 'production_slo_passed': False,
                'unit_coverage_contribution': False,
                'limitations': {'mac_recomputation': 'NOT_CLAIMED_private_S3_credentials_not_read',
                                'sampled_RSS_is_hard_peak': False,
                                'full_10GiB_inside_daemon_fault_cgroup': 'NOT_CLAIMED_separate_profiles'}}
    finally:
        equal(observe_inventory(directory), before, 'original-unchanged', 'independent reader changed original evidence')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('evidence', type=Path)
    arguments = parser.parse_args()
    try:
        print(json.dumps(audit(arguments.evidence), sort_keys=True, indent=2))
    except Rejected as error:
        print(json.dumps({'status': 'REJECTED', 'guard': error.guard, 'detail': str(error)}, sort_keys=True))
        raise SystemExit(1)
