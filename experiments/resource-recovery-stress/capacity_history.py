"""Streaming independent capacity network reader with a bounded active set."""
from __future__ import annotations

from collections import defaultdict
import re

import spec
from audit_common import equal, parse, require


HEAD = '/scap-test/scap-object/v1/177/188/199/head'
PREFIX = '/scap-test/scap-object/v1/177/188/199/inc/1/gen/1/storage/1/objects/'
EVENTS = ('object_request', 'object_forwarded', 'object_response', 'object_response_delivered')
COMMON = ('request_serial', 'phase', 'method', 'path', 'request_bytes', 'request_sha256', 'if_match', 'if_none_match')


def scan(path, result_keys):
    require(path.is_file() and not path.is_symlink() and path.stat().st_size <= spec.BOUNDS['capacity_history_bytes'],
            'capacity-original-network', 'original capacity history file missing/over fixed bound')
    active, serials, seen, observed = {}, set(), 0, []
    selected = {event: {} for event in EVENTS}
    cold_keys, phases, fresh_heads = set(), defaultdict(lambda: defaultdict(int)), {}
    with path.open('rb') as stream:
        for raw in stream:
            seen += 1
            require(seen <= spec.BOUNDS['capacity_history_rows'] and len(raw) <= spec.BOUNDS['trace_bytes']
                    and raw.endswith(b'\n'), 'capacity-original-network', 'original line/row bound or truncation')
            row = parse(raw)
            require(type(row['monotonic_ns']) is int and row['monotonic_ns'] > 0,
                    'capacity-original-network', 'original timestamp invalid')
            kind = row['event']
            if kind not in EVENTS:
                observed.append(row)
                continue
            current = row['request_serial']
            path_name = row['path']
            require(path_name == HEAD or path_name.startswith(PREFIX)
                    and re.fullmatch('[0-9a-f]{64}', path_name[len(PREFIX):]) is not None,
                    'capacity-original-network', 'original physical namespace changed')
            if kind == 'object_request':
                require(type(current) is int and current > 0 and current not in serials
                        and len(active) < spec.BOUNDS['capacity_open_requests'],
                        'capacity-original-network', 'missing request or excess original concurrency')
                serials.add(current)
                require(row['method'] in ('GET', 'PUT'), 'capacity-original-network', 'unplanned object operation')
                if row['method'] == 'PUT':
                    if path_name != HEAD:
                        require(row['if_none_match'] == '*' and row['if_match'] is None
                                and row['request_sha256'] == path_name[len(PREFIX):],
                                'capacity-original-network', 'immutable original condition/body differs')
                    else:
                        require((row['if_none_match'] == '*') != bool(row['if_match']),
                                'capacity-original-network', 'original HEAD condition changed')
                        if row['if_match'] is not None:
                            require(fresh_heads.get(path_name) == row['if_match'],
                                    'capacity-original-network', 'original HEAD ETag not from fresh exact GET')
                else:
                    require(row['request_bytes'] == 0 and row['if_match'] is None and row['if_none_match'] is None,
                            'capacity-original-network', 'GET conditions/body changed')
                active[current] = {'request': row, 'forwarded': None, 'response': None}
                phases[row['phase']]['requests'] += 1
                phases[row['phase']]['get_requests' if row['method'] == 'GET' else 'put_requests'] += 1
                phases[row['phase']]['put_bytes'] += row['request_bytes'] if row['method'] == 'PUT' else 0
            else:
                require(current in active, 'capacity-original-network', 'orphan/duplicated original response event')
                state = active[current]
                first = state['request']
                for field in COMMON:
                    equal(row[field], first[field], 'capacity-original-network', 'original request/response identity changed')
                require(row['monotonic_ns'] >= first['monotonic_ns'], 'capacity-original-network', 'original S3 response chronology')
                if kind == 'object_forwarded':
                    require(state['forwarded'] is None and state['response'] is None,
                            'capacity-original-network', 'duplicate/late original forward')
                    state['forwarded'] = row
                elif kind == 'object_response':
                    require(state['forwarded'] is not None and state['response'] is None
                            and row['response_origin'] == 'backend',
                            'capacity-original-network', 'missing/duplicate actual upstream response')
                    state['response'] = row
                    require(row['monotonic_ns'] >= state['forwarded']['monotonic_ns'],
                            'capacity-original-network', 'upstream response before original forward')
                    if row['method'] == 'GET':
                        phases[row['phase']]['get_bytes'] += row['response_bytes']
                        if row['status'] == 200 and path_name != HEAD:
                            require(row['response_sha256'] == path_name[len(PREFIX):],
                                    'capacity-original-network', 'immutable GET body digest differs from key')
                        if row['status'] == 200 and path_name == HEAD:
                            fresh_heads[path_name] = row['etag']
                        if row['status'] == 200 and row['phase'] == 'cold_recovery':
                            cold_keys.add(path_name)
                    if row['suppressed']:
                        require(row['status'] == 200 and row['method'] == 'PUT' and path_name == HEAD
                                and row['phase'] == 'lost_head_result',
                                'original-unknown', 'wrong original suppressed response boundary')
                        active.pop(current)
                else:
                    response = state['response']
                    require(response is not None and not response['suppressed']
                            and row['monotonic_ns'] >= response['monotonic_ns'],
                            'capacity-original-network', 'unexpected delivered original response')
                    for field in ('status', 'response_bytes', 'response_sha256', 'etag'):
                        equal(row[field], response[field], 'capacity-original-network', 'downstream response changed')
                    active.pop(current)
            if path_name == HEAD or path_name in result_keys:
                require(current not in selected[kind], 'capacity-original-network', 'duplicate selected original event')
                selected[kind][current] = row
    require(serials and len(serials) == max(serials) and min(serials) == 1,
            'capacity-original-network', 'original S3 serial denominator has a gap')
    require(len(active) == 1, 'capacity-fresh-head', 'only the fixed hot HEAD blackhole may lack a response')
    blackhole = next(iter(active.values()))
    request = blackhole['request']
    require(request['phase'] == 'hot_cache_head_blackhole' and request['path'] == HEAD
            and request['method'] == 'GET' and blackhole['forwarded'] is blackhole['response'] is None,
            'capacity-fresh-head', 'unexplained original incomplete S3 request')
    return observed, {'requests': len(serials), 'rows': seen, 'selected': selected,
                      'cold_keys': cold_keys, 'phases': {name: dict(values) for name, values in phases.items()}}
