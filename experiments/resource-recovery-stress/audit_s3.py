"""Independent original S3 object/condition/gate and immutable closure evidence."""
from __future__ import annotations

from collections import defaultdict
import re

import spec
from audit_common import (data_prefix, descriptor, equal, head_path, lines, moment,
                          object_frame, only, parse, require, sha)


def audit(directory):
    rows = lines(directory / 's3.jsonl')
    require([row['serial'] for row in rows] == list(range(1, len(rows) + 1)),
            'original-s3-denominator', 'missing original proxy event')
    require(not any(row['event'] == 'proxy_failure' for row in rows),
            'original-s3-denominator', 'original proxy capture failed')
    indexed = {kind: {} for kind in ('request', 'forwarded', 'response', 'delivered', 'discarded')}
    for row in rows:
        if row['event'] in indexed:
            group, serial = indexed[row['event']], row['request_serial']
            require(serial not in group, 'original-s3-denominator', 'duplicate original S3 event')
            group[serial] = row
    requests = indexed['request']
    require(sorted(requests) == list(range(1, len(requests) + 1))
            and 0 < len(requests) <= spec.BOUNDS['s3_requests'], 'original-s3-denominator', 'original S3 request denominator')
    for group in indexed.values():
        require(set(group) <= set(requests), 'original-s3-denominator', 'orphan original S3 event')
    objects = {}
    heads = []
    for serial, request in requests.items():
        method, path = request['method'], request['path']
        require(method in ('GET', 'PUT') and (path.startswith('/scap-test/scap-object/') or
                re.fullmatch(r'/scap-test/scap-worker/v1/instances/[1-9][0-9]*', path) is not None),
                'original-s3-denominator', 'unplanned S3 method/namespace')
        body = descriptor(directory, request['request'])
        require(request['signed'] is True and request['content_sha256'] == sha(body),
                'original-s3-denominator', 'unsigned or changed original request body')
        if method == 'GET':
            require(not body and request['if_match'] is None and request['if_none_match'] is None,
                    'original-s3-condition', 'GET changed original conditions')
        else:
            require((request['if_none_match'] == '*') != (request['if_match'] is not None),
                    'original-s3-condition', 'PUT requires exactly one original condition')
        response = indexed['response'].get(serial)
        forwarded = indexed['forwarded'].get(serial)
        delivered = indexed['delivered'].get(serial)
        discarded = indexed['discarded'].get(serial)
        for observed in (forwarded, response, delivered, discarded):
            if observed:
                for key in ('request_serial', 'phase', 'method', 'path', 'request', 'if_match', 'if_none_match',
                            'content_sha256', 'signed'):
                    equal(observed[key], request[key], 'original-s3-denominator', 'proxy changed original request')
                require(moment(observed) >= moment(request), 'original-s3-denominator', 'S3 original chronology')
        if response is None:
            require(forwarded is None and delivered is None and discarded is not None,
                    'original-s3-denominator', 'missing unexplained original backend response')
            continue
        require(forwarded is not None and moment(forwarded) <= moment(response),
                'original-s3-denominator', 'actual response without forward')
        raw = descriptor(directory, response['response'])
        require(delivered is not None or discarded is not None,
                'original-slow-response', 'actual S3 response lost without explicit cut')
        if delivered:
            for key in ('status', 'etag', 'response'):
                equal(delivered[key], response[key], 'original-s3-denominator', 'delivered S3 response changed')
            require(moment(delivered) >= moment(response), 'original-s3-denominator', 'delivery precedes upstream')
        if response['status'] == 200 and '/storage/' in path and '/objects/' in path:
            original = body if method == 'PUT' else raw
            require(re.fullmatch('[0-9a-f]{64}', path.rsplit('/', 1)[-1]) is not None
                    and sha(original) == path.rsplit('/', 1)[-1], 'original-object', 'immutable key/body hash differs')
            if method == 'PUT':
                require(request['if_none_match'] == '*' and request['if_match'] is None,
                        'original-s3-condition', 'immutable PUT was not Absent')
            meta, payload = object_frame(original)
            if path in objects:
                require(objects[path]['sha256'] == sha(original), 'original-object', 'immutable object changed')
            objects[path] = {'meta': meta, 'payload_bytes': len(payload), 'sha256': sha(original),
                              'raw': request['request'] if method == 'PUT' else response['response']}
        if path.endswith('/head') and response['status'] == 200:
            value = parse(body if method == 'PUT' else raw)
            require(head_path(value['scope']) == path, 'original-head', 'HEAD body bound to wrong physical slot')
            heads.append((request, response, value))
            if method == 'PUT' and request['if_match'] is not None:
                previous = [r for r in indexed['response'].values() if r['method'] == 'GET' and r['path'] == path
                            and r['status'] == 200 and moment(r) < moment(request)]
                require(previous and max(previous, key=moment)['etag'] == request['if_match'],
                        'original-head', 'candidate did not retain the original fresh GET ETag')
    gates = {}
    for armed in [row for row in rows if row['event'] == 'gate_armed']:
        name = armed['gate']
        require(name not in gates, 'original-gate', 'reused original gate')
        arrived = only([row for row in rows if row['event'] == 'gate_arrived' and row['gate'] == name],
                       'original-gate', 'gate did not observe one actual original request')
        resolved = only([row for row in rows if row['event'] in ('gate_released', 'gate_discarded') and row['gate'] == name],
                        'original-gate', 'gate must resolve exactly once')
        require(armed['hold_ms'] == spec.DEADLINES['gate_hold_ms'] and armed['cut'] == arrived['cut'] == resolved['cut']
                and armed['method'] == arrived['method'] and armed['path'] == arrived['path']
                and arrived['request_serial'] == resolved['request_serial']
                and moment(armed) < moment(arrived) < moment(resolved)
                and moment(resolved) - moment(arrived) <= spec.DEADLINES['gate_hold_ms'] * 1_000_000,
                'original-gate', 'original transport cut/deadline changed')
        serial = arrived['request_serial']
        require(requests[serial]['method'] == armed['method'] and requests[serial]['path'] == armed['path'],
                'original-gate', 'unrelated request hit fault gate')
        if resolved['event'] == 'gate_discarded':
            require(serial in indexed['discarded'] and serial not in indexed['delivered'],
                    'original-head-fault-cut', 'discarded candidate response was delivered')
            if armed['cut'] == 'before_forward':
                require(serial not in indexed['forwarded'] and serial not in indexed['response'],
                        'original-head-fault-cut', 'discarded original HEAD was forwarded')
        else:
            require(serial not in indexed['discarded'] and serial in indexed['delivered'],
                    'original-gate', 'released original gate did not deliver')
        if armed['cut'] == 'after_response':
            require(indexed['response'][serial]['status'] == 200
                    and moment(indexed['response'][serial]) < moment(arrived),
                    'original-head-fault-cut', 'cut did not follow actual upstream 200')
        gates[name] = {'armed': armed, 'arrived': arrived, 'resolved': resolved}
    return {'rows': rows, **indexed, 'objects': objects, 'heads': heads, 'gates': gates}


def in_call(call, row):
    return moment(call['request']) <= moment(row) <= moment(call['terminal'])


def requests_in(call, network):
    return [row for row in network['request'].values() if in_call(call, row)]


def data_gets(call, scope, network):
    return [row for row in requests_in(call, network) if row['method'] == 'GET'
            and row['path'].startswith(data_prefix(scope))]


def publication(directory, original, ack, call, network, wire):
    receipt = ack['receipt']
    publications = [(request, response, body) for request, response, body in network['heads']
                    if request['method'] == 'PUT' and request['path'] == head_path(receipt['scope'])
                    and in_call(call, request)]
    request, response, head = only(publications, 'original-publication', 'original SQL requires exactly one actual HEAD publication')
    require(str(head['sequence']) == receipt['sequence'] and head['data_root'] == receipt['data_root'],
            'original-publication', 'original receipt not bound to actual HEAD')
    path = data_prefix(receipt['scope']) + str(head['storage']['active_generation']) + '/objects/' + receipt['result_hash']
    candidates = [row for row in network['response'].values() if row['method'] == 'GET' and row['path'] == path
                  and row['status'] == 200 and moment(call['request']) < moment(row) < moment(request)]
    require(candidates, 'original-publication', 'original Result must have exact pre-HEAD readback')
    readback = min(candidates, key=moment)
    body = descriptor(directory, readback['response'])
    meta, payload = object_frame(body)
    require(payload == descriptor(directory, ack['encoded_result']) and sha(body) == receipt['result_hash'],
            'original-random-result', 'retained actual Result differs from complete original bytes')
    equal(meta['payload']['value']['request'], {key: (int(value) if key != 'fingerprint' else value)
          for key, value in original['request'].items()}, 'original-identity', 'Result object changed original identity')
    return request, response, head
