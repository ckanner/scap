"""Original-byte-shaped synthetic diagnostic captures; no server or S3 run."""
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

import fault_oracle
import fault_spec
import spec
from test_fault import synthetic_semantics


def invocation_wire(parsed):
    result = {'version': 1, 'valid': True, 'unit': 'nanoseconds',
              'histogram_upper_bounds_ns': [str(value) for value in spec.BUCKETS_NS], 'cohorts': []}
    for name in spec.COHORTS:
        source = parsed[name]
        value = {'cohort': name, **{key: str(number) for key, number in source.items() if key not in ('buckets', 'stages')},
                 'buckets': [str(number) for number in source['buckets']], 'stages': []}
        for label in spec.STAGES:
            stage = source['stages'][label]
            value['stages'].append({'stage': label, **{key: str(number) for key, number in stage.items() if key != 'buckets'},
                                    'buckets': [str(number) for number in stage['buckets']]})
        result['cohorts'].append(value)
    return result


def lifecycle_wire(name, parsed):
    single, grouped = (parsed['invocation'][label] for label in spec.COHORTS)
    invocations = parsed['lifecycle']['lanes']['data']['intervals']['invocation']['completed']
    restarted = name in ('fresh_restart', 'after_settlement')
    overflow = not restarted and fault_spec.BOUNDARIES.index(name) >= fault_spec.BOUNDARIES.index('queue_held')
    def distribution(count, unreached=0):
        return {'completed': str(count), 'censored': '0', 'not_reached': str(unreached), 'total_us': str(count * 5),
                'buckets': [str(count)] + ['0'] * 18}
    lanes = []
    for lane in spec.LANES:
        count = invocations + int(overflow) if lane == 'data' and not restarted else 0
        active = single['active'] + grouped['active'] * 4 + (4 if name == 'queue_held' else 0) if lane == 'data' else 0
        lanes.append({'lane': lane, 'acquired': str(count + active), 'released': str(count), 'active': str(active),
            'intervals': [{'interval': label, **distribution(count - int(overflow), int(overflow))}
                          if lane == 'data' and label == 'invocation' else {'interval': label, **distribution(count)}
                          for label in spec.INTERVALS]})
    attempts, complete = grouped['started'], grouped['returned']
    return {'version': 1, 'valid': True, 'unit': 'microseconds',
        'histogram_upper_bounds_us': [str(number) for number in spec.BUCKETS_US], 'lanes': lanes,
        'groups': {'attempts': str(attempts), 'active': str(grouped['active']), 'selected': str(attempts * 4),
                   'consumed': str(complete * 4), 'declined': '0', 'completed': str(complete), 'incomplete': '0',
                   'duration': distribution(complete), 'selected_sizes': ['0'] * 3 + [str(attempts)] + ['0'] * 60,
                   'consumed_sizes': ['0'] * 3 + [str(complete)] + ['0'] * 60}}


def captures(evidence):
    parsed, windows, holds, _ = synthetic_semantics()
    raw = evidence / 'raw'
    raw.mkdir()
    config = {}
    for offset, worker in enumerate(fault_spec.WORKERS):
        config[worker] = fault_spec.configuration(worker, 31000 + offset, '/tmp/unit-' + worker,
            'http://127.0.0.1:32000', 'a' * 64, 'b' * 64)
        (evidence / (worker + '-config.json')).write_text(json.dumps(config[worker]))
    primary_stop = windows['before_crash']['lifecycle']['response_ns'] + 1
    events = [{'event': 'service_ready', 'worker': 'primary', 'monotonic_ns': 1},
              {'event': 'service_stopped', 'worker': 'primary', 'monotonic_ns': primary_stop},
              {'event': 'service_ready', 'worker': 'restarted', 'monotonic_ns': primary_stop + 1},
              {'event': 'service_stopped', 'worker': 'restarted', 'monotonic_ns': 10000}]
    rows = []
    for name in fault_spec.BOUNDARIES:
        worker = 'restarted' if name in ('fresh_restart', 'after_settlement') else 'primary'
        for kind in ('invocation', 'lifecycle'):
            value = invocation_wire(parsed[name]['invocation']) if kind == 'invocation' else lifecycle_wire(name, parsed[name])
            body = json.dumps(value).encode()
            digest = hashlib.sha256(body).hexdigest()
            (raw / digest).write_bytes(body)
            description = {'file': 'raw/' + digest, 'bytes': len(body), 'sha256': digest}
            row = {'event': 'diagnostic_response', 'attempt': len(rows) + 1, 'boundary': name, 'worker': worker,
                'kind': kind, 'request_ns': windows[name][kind]['request_ns'], 'response_ns': windows[name][kind]['response_ns'],
                'request': {'method': 'GET', 'url': 'http://' + config[worker]['listen'] + '/diagnostics/' + kind,
                            'token_sha256': 'b' * 64}, 'response': description, 'content_type': 'application/json', 'status': 200}
            rows.append(row)
            events.append({'event': 'diagnostic_boundary', 'boundary': name, 'kind': kind, 'attempt': row['attempt'],
                           'response': description, 'response_ns': row['response_ns'], 'worker': worker,
                           'monotonic_ns': row['response_ns']})
    # Already-entered operations may have original requests outside the GET
    # interval; their existence does not falsely fail the isolation check.
    events.append({'event': 'http_request', 'method': 'POST', 'monotonic_ns': 500})
    history = [{'event': 'object_request', 'method': 'GET', 'monotonic_ns': 501}]
    return events, history, rows, holds


class DiagnosticIsolationTests(unittest.TestCase):
    def test_all_32_normal_byte_boundaries_accept_prior_original_requests(self):
        with tempfile.TemporaryDirectory() as temporary:
            evidence = Path(temporary)
            proof = fault_oracle.diagnostics(evidence, *captures(evidence))
            self.assertEqual(proof['get_attempts'], 32)
            self.assertEqual(proof['single_execute_returned'], 8)

    def test_each_endpoint_rejects_s3_get_with_unchanged_snapshot(self):
        for kind in ('invocation', 'lifecycle'):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as temporary:
                evidence = Path(temporary)
                events, history, rows, holds = captures(evidence)
                window = next(row for row in rows if row['kind'] == kind)
                history.append({'event': 'object_request', 'method': 'GET', 'monotonic_ns': window['request_ns']})
                with self.assertRaisesRegex(ValueError, 'diagnostic window issued S3 request'):
                    fault_oracle.diagnostics(evidence, events, history, rows, holds)

    def test_each_endpoint_rejects_new_original_post(self):
        for kind in ('invocation', 'lifecycle'):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as temporary:
                evidence = Path(temporary)
                events, history, rows, holds = captures(evidence)
                window = next(row for row in rows if row['kind'] == kind)
                events.append({'event': 'http_request', 'method': 'POST', 'monotonic_ns': window['response_ns']})
                with self.assertRaisesRegex(ValueError, 'diagnostic window issued business POST'):
                    fault_oracle.diagnostics(evidence, events, history, rows, holds)


if __name__ == '__main__':
    unittest.main()
