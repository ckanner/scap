"""Byte binding and fixed request budgets, with explicit synthetic HTTP rows."""
from copy import deepcopy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

import oracle
import spec
from test_stages import empty


def capture(directory, enabled):
    contract = spec.CONTRACTS[12, enabled]
    config = spec.configuration('127.0.0.1:30111', '/tmp/private', 'http://127.0.0.1:30112',
                                'a' * 64, True, contract, 'b' * 64)
    body = json.dumps(empty()).encode()
    digest = hashlib.sha256(body).hexdigest()
    (directory / 'raw').mkdir()
    (directory / 'raw' / digest).write_bytes(body)
    description = {'file': 'raw/' + digest, 'bytes': len(body), 'sha256': digest}
    events, rows, lifecycle_rows = [], [], []
    for attempt, boundary, start, following in ((1, 'baseline', 100, 'load'), (2, 'end', 300, 'verify')):
        lifecycle_rows.append({'attempt': attempt, 'response_ns': start})
        rows.append({'event': 'invocation_response', 'attempt': attempt, 'boundary': boundary,
            'status': 200, 'content_type': 'application/json',
            'request': {'method': 'GET', 'url': 'http://' + config['listen'] + '/diagnostics/invocation',
                        'token_sha256': 'b' * 64},
            'request_ns': start + 2, 'response_ns': start + 3, 'response': description})
        events.extend(({'event': 'diagnostic_boundary', 'attempt': attempt, 'boundary': boundary, 'monotonic_ns': start + 1},
            {'event': 'invocation_boundary', 'attempt': attempt, 'boundary': boundary, 'monotonic_ns': start + 4,
             'response': description, 'response_ns': start + 3},
            {'event': 'phase_started', 'phase': following, 'monotonic_ns': start + 100}))
    return [directory, config, contract, events, rows, lifecycle_rows, [], []]


class BoundaryTests(unittest.TestCase):
    def test_exact_two_calls_in_both_arms(self):
        for enabled in (False, True):
            with tempfile.TemporaryDirectory() as temporary:
                arguments = capture(Path(temporary), enabled)
                values, report = oracle.snapshots(*arguments)
                self.assertEqual(report['get_attempts'], 2)
                self.assertEqual(set(values), {'baseline', 'end'})
                self.assertEqual([row['status'] for row in report['requests']], [200] * 2)

    def test_extra_access_is_not_a_silent_poll(self):
        with tempfile.TemporaryDirectory() as temporary:
            arguments = capture(Path(temporary), True)
            arguments[4].append(deepcopy(arguments[4][-1]))
            with self.assertRaisesRegex(oracle.Rejected, 'invocation-get-denominator'):
                oracle.snapshots(*arguments)

    def test_changed_sha_cannot_read_another_body(self):
        with tempfile.TemporaryDirectory() as temporary:
            arguments = capture(Path(temporary), True)
            arguments[4][0]['response']['sha256'] = '0' * 64
            with self.assertRaisesRegex(oracle.Rejected, 'raw-path'):
                oracle.snapshots(*arguments)

    def test_missing_observation_rejected_in_both_reuse_arms(self):
        for enabled in (False, True):
            with tempfile.TemporaryDirectory() as temporary:
                arguments = capture(Path(temporary), enabled)
                arguments[4][0]['status'] = 404
                with self.assertRaisesRegex(oracle.Rejected, 'invocation-endpoint-status'):
                    oracle.snapshots(*arguments)

    def test_boundary_stays_after_original_quiescent_selection(self):
        with tempfile.TemporaryDirectory() as temporary:
            arguments = capture(Path(temporary), True)
            arguments[4][0]['request_ns'] = 100
            with self.assertRaisesRegex(oracle.Rejected, 'invocation-boundary-window'):
                oracle.snapshots(*arguments)

    def test_diagnostic_has_no_hidden_s3_access(self):
        for timestamp in (102, 103):
            with tempfile.TemporaryDirectory() as temporary:
                arguments = capture(Path(temporary), True)
                arguments[6].append({'event': 'request', 'monotonic_ns': timestamp})
                with self.assertRaisesRegex(oracle.Rejected, 'invocation-diagnostic-s3-isolation'):
                    oracle.snapshots(*arguments)

    def test_business_post_during_diagnostic_is_rejected_in_both_reuse_arms(self):
        for enabled in (False, True):
            with tempfile.TemporaryDirectory() as temporary:
                arguments = capture(Path(temporary), enabled)
                arguments[7].append({'event': 'http_request', 'method': 'POST', 'monotonic_ns': 102})
                with self.assertRaisesRegex(oracle.Rejected, 'invocation-diagnostic-business-isolation'):
                    oracle.snapshots(*arguments)

    def test_an_already_finished_original_post_before_the_gap_is_allowed(self):
        with tempfile.TemporaryDirectory() as temporary:
            arguments = capture(Path(temporary), True)
            arguments[7].append({'event': 'http_request', 'method': 'POST', 'monotonic_ns': 99})
            self.assertEqual(oracle.snapshots(*arguments)[1]['get_attempts'], 2)


if __name__ == '__main__':
    unittest.main()
