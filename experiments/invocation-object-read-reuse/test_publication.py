"""Original-shaped synthetic relay rows exercise the independent I/O audit.

These tests run no service and do not claim an actual S3 trace. Full actual
verification additionally applies all original HTTP, frame, HEAD, closure and
resource checks before reaching these read-preservation checks.
"""
from copy import deepcopy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

import oracle
import controls
import spec
import stages
from test_stages import empty


class Relay:
    def __init__(self, directory):
        self.directory, self.rows, self.clock, self.serial = directory, [], 10, 0
        (directory / 'raw').mkdir()

    def raw(self, body):
        digest = hashlib.sha256(body).hexdigest()
        (self.directory / 'raw' / digest).write_bytes(body)
        return {'file': 'raw/' + digest, 'bytes': len(body), 'sha256': digest}

    def exchange(self, method, path, request=b'', response=b'', status=200):
        self.serial += 1
        self.rows.append({'event': 'request', 'phase': 'load', 'request_serial': self.serial,
                          'monotonic_ns': self.clock, 'method': method, 'path': path,
                          'request': self.raw(request)})
        self.clock += 1
        self.rows.append({'event': 'response', 'phase': 'load', 'request_serial': self.serial,
                          'monotonic_ns': self.clock, 'status': status, 'response': self.raw(response)})
        self.clock += 1
        return self.serial


def publications(directory):
    relay = Relay(directory)
    ids = []
    for index in (1, 2):
        manifest = hashlib.sha256(bytes([index])).hexdigest()
        data = hashlib.sha256(bytes([index + 100])).hexdigest()
        relay.exchange('GET', oracle.base.HEAD, response=b'authority snapshot')
        relay.exchange('GET', oracle.base.PREFIX + data, response=b'prior hash-valid bytes')
        put = relay.exchange('PUT', oracle.base.PREFIX + data, request=b'data object')
        readback = relay.exchange('GET', oracle.base.PREFIX + data, response=b'data object')
        relay.exchange('PUT', oracle.base.PREFIX + manifest, request=b'manifest object')
        relay.exchange('GET', oracle.base.PREFIX + manifest, response=b'manifest object')
        final = relay.exchange('GET', oracle.base.PREFIX + manifest, response=b'manifest object')
        head = relay.exchange('PUT', oracle.base.HEAD, request=json.dumps({'data_root': manifest}).encode())
        relay.exchange('GET', oracle.base.HEAD, response=b'status snapshot')
        ids.append({'put': put, 'readback': readback, 'final': final, 'head': head})
    return relay, ids


class PublicationTests(unittest.TestCase):
    def test_original_put_readback_and_later_manifest_get_are_distinct(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            relay, _ = publications(directory)
            self.assertEqual(oracle.publication_reads(directory, relay.rows),
                {'immutable_puts': 4, 'distinct_exact_readbacks': 4, 'independent_final_manifest_gets': 2})

    def test_deleted_exact_readback_cannot_use_an_unrelated_following_get(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            relay, ids = publications(directory)
            changed = [row for row in relay.rows if row['request_serial'] != ids[0]['readback']]
            with self.assertRaisesRegex(oracle.Rejected, 'read-reuse-exact-readback'):
                oracle.publication_reads(directory, changed)

    def test_readback_original_bytes_must_equal_original_put_body(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            relay, ids = publications(directory)
            changed = deepcopy(relay.rows)
            next(row for row in changed if row['event'] == 'response'
                 and row['request_serial'] == ids[0]['readback'])['response'] = relay.raw(b'other body')
            with self.assertRaisesRegex(oracle.Rejected, 'read-reuse-exact-readback'):
                oracle.publication_reads(directory, changed)

    def test_deleted_final_manifest_cannot_be_replaced_by_its_put_readback(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            relay, ids = publications(directory)
            changed = [row for row in relay.rows if row['request_serial'] != ids[0]['final']]
            with self.assertRaisesRegex(oracle.Rejected, 'read-reuse-final-manifest'):
                oracle.publication_reads(directory, changed)

    def test_manifest_get_after_head_ack_is_not_prepublication_verification(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            relay, ids = publications(directory)
            changed = deepcopy(relay.rows)
            head_end = next(row['monotonic_ns'] for row in changed if row['event'] == 'response'
                            and row['request_serial'] == ids[0]['head'])
            for row in changed:
                if row['request_serial'] == ids[0]['final']:
                    row['monotonic_ns'] = head_end + (1 if row['event'] == 'request' else 2)
            with self.assertRaisesRegex(oracle.Rejected, 'read-reuse-final-manifest'):
                oracle.publication_reads(directory, changed)

    def test_unsuccessful_get_cannot_count_as_manifest_verification(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            relay, ids = publications(directory)
            next(row for row in relay.rows if row['event'] == 'response'
                 and row['request_serial'] == ids[0]['final'])['status'] = 503
            with self.assertRaisesRegex(oracle.Rejected, 'read-reuse-final-manifest'):
                oracle.publication_reads(directory, relay.rows)

    def test_no_load_publication_is_not_fabricated_from_other_phases(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            relay, _ = publications(directory)
            for row in relay.rows:
                row['phase'] = 'seed'
            self.assertEqual(oracle.publication_reads(directory, relay.rows),
                {'immutable_puts': 0, 'distinct_exact_readbacks': 0, 'independent_final_manifest_gets': 0})

    def test_zero_ack_load_uses_the_original_seed_for_publication_controls_only(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            relay, ids = publications(directory)
            self.assertEqual(controls.publication_source(relay.rows), 'load')
            for row in relay.rows:
                row['phase'] = 'seed_rows'
            self.assertEqual(controls.publication_source(relay.rows), 'seed_rows')
            self.assertEqual(oracle.publication_reads(directory, relay.rows)['immutable_puts'], 0)
            self.assertEqual(oracle.publication_reads(directory, relay.rows, 'seed_rows')['immutable_puts'], 4)
            changed = [row for row in relay.rows if row['request_serial'] != ids[0]['final']]
            with self.assertRaisesRegex(oracle.Rejected, 'read-reuse-final-manifest'):
                oracle.publication_reads(directory, changed, 'seed_rows')
        with self.assertRaisesRegex(oracle.Rejected, 'read-reuse-publication-positive-source'):
            controls.publication_source([])

    def test_both_ack_and_create_only_conflict_still_require_exact_readback(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            relay, ids = publications(directory)
            next(row for row in relay.rows if row['event'] == 'response'
                 and row['request_serial'] == ids[0]['put'])['status'] = 412
            self.assertEqual(oracle.publication_reads(directory, relay.rows)['distinct_exact_readbacks'], 4)


def leaf_fixture():
    delta = stages.parse(empty())
    counts = {'object_read': 3, 'immutable_put': 1, 'immutable_readback': 1, 'head_cas': 1, 'native_sql': 1}
    for label, count in counts.items():
        delta['single_execute']['stages'][label]['calls'] = count
    requests = []
    for method, path in [('PUT', oracle.base.PREFIX + 'a' * 64), ('PUT', oracle.base.HEAD),
                         *[('GET', oracle.base.HEAD)] * 5]:
        requests.append({'event': 'request', 'phase': 'load', 'method': method, 'path': path})
    planned = {name: {'phase': 'load', 'operation': operation}
               for name, operation in (('sql', 'execute'), ('status', 'status'))}
    calls = {name: {'finish': {'ok': True}, 'rejection': None} for name in planned}
    return delta, requests, planned, calls


class LeafDenominatorTests(unittest.TestCase):
    def test_actual_gets_bind_execute_leaves_plus_one_fresh_head_per_status_ack(self):
        value = oracle.leaves(*leaf_fixture())
        self.assertEqual(value['actual_gets'], 5)
        self.assertEqual(value['observed_execute_gets'], 4)
        self.assertEqual(value['accepted_status_head_gets'], 1)

    def test_hidden_extra_get_is_not_a_cache_hit_or_control_request(self):
        args = leaf_fixture()
        args[1].append(deepcopy(args[1][-1]))
        with self.assertRaisesRegex(oracle.Rejected, 'read-reuse-wire-get-denominator'):
            oracle.leaves(*args)

    def test_overstated_object_read_stage_cannot_hide_a_missing_wire_get(self):
        args = leaf_fixture()
        args[0]['single_execute']['stages']['object_read']['calls'] += 1
        with self.assertRaisesRegex(oracle.Rejected, 'read-reuse-wire-get-denominator'):
            oracle.leaves(*args)

    def test_known_intake_rejection_adds_neither_sql_nor_status_get(self):
        args = leaf_fixture()
        args[2]['status_rejected'] = {'phase': 'load', 'operation': 'status'}
        args[3]['status_rejected'] = {'finish': {'ok': False}, 'rejection': {'reason': 'intake_control_full'}}
        args[2]['sql_rejected'] = {'phase': 'load', 'operation': 'execute'}
        args[3]['sql_rejected'] = {'finish': {'ok': False}, 'rejection': {'reason': 'intake_data_full'}}
        self.assertEqual(oracle.leaves(*args)['actual_gets'], 5)

    def test_other_control_error_does_not_supply_an_assumed_get_denominator(self):
        for rejection in (None, {'reason': 'store_unknown'}, {'reason': 'intake_data_full'}):
            args = leaf_fixture()
            args[3]['status'] = {'finish': {'ok': False}, 'rejection': rejection}
            with self.assertRaisesRegex(oracle.Rejected, 'read-reuse-control-denominator-unresolved'):
                oracle.leaves(*args)


if __name__ == '__main__':
    unittest.main()
