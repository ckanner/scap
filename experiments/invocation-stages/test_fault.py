"""Synthetic directed checker inputs, never counted as actual observations."""
from copy import deepcopy
from pathlib import Path
import tempfile
import unittest

import fault_controls
import fault_oracle
import fault_run
import fault_spec
import stages
from test_stages import empty


def synthetic_semantics():
    value = stages.parse(empty())
    parsed, windows, holds = {}, {}, {}
    regular = {'native_sql': 1, 'head_cas': 1, 'object_read': 1, 'immutable_put': 1, 'immutable_readback': 1}
    def add(cohort, leaves):
        root = value[cohort]
        root['started'] += 1
        root['returned'] += 1
        root['observed_ns'] += 100
        root['returned_ns'] += 100
        root['buckets'][0] += 1
        for label, calls in dict(other=1, **leaves).items():
            item = root['stages'][label]
            duration = 100 if label == 'other' else calls * 10
            exclusive = 100 - sum(leaves.values()) * 10 if label == 'other' else duration
            for key in ('calls', 'returned'):
                item[key] += calls
            item['reached_invocations'] += 1
            item['inclusive_ns'] += duration
            item['returned_inclusive_ns'] += duration
            item['exclusive_ns'] += exclusive
            item['buckets'][0] += calls
    def snapshot(name, active=None):
        invocation = deepcopy(value)
        if active:
            invocation[active]['started'] += 1
            invocation[active]['active'] += 1
        grouped = invocation['group_attempt']
        consumed = 4 * grouped['returned']
        lifecycle = {'groups': {'attempts': grouped['started'], 'consumed': consumed},
            'lanes': {'data': {'intervals': {'invocation': {'completed': invocation['single_execute']['returned'] + consumed + 1}}}}}
        parsed[name] = {'invocation': invocation, 'lifecycle': lifecycle}
        begin = 1000 + len(parsed) * 10
        windows[name] = {'invocation': {'request_ns': begin + 1, 'response_ns': begin + 2},
                         'lifecycle': {'request_ns': begin + 3, 'response_ns': begin + 4}}
    add('single_execute', regular)
    snapshot('seed_end')
    snapshot('head_held', 'single_execute')
    add('single_execute', regular)
    snapshot('head_end')
    snapshot('put_held', 'single_execute')
    add('single_execute', regular)
    snapshot('put_end')
    snapshot('readback_held', 'single_execute')
    add('single_execute', regular)
    snapshot('readback_end')
    add('single_execute', {'native_sql': 1, 'object_read': 1})
    snapshot('sql_error_end')
    snapshot('queue_held', 'single_execute')
    add('single_execute', regular)
    snapshot('group_head_held', 'group_attempt')
    add('group_attempt', dict(regular, native_sql=4))
    snapshot('group_end')
    add('single_execute', {'object_read': 1})
    snapshot('s3_error_end')
    add('single_execute', regular)
    snapshot('response_loss_end')
    snapshot('before_crash')
    value = stages.parse(empty())
    snapshot('fresh_restart')
    snapshot('after_settlement')
    for index, (gate, boundary) in enumerate((('head_put', 'head_held'), ('immutable_put', 'put_held'),
            ('immutable_readback', 'readback_held'), ('queue_gate', 'queue_held'), ('group_head', 'group_head_held')), 1):
        start = windows[boundary]['invocation']['request_ns'] - 1
        holds[gate] = {'held_ns': 5, 'entered_ns': start, 'released_ns': start + 5, 'request_serial': index}
    return parsed, windows, holds, {'invocation': 0, 'lifecycle': 0}


class FaultTests(unittest.TestCase):
    def test_fixed_semantics_allow_ordinary_errors_and_zero_restart(self):
        proof = fault_oracle.timing_semantics(*synthetic_semantics())
        self.assertEqual(proof['single_execute_returned'], 8)
        self.assertEqual(proof['group_attempt_returned'], 1)
        self.assertEqual(len(proof['held_stage_durations']), 5)
        self.assertTrue(proof['cold_observation_zero'])

    def test_every_leaf_must_cover_its_own_held_interval(self):
        for gate in ('head_put', 'immutable_put', 'immutable_readback', 'queue_gate', 'group_head'):
            with self.subTest(gate=gate):
                arguments = synthetic_semantics()
                arguments[2][gate]['held_ns'] = 2**64 - 1
                with self.assertRaisesRegex(ValueError, 'stage omitted original relay hold duration'):
                    fault_oracle.timing_semantics(*arguments)

    def test_active_root_never_exports_partial_stages(self):
        arguments = synthetic_semantics()
        arguments[0]['head_held']['invocation']['single_execute']['stages']['head_cas']['calls'] += 1
        with self.assertRaisesRegex(ValueError, 'active root exported unfinished stage prefix'):
            fault_oracle.timing_semantics(*arguments)

    def test_completed_error_is_not_incomplete(self):
        arguments = synthetic_semantics()
        arguments[0]['sql_error_end']['invocation']['single_execute']['incomplete'] = 1
        with self.assertRaisesRegex(ValueError, 'ordinary errors were censored/incomplete'):
            fault_oracle.timing_semantics(*arguments)

    def test_group_reach_counts_one_invocation(self):
        arguments = synthetic_semantics()
        for name in ('group_end', 's3_error_end', 'response_loss_end', 'before_crash'):
            arguments[0][name]['invocation']['group_attempt']['stages']['native_sql']['reached_invocations'] = 4
        with self.assertRaisesRegex(ValueError, 'group timing duplicated per-member root'):
            fault_oracle.timing_semantics(*arguments)

    def test_cold_process_cannot_inherit_ephemeral_counters(self):
        arguments = synthetic_semantics()
        arguments[0]['fresh_restart']['invocation']['single_execute']['stages']['native_sql']['calls'] = 1
        with self.assertRaisesRegex(ValueError, 'cold process inherited ephemeral observation'):
            fault_oracle.timing_semantics(*arguments)

    def test_trace_rejects_budget_before_writing(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / 'events.jsonl'
            trace = fault_run.Trace(path, 2, 4096, 'http_request', 1)
            trace.emit('http_request')
            before = path.read_bytes()
            with self.assertRaisesRegex(ValueError, 'frozen trace/request budget'):
                trace.emit('http_request')
            self.assertEqual(path.read_bytes(), before)
            trace.emit('done')
            before = path.read_bytes()
            with self.assertRaisesRegex(ValueError, 'frozen trace/request budget'):
                trace.emit('extra')
            self.assertEqual(path.read_bytes(), before)

    def test_cleanup_keeps_error_and_continues_other_owned_steps(self):
        errors, attempted = [], []
        def failed():
            raise ValueError('original teardown failure')
        fault_run.cleanup_step(errors, 'first', failed)
        fault_run.cleanup_step(errors, 'second', lambda: attempted.append('second'))
        self.assertEqual(attempted, ['second'])
        self.assertEqual(errors, [{'step': 'first', 'error': "ValueError('original teardown failure')"}])

    def test_fault_profile_preserves_original_deadlines(self):
        config = fault_spec.configuration('primary', 30001, '/tmp/private', 'http://127.0.0.1:30002', 'a'*64, 'b'*64)
        self.assertEqual(config['admission']['timeout_ms'], 15000)
        self.assertEqual(config['admission']['recovery_timeout_ms'], 30000)
        self.assertEqual(config['s3']['timeout_ms'], 10000)
        self.assertEqual(config['admission']['data_intake'] // 2, 6)
        self.assertEqual(config['admission']['queued_per_database'] - config['admission']['reserved_controls'], 4)


if __name__ == '__main__':
    unittest.main()
