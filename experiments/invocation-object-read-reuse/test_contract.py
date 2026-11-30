"""Only one boolean differs; full old configuration and every budget survive."""
from copy import deepcopy
import subprocess
import sys
import unittest

import adapter
import fault_spec
import fault_shared
import oracle
import shared
import spec
import stages
from test_stages import empty


class ContractTests(unittest.TestCase):
    def config(self, enabled=True, rate=32):
        contract = spec.CONTRACTS[rate, enabled]
        config = spec.configuration('127.0.0.1:31234', '/tmp/private', 'http://127.0.0.1:31235',
                                    'a' * 64, True, contract, 'b' * 64)
        return contract, config

    def test_full_config_only_changes_reuse_boolean_in_all_four_contracts(self):
        for rate in spec.RATES:
            off = self.config(False, rate)[1]
            for enabled in spec.ARMS:
                contract, value = self.config(enabled, rate)
                adapter.configuration(value, contract)
                expected = deepcopy(off)
                expected['execution']['invocation_object_read_reuse'] = enabled
                self.assertEqual(value, expected)
                self.assertEqual(value['admission']['group_commit']['max_members'], 8)
                self.assertEqual(value['admission']['data_intake'], 80)
                self.assertIs(value['lifecycle_diagnostics']['invocation_stages'], True)
                self.assertEqual(value['execution']['result_memory_bytes'], 128 * 1024**2)

    def test_complete_original_configuration_is_preserved(self):
        for rate in spec.RATES:
            old = spec._original.CONTRACTS[rate, True]
            value = spec._original.configuration('127.0.0.1:31234', '/tmp/private',
                'http://127.0.0.1:31235', 'a' * 64, True, old, 'b' * 64)
            value['execution'] = {'result_memory_bytes': spec.RESULT_MEMORY_BYTES,
                                  'invocation_object_read_reuse': True}
            self.assertEqual(self.config(True, rate)[1], value)

    def test_reuse_flag_cannot_be_erased_coerced_or_parameterized(self):
        contract, value = self.config()
        for replacement in (False, 1, 'true', None, {'enabled': True}):
            changed = deepcopy(value)
            changed['execution']['invocation_object_read_reuse'] = replacement
            with self.assertRaisesRegex(shared.reader(True).Rejected, 'read-reuse-execution-profile'):
                adapter.configuration(changed, contract)
        for mutation in ('erase', 'bytes', 'entries', 'budget'):
            changed = deepcopy(value)
            if mutation == 'erase':
                del changed['execution']['invocation_object_read_reuse']
            elif mutation == 'budget':
                changed['execution']['result_memory_bytes'] += 1
            else:
                changed['execution'][mutation] = 1
            with self.assertRaisesRegex(shared.reader(True).Rejected, 'read-reuse-execution-profile'):
                adapter.configuration(changed, contract)

    def test_observation_is_required_in_both_arms(self):
        for enabled in spec.ARMS:
            contract, value = self.config(enabled)
            for replacement in (False, 1, 'true', None):
                changed = deepcopy(value)
                changed['lifecycle_diagnostics']['invocation_stages'] = replacement
                with self.assertRaisesRegex(shared.reader(enabled).Rejected, 'invocation-diagnostic-profile'):
                    adapter.configuration(changed, contract)

    def test_original_limits_and_group_cannot_be_relaxed(self):
        contract, value = self.config()
        for section, key in (('admission', 'data_intake'), ('cache', 'pages_per_actor'), ('s3', 'timeout_ms')):
            changed = deepcopy(value)
            changed[section][key] += 1
            with self.assertRaisesRegex(shared.reader(True).Rejected, 'paired-configuration'):
                adapter.configuration(changed, contract)
        changed = deepcopy(value)
        changed['admission']['group_commit']['max_members'] = 16
        with self.assertRaisesRegex(shared.reader(True).Rejected, 'paired-configuration'):
            adapter.configuration(changed, contract)

    def test_fixed_abba_exact_requests_and_all_original_budgets(self):
        cells = spec.cells()
        self.assertEqual(len(cells), 8)
        self.assertEqual([row['invocation_object_read_reuse'] for row in cells], [False, True, True, False] * 2)
        self.assertTrue(all(row['invocation_stages'] is row['group_commit'] is True for row in cells))
        self.assertEqual(len(cells) * spec.STAGE_BOUNDS['gets'], 16)
        for name in ('BOUNDS', 'DEADLINES', 'PROCESS_LIMITS', 'STAGE_BOUNDS', 'SEED_ROWS',
                     'SEED_RATE', 'LOAD_SECONDS', 'RATES', 'PROFILE', 'ADMISSION', 'CACHE', 'TRANSPORT'):
            self.assertEqual(getattr(spec, name), getattr(spec._original, name), name)
        self.assertEqual(spec.BOUNDS['startup_free_bytes'], 26 * 1024**3)
        self.assertEqual(spec.BOUNDS['matrix_bytes'], 24 * 1024**3)
        oracle.validate_cells(cells)
        for field, value in (('invocation_object_read_reuse', False), ('invocation_stages', False),
                             ('group_commit', False), ('rate', True)):
            changed = deepcopy(cells)
            changed[1][field] = value
            with self.assertRaisesRegex(oracle.Rejected, 'cell-order'):
                oracle.validate_cells(changed)

    def test_every_business_call_is_the_original_fixed_workload(self):
        for (rate, enabled), contract in spec.CONTRACTS.items():
            self.assertEqual(spec.calls(contract), spec._original.calls(spec._original.CONTRACTS[rate, True]))
            self.assertEqual(contract.plan['invocation_diagnostics']['expected_status'], 200)
        self.assertEqual(spec.matrix_plan()['measured_inserts'], 5632)
        self.assertEqual(spec.matrix_plan()['seed_inserts'], 2048)
        self.assertFalse(spec.matrix_plan()['automatic_rerun'])

    def test_static_runner_selection_matches_cache_arm(self):
        import run
        for enabled in spec.ARMS:
            self.assertIs(run.RUNTIMES[enabled].spec.SHORT, spec.CONTRACTS[12, enabled])
            self.assertTrue(issubclass(run.CELLS[enabled], run.RUNTIMES[enabled].Cell))
        for value in (0, 1, 'true', None):
            with self.assertRaisesRegex(ValueError, 'unfrozen read-reuse arm'):
                shared.reader(value)

    def test_auditor_imports_neither_actual_runner_nor_child_processes(self):
        script = "import sys; sys.path.insert(0, 'experiments/invocation-object-read-reuse'); import oracle, fault_oracle; assert not any(name.endswith(('_runner','_runtime')) for name in sys.modules if name.startswith('invocation_read_reuse'))"
        subprocess.run([sys.executable, '-B', '-c', script], cwd=shared.ROOT, check=True, capture_output=True)

    def test_new_core_and_observer_files_are_in_both_complete_build_inventories(self):
        build = shared.module('test_formal_inventory', shared.ROOT / 'experiments/object-service/build.py')
        expected = {path.relative_to(shared.ROOT).as_posix() for path in (shared.ROOT / 'crates/scap-observe').rglob('*')
                    if path.is_file() and (path.suffix == '.rs' or path.name == 'Cargo.toml')}
        expected.add('crates/scap-object/src/object_read_reuse.rs')
        self.assertTrue(expected <= set(build.inputs()))
        self.assertTrue(expected <= set(fault_shared.build_audit.source_inventory(shared.ROOT, 'service')))
        inventory = {path.relative_to(shared.ROOT).as_posix() for path in shared.fixture_files()}
        self.assertTrue({'experiments/invocation-stages/fault_oracle.py',
                         'experiments/invocation-stages/fault_run.py',
                         'experiments/invocation-object-read-reuse/spec.py',
                         'docs/architecture/invocation-object-read-reuse.md'} <= inventory)

    def test_fault_exact_original_13_sql_37_posts_32_gets_and_all_limits(self):
        self.assertEqual(len(fault_spec.ORIGINAL_COMMANDS), 13)
        self.assertEqual(sum(row['http'] for row in fault_spec.COMMANDS), 37)
        self.assertEqual(len(fault_spec.BOUNDARIES) * 2, 32)
        self.assertEqual(len(fault_spec.ORIGINALS), 10)
        self.assertEqual(len(fault_spec.CANCELLED), 3)
        for name in ('COMMANDS', 'ORIGINAL_COMMANDS', 'BOUNDARIES', 'BOUNDS', 'DEADLINES', 'PROFILE', 'FINAL_ROWS'):
            self.assertEqual(getattr(fault_spec, name), getattr(fault_spec._original, name))
        for worker in fault_spec.WORKERS:
            config = fault_spec.configuration(worker, 31234, '/tmp/private', 'http://127.0.0.1:31235', 'a'*64, 'b'*64)
            old = fault_spec._original.configuration(worker, 31234, '/tmp/private', 'http://127.0.0.1:31235', 'a'*64, 'b'*64)
            old['execution'] = {'result_memory_bytes': spec.RESULT_MEMORY_BYTES, 'invocation_object_read_reuse': True}
            self.assertEqual(config, old)
        self.assertEqual(fault_spec.DEADLINES['command_seconds'], 35)
        self.assertEqual(fault_spec.DEADLINES['run_seconds'], 600)

    def test_comparison_never_fabricates_a_zero_denominator_gain(self):
        measurements = {'load': {'original_ack_count': 0, 'original_ack_within_offer_window': 0,
            'scheduled_to_terminal_ms': {}, 'control_scheduled_to_terminal_ms': {},
            'cost_per_original_ack': dict.fromkeys(('requests', 'request_body_bytes', 'response_body_bytes'))}}
        off = {'invocation_object_read_reuse': False, 'invocation_stages': True, 'group_commit': True, 'rate': 12,
               'measurements': measurements, 'invocation': {'transport': {}, 'delta': stages.parse(empty())}}
        on = {**off, 'invocation_object_read_reuse': True}
        report = oracle.comparison(off, on)
        self.assertTrue(all(row['on_over_off'] is None for row in report['comparisons']))
        self.assertNotIn('criteria_met', report)
        with self.assertRaisesRegex(oracle.Rejected, 'comparison-arms'):
            oracle.comparison(off, {**on, 'invocation_stages': False})


if __name__ == '__main__':
    unittest.main()
