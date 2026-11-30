"""The new schema never weakens the original workload/configuration contract."""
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


class ContractTests(unittest.TestCase):
    def config(self, enabled=True):
        contract = spec.CONTRACTS[32, enabled]
        return contract, spec.configuration('127.0.0.1:31234', '/tmp/private', 'http://127.0.0.1:31235',
                                           'a' * 64, True, contract, 'b' * 64)

    def test_full_config_has_fixed_cap8_and_original_intake(self):
        for enabled in spec.ARMS:
            contract, value = self.config(enabled)
            adapter.configuration(value, contract)
            self.assertEqual(value['admission']['group_commit']['max_members'], 8)
            self.assertEqual(value['admission']['data_intake'], 80)
            self.assertEqual(value['admission']['data_intake'] // 2, 40)
            self.assertIs(value['lifecycle_diagnostics']['invocation_stages'], enabled)

    def test_new_field_cannot_be_erased_or_coerced(self):
        contract, value = self.config()
        for replacement in (False, 1, 'true', None):
            changed = deepcopy(value)
            changed['lifecycle_diagnostics']['invocation_stages'] = replacement
            with self.assertRaisesRegex(shared.reader(True).Rejected, 'invocation-diagnostic-profile'):
                adapter.configuration(changed, contract)
        changed = deepcopy(value)
        del changed['lifecycle_diagnostics']['invocation_stages']
        with self.assertRaisesRegex(shared.reader(True).Rejected, 'invocation-diagnostic-profile'):
            adapter.configuration(changed, contract)

    def test_original_limits_and_group_cannot_be_relaxed(self):
        contract, value = self.config()
        for section, key in (('admission', 'data_intake'), ('cache', 'pages_per_actor'), ('s3', 'timeout_ms')):
            changed = deepcopy(value)
            changed[section][key] += 1
            with self.assertRaisesRegex(shared.reader(True).Rejected, 'paired-configuration'):
                adapter.configuration(changed, contract)

    def test_fixed_abba_exact_extra_requests_and_original_budget(self):
        cells = spec.cells()
        self.assertEqual(len(cells), 8)
        self.assertEqual([row['invocation_stages'] for row in cells], [False, True, True, False] * 2)
        self.assertTrue(all(row['group_commit'] is True for row in cells))
        self.assertEqual(len(cells) * spec.STAGE_BOUNDS['gets'], 16)
        self.assertEqual(spec.BOUNDS['startup_free_bytes'], 26 * 1024**3)
        self.assertEqual(spec.BOUNDS['matrix_bytes'], 24 * 1024**3)
        oracle.validate_cells(cells)
        changed = deepcopy(cells)
        changed[1]['invocation_stages'] = False
        with self.assertRaisesRegex(oracle.Rejected, 'cell-order'):
            oracle.validate_cells(changed)

    def test_auditor_process_does_not_import_runtime(self):
        script = "import sys; sys.path.insert(0, 'experiments/invocation-stages'); import oracle, fault_oracle; assert not any(name.endswith(('_runner','_runtime')) for name in sys.modules if name.startswith('invocation_stages'))"
        subprocess.run([sys.executable, '-B', '-c', script], cwd=shared.ROOT, check=True, capture_output=True)

    def test_new_observer_files_are_in_formal_and_independent_build_inventories(self):
        build = shared.module('test_formal_inventory', shared.ROOT / 'experiments/object-service/build.py')
        expected = {path.relative_to(shared.ROOT).as_posix() for path in (shared.ROOT / 'crates/scap-observe').rglob('*')
                    if path.is_file() and (path.suffix == '.rs' or path.name == 'Cargo.toml')}
        self.assertTrue(expected)
        self.assertTrue(expected <= set(build.inputs()))
        self.assertTrue(expected <= set(fault_shared.build_audit.source_inventory(shared.ROOT, 'service')))

    def test_fault_exact_13_sql_37_posts_32_gets(self):
        self.assertEqual(len(fault_spec.ORIGINAL_COMMANDS), 13)
        self.assertEqual(sum(row['http'] for row in fault_spec.COMMANDS), 37)
        self.assertEqual(len(fault_spec.BOUNDARIES) * 2, 32)
        self.assertEqual(len(fault_spec.ORIGINALS), 10)
        self.assertEqual(len(fault_spec.CANCELLED), 3)
        self.assertEqual(fault_spec.PROFILE['max_members'], 4)
        self.assertEqual(fault_spec.DEADLINES['command_seconds'], 35)
        self.assertEqual(fault_spec.DEADLINES['run_seconds'], 600)

    def test_comparison_reports_unavailable_zero_denominators(self):
        measurements = {'load': {'original_ack_count': 0, 'original_ack_within_offer_window': 0,
            'scheduled_to_terminal_ms': {}, 'control_scheduled_to_terminal_ms': {},
            'cost_per_original_ack': dict.fromkeys(('requests', 'request_body_bytes', 'response_body_bytes'))}}
        off = {'invocation_stages': False, 'group_commit': True, 'rate': 12,
               'measurements': measurements, 'invocation': {'transport': {}}}
        on = {**off, 'invocation_stages': True}
        report = oracle.comparison(off, on)
        self.assertTrue(all(row['on_over_off'] is None for row in report['comparisons']))
        self.assertNotIn('criteria_met', report)


if __name__ == '__main__':
    unittest.main()
