"""Retain all 32-window raw-byte isolation tests with the candidate enabled."""
import fault_oracle
import fault_spec
import shared
import spec
import test_fault

with shared.siblings(fault_oracle=fault_oracle, fault_spec=fault_spec,
                     spec=spec, test_fault=test_fault):
    _tests = shared.module('original_fault_diagnostic_unit_tests',
        shared.ROOT / 'experiments/invocation-stages/test_fault_diagnostics.py')

DiagnosticIsolationTests = _tests.DiagnosticIsolationTests
