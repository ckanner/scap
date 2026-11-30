"""Retain every unchanged R1 raw resource sampling and budget counterexample."""
import fault_oracle
import fault_spec
import shared

with shared.siblings(fault_oracle=fault_oracle, fault_spec=fault_spec):
    _tests = shared.module('original_resource_unit_tests',
        shared.ROOT / 'experiments/invocation-stages/test_resources.py')

ResourceTests = _tests.ResourceTests
