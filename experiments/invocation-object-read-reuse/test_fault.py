"""All unchanged R1 fault counterexamples; no actual S3 workload is run here."""
import fault_controls
import fault_oracle
import fault_run
import fault_spec
import shared
import stages
import test_stages

with shared.siblings(fault_controls=fault_controls, fault_oracle=fault_oracle,
                     fault_run=fault_run, fault_spec=fault_spec, stages=stages,
                     test_stages=test_stages):
    _tests = shared.module('original_fault_unit_tests',
        shared.ROOT / 'experiments/invocation-stages/test_fault.py')

FaultTests = _tests.FaultTests
synthetic_semantics = _tests.synthetic_semantics
