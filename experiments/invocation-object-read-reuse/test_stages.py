"""Run every unchanged R1 arithmetic counterexample under this static profile."""
import shared
import spec
import stages

with shared.siblings(spec=spec, stages=stages):
    _tests = shared.module('original_stage_unit_tests',
        shared.ROOT / 'experiments/invocation-stages/test_stages.py')

StageContractTests = _tests.StageContractTests
empty, closed, lifecycle = _tests.empty, _tests.closed, _tests.lifecycle
