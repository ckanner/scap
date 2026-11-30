"""Static R1 helpers bound once to the candidate contract, before any process."""
import shared
import fault_spec

with shared.siblings(shared=shared, fault_spec=fault_spec):
    _bound = shared.module('candidate_fault_helpers',
        shared.ROOT / 'experiments/invocation-stages/fault_shared.py')


def __getattr__(name):
    return getattr(_bound, name)
