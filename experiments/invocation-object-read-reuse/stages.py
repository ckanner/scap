"""Static reuse of the unchanged R1 wire parser; no runner is loaded."""
import shared
import spec

with shared.siblings(spec=spec):
    _reader = shared.module('unchanged_stage_reader', shared.ROOT / 'experiments/invocation-stages/stages.py')


def __getattr__(name):
    return getattr(_reader, name)
