#!/usr/bin/env python3
"""Run the unchanged real R1 fault cases with reuse explicitly enabled."""
import argparse
from pathlib import Path

import fault_shared
import fault_spec
import shared
import stages

with shared.siblings(shared=shared, fault_spec=fault_spec, fault_shared=fault_shared, stages=stages):
    _bound = shared.module('candidate_fault_runner',
        shared.ROOT / 'experiments/invocation-stages/fault_run.py')

run = _bound.run


def __getattr__(name):
    return getattr(_bound, name)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('binary', 'build-record', 'weed', 'node', 'evidence'):
        parser.add_argument('--' + name, type=Path, required=True)
    run(parser.parse_args())
