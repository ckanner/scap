#!/usr/bin/env python3
"""Retain every R1 original-byte fault negative control under the candidate."""
import argparse
import json
from pathlib import Path

import fault_oracle
import fault_spec
import shared
import stages

with shared.siblings(shared=shared, fault_spec=fault_spec, fault_oracle=fault_oracle, stages=stages):
    _bound = shared.module('candidate_fault_controls',
        shared.ROOT / 'experiments/invocation-stages/fault_controls.py')

check = _bound.check


def __getattr__(name):
    return getattr(_bound, name)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('evidence', type=Path)
    print(json.dumps(check(parser.parse_args().evidence), sort_keys=True, indent=2))
