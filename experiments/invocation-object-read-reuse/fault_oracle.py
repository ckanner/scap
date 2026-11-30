#!/usr/bin/env python3
"""The complete R1 original-byte fault oracle, with a full candidate config."""
import argparse
import json
from pathlib import Path

import fault_shared
import fault_spec
import shared
import stages

with shared.siblings(shared=shared, fault_spec=fault_spec, fault_shared=fault_shared, stages=stages):
    _bound = shared.module('candidate_fault_auditor',
        shared.ROOT / 'experiments/invocation-stages/fault_oracle.py')

verify = _bound.verify


def __getattr__(name):
    return getattr(_bound, name)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('evidence', type=Path)
    print(json.dumps(verify(parser.parse_args().evidence), sort_keys=True, indent=2))
