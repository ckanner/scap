"""Candidate-on configuration of the unchanged 13 SQL / 37 POST / 32 GET fault."""
from copy import deepcopy

import shared
import spec as matrix_spec

with shared.siblings(shared=shared):
    _original = shared.module('original_invocation_fault_spec',
        shared.ROOT / 'experiments/invocation-stages/fault_spec.py')
for _name in ('PROFILE', 'SCOPE', 'HEAD', 'PREFIX', 'WORKERS', 'SEED_SQL',
              'ORIGINAL_COMMANDS', 'CANCELLED', 'ORIGINALS', 'COMMANDS',
              'FINAL_ROWS', 'GROUPS', 'PHASES', 'BASES', 'EXPECTED_GROUP_SIZES',
              'BOUNDARIES', 'CHILD_LOGS', 'DEADLINES', 'BOUNDS'):
    globals()[_name] = deepcopy(getattr(_original, _name))
insert, execute = _original.insert, _original.execute
NAME = 'invocation-object-read-reuse-fault-v1'


def configuration(worker, port, cache, endpoint, credential_sha256, diagnostic_sha256):
    value = _original.configuration(worker, port, cache, endpoint, credential_sha256, diagnostic_sha256)
    value['execution'] = {'result_memory_bytes': matrix_spec.RESULT_MEMORY_BYTES,
                           'invocation_object_read_reuse': True}
    return value


def plan():
    value = _original.plan()
    value.update(name=NAME, invocation_object_read_reuse=True,
                 read_reuse_profile=deepcopy(matrix_spec.READ_REUSE),
                 result_memory_bytes=matrix_spec.RESULT_MEMORY_BYTES)
    return value
