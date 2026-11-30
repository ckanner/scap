"""Read-reuse-v1 changes one boolean; R1 observation and every old limit stay on."""
from copy import deepcopy
from dataclasses import dataclass
import importlib.util
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
_definition = importlib.util.spec_from_file_location(
    'read_reuse_original_invocation_spec', ROOT / 'experiments/invocation-stages/spec.py')
_original = importlib.util.module_from_spec(_definition)
sys.modules[_definition.name] = _original
_definition.loader.exec_module(_original)
for _name in ('SCOPE', 'WORKER', 'PROFILE', 'ADMISSION', 'CACHE', 'TRANSPORT',
              'OUTPUT', 'RETENTION', 'SEED_ROWS', 'SEED_RATE', 'LOAD_SECONDS',
              'WINDOW_MS', 'RATES', 'DEADLINES', 'BOUNDS', 'PROCESS_LIMITS',
              'LANES', 'INTERVALS', 'BUCKETS_US', 'COHORTS', 'STAGES',
              'BUCKETS_NS', 'STAGE_BOUNDS'):
    globals()[_name] = deepcopy(getattr(_original, _name))
DDL, INSERT, ALL_ROWS, payload = _original.DDL, _original.INSERT, _original.ALL_ROWS, _original.payload
NAME = 'invocation-object-read-reuse-v1'
ARMS = (False, True)
ABBA = (('off-1', False), ('on-1', True), ('on-2', True), ('off-2', False))
ROUNDS = tuple((f'rate-{rate}-{name}', enabled) for rate in RATES for name, enabled in ABBA)
RESULT_MEMORY_BYTES = 128 * 1024**2
READ_REUSE = {'version': 1, 'entries': 32, 'total_bytes': 262144,
              'arena_bytes': 258048, 'metadata_bytes': 4096,
              'eviction': False, 'readback_fill': False,
              'scope': 'one_original_synchronous_execute_attempt',
              'final_manifest_get': 'independent', 'default_enabled': False}


def arm(value):
    if type(value) is not bool:
        raise ValueError('unfrozen read-reuse arm')
    return value


@dataclass(frozen=True)
class Contract(_original._equal.Contract):
    invocation_object_read_reuse: bool
    invocation_stages = True

    def __post_init__(self):
        super().__post_init__()
        arm(self.invocation_object_read_reuse)

    @property
    def name(self):
        suffix = 'on' if self.invocation_object_read_reuse else 'off'
        return f'{NAME}-rate-{self.rate}-{suffix}'

    @property
    def plan(self):
        result = super().plan
        result.update(name=NAME, profile=self.name, invocation_stages=True,
                      invocation_object_read_reuse=self.invocation_object_read_reuse,
                      read_reuse_profile=deepcopy(READ_REUSE),
                      result_memory_bytes=RESULT_MEMORY_BYTES)
        result['invocation_diagnostics'] = {
            'version': 1, 'path': '/diagnostics/invocation',
            'bounds': dict(STAGE_BOUNDS), 'cohorts': list(COHORTS),
            'stages': list(STAGES), 'histogram_upper_bounds_ns': list(BUCKETS_NS),
            'expected_status': 200}
        return result


CONTRACTS = {(rate, enabled): Contract(rate, enabled) for rate in RATES for enabled in ARMS}
SHORT = CONTRACTS[12, False]


def cells():
    return [{'name': f'rate-{rate}-{name}', 'group_commit': True,
             'rate': rate, 'invocation_stages': True,
             'invocation_object_read_reuse': enabled,
             'contract': CONTRACTS[rate, enabled].name}
            for rate in RATES for name, enabled in ABBA]


def matrix_plan():
    return {'schema': 1, 'profile': NAME, 'cells': cells(),
            'contracts': {contract.name: contract.plan for contract in CONTRACTS.values()},
            'read_reuse_profile': deepcopy(READ_REUSE),
            'measured_inserts': sum(rate * LOAD_SECONDS * 4 for rate in RATES),
            'seed_inserts': SEED_ROWS * len(ROUNDS), 'schema_executions': len(ROUNDS),
            'deadlines': dict(DEADLINES), 'bounds': dict(BOUNDS),
            'invocation_bounds': dict(STAGE_BOUNDS),
            'process_limits': deepcopy(PROCESS_LIMITS), 'automatic_rerun': False}


def calls(contract=SHORT):
    return _original.calls(contract)


def configuration(endpoint, cache, s3_endpoint, token_digest, enabled, contract=SHORT,
                  diagnostic_digest=None):
    if enabled is not True or type(contract) is not Contract:
        raise ValueError('fixed cap8 and explicit read-reuse contract required')
    result = deepcopy(_original._equal.configuration(endpoint, cache, s3_endpoint, token_digest,
                                                     True, contract, diagnostic_digest))
    result['lifecycle_diagnostics']['invocation_stages'] = True
    result['execution'] = {'result_memory_bytes': RESULT_MEMORY_BYTES,
                           'invocation_object_read_reuse': contract.invocation_object_read_reuse}
    return result
