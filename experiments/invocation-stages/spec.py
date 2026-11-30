"""Frozen invocation observation inputs; business and resource budgets stay fixed."""
from copy import deepcopy
from dataclasses import dataclass
import importlib.util
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
_definition = importlib.util.spec_from_file_location(
    'invocation_stages_equal_contract', ROOT / 'experiments/equal-seed-load/spec.py')
_equal = importlib.util.module_from_spec(_definition)
sys.modules[_definition.name] = _equal
_definition.loader.exec_module(_equal)
for _name in ('SCOPE', 'WORKER', 'PROFILE', 'ADMISSION', 'CACHE', 'TRANSPORT',
              'OUTPUT', 'RETENTION', 'SEED_ROWS', 'SEED_RATE', 'LOAD_SECONDS',
              'WINDOW_MS', 'RATES', 'DEADLINES', 'BOUNDS', 'PROCESS_LIMITS',
              'LANES', 'INTERVALS', 'BUCKETS_US'):
    globals()[_name] = deepcopy(getattr(_equal, _name))
DDL, INSERT, ALL_ROWS, payload = _equal.DDL, _equal.INSERT, _equal.ALL_ROWS, _equal.payload
NAME = 'invocation-stages-v1'
ARMS = (False, True)
ABBA = (('off-1', False), ('on-1', True), ('on-2', True), ('off-2', False))
ROUNDS = tuple((f'rate-{rate}-{name}', enabled) for rate in RATES for name, enabled in ABBA)
COHORTS = ('single_execute', 'group_attempt')
STAGES = ('other', 'admission', 'recovery', 'history_verify', 'native_sql',
          'result_encode', 'native_commit', 'native_frames', 'native_checkpoint',
          'data_tree', 'result_store', 'request_index', 'object_encode',
          'object_read', 'immutable_put', 'immutable_readback', 'manifest_verify',
          'head_prepare', 'head_cas', 'result_decode')
BUCKETS_NS = (*[value * 1000 for value in BUCKETS_US[:-1]], (1 << 64) - 1)
STAGE_BOUNDS = {'gets': 2, 'response_bytes': 65536, 'body_bytes': 131072,
                'ledger_bytes': 8192, 'request_seconds': 2}


def arm(value):
    if type(value) is not bool:
        raise ValueError('unfrozen invocation observation arm')
    return value


@dataclass(frozen=True)
class Contract(_equal.Contract):
    invocation_stages: bool

    def __post_init__(self):
        super().__post_init__()
        arm(self.invocation_stages)

    @property
    def name(self):
        suffix = 'on' if self.invocation_stages else 'off'
        return f'{NAME}-rate-{self.rate}-{suffix}'

    @property
    def plan(self):
        result = super().plan
        result.update(name=NAME, profile=self.name,
                      invocation_stages=self.invocation_stages)
        result['invocation_diagnostics'] = {
            'version': 1, 'path': '/diagnostics/invocation',
            'bounds': dict(STAGE_BOUNDS), 'cohorts': list(COHORTS),
            'stages': list(STAGES), 'histogram_upper_bounds_ns': list(BUCKETS_NS),
            'expected_status': 200 if self.invocation_stages else 404}
        return result


CONTRACTS = {(rate, enabled): Contract(rate, enabled) for rate in RATES for enabled in ARMS}
SHORT = CONTRACTS[12, False]


def cells():
    return [{'name': f'rate-{rate}-{name}', 'group_commit': True,
             'rate': rate, 'invocation_stages': enabled,
             'contract': CONTRACTS[rate, enabled].name}
            for rate in RATES for name, enabled in ABBA]


def matrix_plan():
    return {'schema': 1, 'profile': NAME, 'cells': cells(),
            'contracts': {contract.name: contract.plan for contract in CONTRACTS.values()},
            'measured_inserts': sum(rate * LOAD_SECONDS * 4 for rate in RATES),
            'seed_inserts': SEED_ROWS * len(ROUNDS), 'schema_executions': len(ROUNDS),
            'deadlines': dict(DEADLINES), 'bounds': dict(BOUNDS),
            'invocation_bounds': dict(STAGE_BOUNDS),
            'process_limits': deepcopy(PROCESS_LIMITS), 'automatic_rerun': False}


def calls(contract=SHORT):
    return _equal.calls(contract)


def configuration(endpoint, cache, s3_endpoint, token_digest, enabled, contract=SHORT,
                  diagnostic_digest=None):
    if enabled is not True or type(contract) is not Contract:
        raise ValueError('group commit and explicit invocation contract required')
    result = deepcopy(_equal.configuration(endpoint, cache, s3_endpoint, token_digest,
                                           True, contract, diagnostic_digest))
    result['lifecycle_diagnostics']['invocation_stages'] = contract.invocation_stages
    return result
