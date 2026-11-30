"""Frozen small real-S3 timing contract; independent of the cap8 ABBA matrix."""
from copy import deepcopy

import shared

_original = shared.module('small_group_spec', shared.ROOT / 'experiments/group-commit/spec.py')
PROFILE, SCOPE, HEAD, PREFIX, WORKERS, SEED_SQL = (
    deepcopy(getattr(_original, name)) for name in ('PROFILE', 'SCOPE', 'HEAD', 'PREFIX', 'WORKERS', 'SEED_SQL'))
insert, execute = _original.insert, _original.execute
NAME = 'invocation-stages-fault-v1'
ORIGINAL_COMMANDS = [
    {'id': 'seed', 'operation': 'seed', 'http': 3},
    execute('head_hold', 11, [insert(11)]),
    execute('immutable_put_hold', 12, [insert(12)]),
    execute('immutable_readback_hold', 13, [insert(13)]),
    execute('sql_error', 14, [insert(11)], error='ENGINE'),
    execute('group_blocker', 20, ['SELECT 20']),
    *[execute('group_' + str(number), number, [insert(number)]) for number in (31, 32, 33, 34)],
    execute('overflow', 39, ['SELECT 999'], error='BACKPRESSURE'),
    execute('s3_blackhole', 41, [insert(41)], error='UNKNOWN'),
    execute('http_response_loss', 51, [insert(51)], error='UNKNOWN')]
CANCELLED = ('sql_error', 'overflow', 's3_blackhole')
ORIGINALS = tuple(item['id'] for item in ORIGINAL_COMMANDS if item['id'] not in CANCELLED)
COMMANDS = [*deepcopy(ORIGINAL_COMMANDS),
    {'id': 'resume', 'operation': 'resume', 'worker': 'restarted', 'http': 3},
    *[{'id': 'lookup_' + item['id'], 'operation': 'lookup', 'original': item['id'],
       'state': 'unknown' if item['id'] in CANCELLED else 'committed', 'worker': 'restarted', 'http': 1}
      for item in ORIGINAL_COMMANDS],
    *[{'id': 'cancel_' + name, 'operation': 'cancel', 'original': name, 'worker': 'restarted', 'http': 1}
      for name in CANCELLED],
    *[{'id': 'confirm_' + name, 'operation': 'lookup', 'original': name, 'state': 'cancelled',
       'worker': 'restarted', 'http': 1} for name in CANCELLED]]
FINAL_ROWS = [1, 11, 12, 13, 31, 32, 33, 34, 51]
GROUPS = {'group': [item for item in ORIGINAL_COMMANDS if item['id'] in {'group_31', 'group_32', 'group_33', 'group_34'}]}
PHASES = ('seed', 'head_hold', 'put_hold', 'readback_hold', 'sql_error', 'group',
          's3_blackhole', 'response_loss', 'restart', 'lookup')
BASES, EXPECTED_GROUP_SIZES = {'group': 20}, {'group': [4]}
BOUNDARIES = ('seed_end', 'head_held', 'head_end', 'put_held', 'put_end', 'readback_held',
              'readback_end', 'sql_error_end', 'queue_held', 'group_head_held', 'group_end',
              's3_error_end', 'response_loss_end', 'before_crash', 'fresh_restart', 'after_settlement')
CHILD_LOGS = ('backend/master.private.log', 'backend/volume.private.log', 'backend/filer.private.log',
              'backend/s3.private.log', 'primary.log', 'restarted.log', 'probe.stderr.log')
DEADLINES = {'run_seconds': 600, 'command_seconds': 35, 'gate_seconds': 10,
             'startup_seconds': 20, 'shutdown_seconds': 15, 'kill_seconds': 10, 'diagnostic_seconds': 2}
BOUNDS = {'s3_requests': 5000, 'history_rows': 20000, 'history_bytes': 128 * 1024**2,
          'events_rows': 10000, 'events_bytes': 16 * 1024**2, 'http_posts': 256,
          'actual_http_posts': 37, 'original_sql': 13, 'diagnostic_gets': 32,
          'diagnostic_response_bytes': 65536, 'diagnostic_endpoint_bytes': 1024**2,
          'diagnostic_bytes': 2 * 1024**2, 'diagnostic_ledger_bytes': 65536,
          'body_bytes': 4 * 1024**2, 'child_log_bytes': 1024**2, 'evidence_bytes': 1024**3,
          'backend_bytes': 256 * 1024**2, 'startup_free_bytes': 4 * 1024**3, 'minimum_free_bytes': 2 * 1024**3,
          'resource_samples': 6001, 'sample_interval_ms': 100, 'sample_max_gap_ms': 1000}


def configuration(worker, port, cache, endpoint, credential_sha256, diagnostic_sha256):
    return {'version': 1, 'listen': f'127.0.0.1:{port}', 'worker_instance': WORKERS[worker],
        'cache_directory': str(cache),
        's3': {'endpoint': endpoint, 'region': 'us-east-1', 'bucket': 'scap-test',
               'access_key_env': 'SCAP_TEST_ACCESS', 'secret_key_env': 'SCAP_TEST_SECRET',
               'session_token_env': None, 'allow_http': True, 'timeout_ms': 10000},
        'admission': {'group_commit': deepcopy(PROFILE), 'active_database_actors': 2,
            'active_database_actors_per_tenant': 1, 'actor_idle_timeout_ms': 60000,
            'control_workers': 1, 'queued_total': 24, 'queued_per_tenant': 12,
            'queued_per_database': 6, 'reserved_controls': 2, 'data_intake': 12,
            'control_intake': 4, 'recovery_intake': 4, 'max_body_bytes': 65536,
            'timeout_ms': 15000, 'recovery_timeout_ms': 30000},
        'cache': {'pages_per_actor': 8192, 'parallel_recoveries': 4},
        'credentials': [{'sha256': credential_sha256, 'deployment': '1', 'tenant': '7',
                         'principal': '11', 'provision': True}],
        'lifecycle_diagnostics': {'version': 1, 'token_sha256': diagnostic_sha256, 'invocation_stages': True}}


def plan():
    return {'name': NAME, 'profile': deepcopy(PROFILE), 'scope': deepcopy(SCOPE),
            'workers': deepcopy(WORKERS), 'commands': deepcopy(COMMANDS), 'seed_sql': list(SEED_SQL),
            'final_rows': list(FINAL_ROWS), 'boundaries': list(BOUNDARIES),
            'child_logs': list(CHILD_LOGS),
            'http_count': sum(item['http'] for item in COMMANDS), 'diagnostic_gets': 32,
            'deadlines': deepcopy(DEADLINES), 'bounds': deepcopy(BOUNDS),
            'automatic_rerun': False, 'aws_standard': 'NOT_RUN', 'production_slo': 'NOT_RUN'}
