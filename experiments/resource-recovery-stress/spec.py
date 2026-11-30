"""Versioned workload inputs only; actual evidence remains NOT_RUN until executed.

No scheduler, database, ownership, fingerprint, commit or recovery algorithm is
implemented here. Runners and independent oracles consume this fixed contract.
"""
from __future__ import annotations

MIB = 1 << 20
GIB = 1 << 30
PAGE_BYTES = 4096
BLOB_BYTES = 65536
SEED_BATCH_ROWS = 32
SEED_BATCHES = 16
SEED_ROWS = SEED_BATCH_ROWS * SEED_BATCHES
SEED_USER_BYTES = SEED_ROWS * BLOB_BYTES
SEED_ACKS = 1 + SEED_BATCHES
SCOPES = {
    name: {'deployment': '901', 'tenant': tenant, 'database': database,
           'incarnation': '1', 'generation': '1'}
    for name, tenant, database in (
        ('cold-a', '7', '101'), ('cold-b', '7', '102'), ('cold-c', '7', '103'),
        ('copy', '7', '201'), ('s2', '7', '301'), ('hot', '8', '401'))
}
PRINCIPALS = {'7': '11', '8': '22'}
WORKER_INSTANCES = {'permits_seed': 72000, 'permits_cases': tuple(range(72001, 72011)),
                    'faults': tuple(tuple(73000 + case * 3 + role for role in range(3))
                                    for case in range(4))}

DEADLINES = {
    'ordinary_ms': 30_000,
    'recovery_ms': 1_800_000,
    's3_ms': 30_000,
    'client_ms': 35_000,
    'client_recovery_ms': 1_810_000,
    'gate_arrival_ms': 10_000,
    'gate_hold_ms': 20_000,
    'probe_ms': 5_000,
    'startup_ms': 15_000,
    'owned_stop_ms': 10_000,
    'permits_run_seconds': 1800,
    'daemon_faults_run_seconds': 1200,
    'gib1_run_seconds': 3600,
    'default_quota_run_seconds': 10_800,
}

ADMISSION = {
    'active_database_actors': 8,
    'active_database_actors_per_tenant': 8,
    'actor_idle_timeout_ms': 600_000,
    'control_workers': 2,
    'queued_total': 64,
    'queued_per_tenant': 48,
    'queued_per_database': 8,
    'reserved_controls': 4,
    'data_intake': 8,
    'control_intake': 8,
    'recovery_intake': 8,
    'max_body_bytes': 4 * MIB,
    'timeout_ms': DEADLINES['ordinary_ms'],
    'recovery_timeout_ms': DEADLINES['recovery_ms'],
}

CACHE_PAGES = 10 * GIB // PAGE_BYTES
TRANSPORT = {
    'version': 1,
    'max_connections': 64,
    'max_headers': 64,
    'max_header_bytes': 16_384,
    'max_buffer_bytes': 32_768,
    'header_timeout_ms': 5000,
    'response_timeout_ms': 30_000,
    'shutdown_timeout_ms': 30_000,
}
OUTPUT = {
    'version': 1,
    'bytes': 256 * MIB,
    'bytes_per_tenant': 192 * MIB,
    'control_bytes': 8 * MIB,
    'control_bytes_per_tenant': MIB,
}
RESTORE_ADMISSION = {
    'workers': 3,
    'queued_total': 16,
    'queued_per_tenant': 16,
    'queued_per_name': 4,
    'intake': 8,
    'max_body_bytes': 65_536,
    'timeout_ms': DEADLINES['ordinary_ms'],
}
RESTORE = {
    'admission': RESTORE_ADMISSION,
    'recovery_timeout_ms': DEADLINES['recovery_ms'],
    'max_staging_bytes': 3 * (64 + 8) * MIB,
    'max_staging_bytes_per_tenant': 3 * (64 + 8) * MIB,
    'budget': {
        'source_gets': 32_768,
        'source_bytes': 256 * MIB,
        'target_puts': 32_768,
        'target_put_bytes': 256 * MIB,
        'target_gets': 32_768,
        'target_get_bytes': 256 * MIB,
        'max_image_bytes': 64 * MIB,
    },
}
BOUNDS = {
    'raw_bytes': 4 * GIB,
    'trace_rows': 500_000,
    'trace_bytes': 128 * MIB,
    'file_bytes': 128 * MIB,
    'syscall_path_bytes': 4096,
    'sdk_calls': 10_000,
    'sdk_parallel': 16,
    'capacity_pipe_line_bytes': 64 * MIB,
    'capacity_pipe_total_bytes': 256 * MIB,
    'capacity_pipe_rows': 100_000,
    'capacity_history_bytes': 4 * GIB,
    'capacity_history_rows': 4_000_000,
    'capacity_open_requests': 64,
    's3_requests': 200_000,
    'sample_interval_ms': 100,
    'sample_max_gap_ms': 2000,
    'sample_endpoint_slack_ms': 2000,
    'samples': 40_000,
    'handlers': 32,
    'body_bytes': 64 * MIB,
    'startup_free_bytes': 16 * GIB,
    'minimum_free_bytes': 4 * GIB,
    'default_quota_startup_free_bytes': 64 * GIB,
}

PERMIT_CASES = (
    ('cold-p1-n2', 1, ('cold-a', 'cold-b')),
    ('cold-p1-n3', 1, ('cold-a', 'cold-b', 'cold-c')),
    ('cold-p2-n2', 2, ('cold-a', 'cold-b')),
    ('cold-p2-n3', 2, ('cold-a', 'cold-b', 'cold-c')),
    ('mixed-p1-copy', 1, ('copy', 's2', 'cold-a')),
    ('mixed-p1-s2', 1, ('s2', 'cold-a', 'copy')),
    ('mixed-p1-cold', 1, ('cold-a', 'copy', 's2')),
    ('mixed-p2-copy', 2, ('copy', 's2', 'cold-a')),
    ('mixed-p2-s2', 2, ('s2', 'cold-a', 'copy')),
    ('mixed-p2-cold', 2, ('cold-a', 'copy', 's2')),
)
PERMIT_PROBES = {'hot_query': 4, 'same_scope_status': 2, 'cross_tenant_status': 2}
PERMIT_REJECTION = 'RECOVERY_BUSY'
RESTORE_PHASES = ('reserved', 'copying', 'copied', 'bound', 'ready')
S2_PREPERMIT_METADATA = {'gets': 32, 'bytes': MIB}

KERNEL = {
    'oom_memory_bytes': 256 * MIB,
    'ordinary_memory_bytes': GIB,
    'swap_bytes': 0,
    'cpu_quota_us': 200_000,
    'cpu_period_us': 100_000,
    'cpu_burst_us': 0,
    'tasks': 256,
    'oom_group': 1,
    'cache_bytes': 64 * MIB,
    'cache_inodes': 4096,
    'tmp_bytes': 16 * MIB,
    'tmp_inodes': 1024,
    'var_tmp_bytes': 16 * MIB,
    'var_tmp_inodes': 1024,
    'pressure_max_bytes': 512 * MIB,
    'pressure_touch_bytes': PAGE_BYTES,
    'filler_max_bytes': 64 * MIB,
    'filler_step_bytes': 65_536,
    'unit_runtime_seconds': 180,
    'helper_launch': 'owned_pre_exec_child_same_unit_namespace_before_original_scapd_exec',
    'helpers_per_fault_unit': 1,
}
FAULT_CASES = (
    {'name': 'oom-before-head', 'fault': 'group_oom', 'cut': 'head_before_forward',
     'original_executes': SEED_ACKS + 1, 'pending_outcome': 'UNKNOWN',
     'cold_pending_resolution': 'unknown_then_cancelled'},
    {'name': 'oom-after-head', 'fault': 'group_oom', 'cut': 'head_after_upstream_200',
     'original_executes': SEED_ACKS + 1, 'pending_outcome': 'UNKNOWN',
     'cold_pending_resolution': 'committed_original_result'},
    {'name': 'enospc-after-head', 'fault': 'private_volume_enospc',
     'cut': 'head_after_upstream_200', 'original_executes': SEED_ACKS + 1,
     'pending_outcome': 'COMMITTED_BUT_UNAVAILABLE_OR_UNKNOWN',
     'cold_pending_resolution': 'committed_original_result'},
    {'name': 'enospc-cold-image', 'fault': 'private_volume_enospc',
     'cut': 'first_cold_image_write', 'original_executes': SEED_ACKS,
     'pending_outcome': 'OPEN_ERROR', 'cold_pending_resolution': 'not_a_business_execute'},
)

CAPACITY = {
    'gib1': {
        'entrypoint': 'experiments/object-capacity/run.py',
        'profile': 'gib1',
        'user_bytes': GIB,
        'original_executes': 39,
        'initial_successes': 38,
        'original_unknowns': 1,
        'startup_free_bytes': 16 * GIB,
        'run_seconds': DEADLINES['gib1_run_seconds'],
        'ci_timeout_minutes': 120,
    },
    'default-quota': {
        'entrypoint': 'experiments/object-capacity/run.py',
        'profile': 'default-quota',
        'quota_bytes': 10 * GIB,
        'page_count': CACHE_PAGES,
        'minimum_user_bytes_exclusive': 9 * GIB,
        'maximum_metadata_tail_tables': 64,
        'bulk_rows_maximum': 512,
        'original_executes': 'derived_from_actual_fixed_page_boundary_progression',
        'extra_page_rejections': 1,
        'startup_free_bytes': BOUNDS['default_quota_startup_free_bytes'],
        'run_seconds': DEADLINES['default_quota_run_seconds'],
        'ci_timeout_minutes': 240,
    },
}

NEGATIVE_CONTROLS = (
    'missing-original-request', 'missing-slow-response', 'changed-request-identity',
    'changed-original-random-result', 'changed-one-blob', 'excess-payload-get',
    'excess-target-put', 'excess-local-image', 'late-control-response',
    'hot-query-restored-image', 'recovery-permit-never-returned', 'changed-budget',
    'helper-substituted-for-daemon', 'wrong-daemon-pid', 'no-kernel-group-oom',
    'controller-kill-substituted-for-oom', 'only-filler-enospc', 'unrelated-fd-enospc',
    'changed-head-fault-cut', 'removed-original-unknown', 'replayed-original-execute',
    'reused-worker-identity', 'surviving-cache', 'unreaped-owned-process',
    'wrong-binary-or-native-archive', 'changed-frozen-source', 'missing-resource-samples',
    'default-quota-shrunk', 'sparse-or-repeated-capacity-input', 'missing-capacity-ack',
    'missing-quota-tail', 'missing-over-quota-attempt',
    'changed-capacity-page-count', 'changed-quota-authority',
)
POSITIVE_CONTROLS = ('irrelevant-summary-changed', 'bounded-s2-prepermit-metadata-gets')

PLAN = {
    'schema': 1,
    'contract': 'resource-recovery-stress-v1',
    'profiles': ('permits-v1', 'daemon-faults-v1', 'capacity-gib1-v1',
                 'capacity-default-quota-v1'),
    'seed': {'blob_bytes': BLOB_BYTES, 'batch_rows': SEED_BATCH_ROWS,
             'batches': SEED_BATCHES, 'user_bytes': SEED_USER_BYTES,
             'original_acknowledgements': SEED_ACKS},
    'scopes': SCOPES,
    'principals': PRINCIPALS,
    'worker_instances': WORKER_INSTANCES,
    'permit_cases': PERMIT_CASES,
    'permit_probes': PERMIT_PROBES,
    'restore_phases': RESTORE_PHASES,
    's2_prepermit_metadata': S2_PREPERMIT_METADATA,
    'fault_cases': FAULT_CASES,
    'deadlines': DEADLINES,
    'admission': ADMISSION,
    'transport': TRANSPORT,
    'output': OUTPUT,
    'restore': RESTORE,
    'kernel': KERNEL,
    'bounds': BOUNDS,
    'capacity': CAPACITY,
    'negative_controls': NEGATIVE_CONTROLS,
    'positive_controls': POSITIVE_CONTROLS,
    'actual_status': 'NOT_RUN',
    'aws_standard': 'NOT_RUN',
    'device_cold_cache': 'NOT_RUN',
    'production_slo_passed': False,
}
