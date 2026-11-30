"""Design-only bounds. No production controller or real-runtime result lives here."""

NAME = 'continuous-maintenance-head10-design-v1'
STATUS = 'DESIGN_NOT_IMPLEMENTED'

MODEL = {
    'controllers': 2,
    'original_accepts': 2,
    'intent_identities': 1,
    'policy_changes': 1,
    'controller_crashes': 1,
    'events': 9,
    'histories': 15120,
    'generations': 3,
    'retained_roots': 2,
    'page_items': 2,
    'gc_actions': 64,
    'report_bytes': 1024 * 1024,
}

PROPOSED_LIMITS = {
    'policy_bytes': 4096,
    'maintenance_slot_bytes': 32768,
    'head_bytes': 256 * 1024,
    'managed_points': 64,
    'gc_page_items': 32,
    'fleet_scopes': 128,
    'fleet_workers': 256,
    'fleet_policy_bytes': 65536,
    'fleet_ticks': 8,
    'tenant_ticks': 4,
    'shared_recoveries': 1,
    'tick_http_calls': 8,
    'tick_mutations': 1,
    'request_bytes': 16384,
    'response_bytes': 65536,
    'tick_seconds': 30,
    'recovery_seconds': 1800,
}

# This is an implementation-independent draft envelope, not an executable load
# plan. Exact operation/fault transcripts must be frozen before any actual run.
ACTUAL_DRAFT = {
    'status': 'NOT_RUN',
    'transcript': 'NOT_FROZEN',
    'scopes': 4,
    'tenants': 2,
    'controllers': 2,
    'service_processes_minimum': 2,
    'full_windows_per_scope': 6,
    'entries_per_window': 16,
    'original_executes': 384,
    'seed_logical_bytes_per_scope': 8 * 1024**2,
    'managed_points_retained': 2,
    'run_seconds': 1800,
    's3_requests': 100000,
    'management_posts': 8192,
    'evidence_bytes': 4 * 1024**3,
    'backend_bytes': 512 * 1024**2,
    'startup_free_bytes': 8 * 1024**3,
    'runtime_free_bytes': 3 * 1024**3,
    'automatic_rerun': False,
    'aws_standard': 'NOT_RUN',
    'production_slo': 'NOT_RUN',
    'permanent_history_collection': 'NOT_IMPLEMENTED',
}

ASSUMPTIONS = (
    'Only exact authority CAS orders database effects; LIST does not.',
    'Serials are abstract non-reused ETags in this model, not S3 ETag syntax.',
    'Retired namespaces receive finitely many previously invoked PUTs.',
    'Fairness requires eventually available storage and successful bounded steps.',
    'The model has no SQL, SQLite image, IAM, sockets, threads or wall clock.',
    'A model pass does not certify production code or the drafted actual contract.',
)

COST_PARTITIONS = (
    'active_and_copy_target_payload',
    'all_retained_roots_and_request_windows',
    'retired_backlog_and_late_orphans',
    'head_and_catalogue_permanent_records',
    'owner_descriptor_and_proof_history',
    'snapshot_descriptor_and_proof_history',
    'restore_completion_and_unknown_keys',
)

COST_DENOMINATORS = (
    'all_original_execute_attempts',
    'original_acknowledged_requests',
    'all_management_http_attempts',
    'all_s3_attempts_including_configuration_and_errors',
    'request_and_response_body_bytes',
    'closed_windows',
    'completed_compactions',
    'complete_sweep_rounds',
    'actually_deleted_retired_bytes',
)
