//! Ordered HTTP projections used by maintenance identity hashes.
//!
//! Keep field order identical to the strict public types. No floating-point
//! round trip or field-name heuristic decides which integers are decimal text.

use serde::Serialize;

/// Enforce the persisted record budget using its actual numeric HEAD encoding.
/// This is deliberately distinct from the decimal-string HTTP projection below.
pub(crate) fn bounded<T: Serialize>(
    value: &T,
    maximum: usize,
) -> Result<(), crate::format::FormatError> {
    let bytes = serde_json::to_vec(value).expect("typed maintenance record serializes");
    if bytes.len() <= maximum {
        Ok(())
    } else {
        Err(crate::format::FormatError::Limit)
    }
}

use crate::format::{
    digest, NamedCreation, NamedDeletion, NamedDeletionKind, Retention, Scope, SnapshotLimits,
    SnapshotPoint, SnapshotRef, Window,
};
use crate::maintenance_format::*;
use crate::owner_format::{OwnerMode, OwnerNonces, PrepareOwnerInput};
use crate::snapshot_records::PrepareSnapshotInput;

fn decimal(value: &u64) -> String {
    value.to_string()
}

fn optional_decimal(value: &Option<u64>) -> Option<String> {
    value.map(|value| value.to_string())
}

fn same<T: Clone>(value: &T) -> T {
    value.clone()
}

macro_rules! projection {
    ($name:ident from $source:ty { $( $field:ident : $target:ty => $convert:path ),* $(,)? }) => {
        #[derive(Serialize)]
        struct $name { $( $field: $target, )* }

        impl From<&$source> for $name {
            fn from(value: &$source) -> Self {
                Self { $( $field: $convert(&value.$field), )* }
            }
        }
    };
}

projection!(Policy from MaintenancePolicy {
    version: u32 => same,
    creator: String => decimal,
    close_full: bool => same,
    capture_every_closed_windows: Option<String> => optional_decimal,
    keep_last_managed_points: u32 => same,
    compact_every_closed_windows: Option<String> => optional_decimal,
    gc: bool => same,
    sweep_interval_ms: String => decimal,
    owner_policy_digest: Option<String> => same,
    activate_after_compaction: bool => same,
    max_allocated_generations: String => decimal,
    max_snapshot_attempts: String => decimal,
    max_activation_attempts: String => decimal,
    step_timeout_ms: String => decimal,
    recovery_timeout_ms: String => decimal,
});

projection!(ScopeProjection from Scope {
    deployment: String => decimal,
    tenant: String => decimal,
    database: String => decimal,
    incarnation: String => decimal,
    generation: String => decimal,
});

projection!(Reference from IntentRef {
    policy_epoch: String => decimal,
    intent_serial: String => decimal,
    intent_hash: String => same,
});

projection!(SnapshotReference from SnapshotRef {
    creator: String => decimal,
    operation: String => decimal,
    capture_serial: String => decimal,
    descriptor_hash: String => same,
});

projection!(SnapshotInput from PrepareSnapshotInput {
    creator: String => decimal,
    operation: String => decimal,
    expected_revision: String => decimal,
    expected_head_serial: String => decimal,
    label: String => same,
});

projection!(Point from SnapshotPoint {
    data_root: String => same,
    page_count: u32 => same,
    sequence: String => decimal,
    source_revision: String => decimal,
});

projection!(Limits from SnapshotLimits {
    max_points: u32 => same,
    max_logical_bytes: String => decimal,
});

projection!(WindowProjection from Window {
    epoch: String => decimal,
    root: String => same,
    count: u32 => same,
    result_bytes: String => decimal,
});

projection!(RetentionProjection from Retention {
    max_entries: u32 => same,
    max_result_bytes: String => decimal,
});

projection!(Cursor from GcCursor {
    round: String => decimal,
    through_generation: String => decimal,
    generation: String => decimal,
    after: Option<String> => same,
    at_round_end: bool => same,
});

projection!(Nonces from OwnerNonces {
    claim: String => decimal,
    cancel: String => decimal,
    activate: String => decimal,
    abort: String => decimal,
});

projection!(OwnerInput from PrepareOwnerInput {
    creator: String => decimal,
    operation: String => decimal,
    expected_revision: String => decimal,
    expected_head_serial: String => decimal,
    mode: OwnerMode => same,
    target_worker: String => decimal,
    nonces: Nonces => Nonces::from,
});

projection!(Creation from NamedCreation {
    creator: String => decimal,
    operation: String => decimal,
    name_hash: String => same,
    descriptor_hash: String => same,
});

projection!(Deletion from NamedDeletion {
    kind: NamedDeletionKind => same,
    principal: String => decimal,
    operation: String => decimal,
    expected_name_revision: String => decimal,
    expected_head_revision: Option<String> => optional_decimal,
    nonce: String => decimal,
    descriptor_hash: String => same,
});

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Retirement {
    Direct,
    Named {
        creation: Creation,
        deletion: Box<Deletion>,
    },
}

impl From<&RetirementSource> for Retirement {
    fn from(value: &RetirementSource) -> Self {
        match value {
            RetirementSource::Direct {} => Self::Direct,
            RetirementSource::Named { creation, deletion } => Self::Named {
                creation: Creation::from(creation),
                deletion: Box::new(Deletion::from(deletion)),
            },
        }
    }
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Action {
    CloseFull,
    Capture,
    Release { reference: SnapshotReference },
    Compact,
    GcPage,
    OwnerActivate,
    RetireStorage { source: Retirement },
}

impl From<&MaintenanceAction> for Action {
    fn from(value: &MaintenanceAction) -> Self {
        match value {
            MaintenanceAction::CloseFull {} => Self::CloseFull,
            MaintenanceAction::Capture {} => Self::Capture,
            MaintenanceAction::Release { reference } => Self::Release {
                reference: SnapshotReference::from(reference),
            },
            MaintenanceAction::Compact {} => Self::Compact,
            MaintenanceAction::GcPage {} => Self::GcPage,
            MaintenanceAction::OwnerActivate {} => Self::OwnerActivate,
            MaintenanceAction::RetireStorage { source } => Self::RetireStorage {
                source: Retirement::from(source),
            },
        }
    }
}

projection!(Admission from AcceptMaintenance {
    expected_head_serial: String => decimal,
    policy_epoch: String => decimal,
    mode: MaintenanceMode => same,
    action: Action => Action::from,
});

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Payload {
    CloseFull {
        request_epoch: String,
        window: WindowProjection,
        retention: RetentionProjection,
        nonce: String,
    },
    Capture {
        input: SnapshotInput,
        point: Point,
        limits: Limits,
        trigger_epoch: Option<String>,
    },
    Release {
        reference: SnapshotReference,
    },
    Compact {
        plan_serial: String,
        source: String,
        target: String,
        basis_hash: String,
        trigger_epoch: String,
        adoption: Option<CopyAdoption>,
    },
    GcPage {
        cursor: Cursor,
    },
    OwnerActivate {
        input: OwnerInput,
        owner_policy_digest: String,
    },
    RetireStorage {
        source: Retirement,
    },
}

impl From<&OriginalWork> for Payload {
    fn from(value: &OriginalWork) -> Self {
        match value {
            OriginalWork::CloseFull {
                request_epoch,
                window,
                retention,
                nonce,
            } => Self::CloseFull {
                request_epoch: decimal(request_epoch),
                window: WindowProjection::from(window),
                retention: RetentionProjection::from(retention),
                nonce: decimal(nonce),
            },
            OriginalWork::Capture {
                input,
                point,
                limits,
                trigger_epoch,
            } => Self::Capture {
                input: SnapshotInput::from(input),
                point: Point::from(point),
                limits: Limits::from(limits),
                trigger_epoch: optional_decimal(trigger_epoch),
            },
            OriginalWork::Release { reference } => Self::Release {
                reference: SnapshotReference::from(reference),
            },
            OriginalWork::Compact {
                plan_serial,
                source,
                target,
                basis_hash,
                trigger_epoch,
                adoption,
            } => Self::Compact {
                plan_serial: decimal(plan_serial),
                source: decimal(source),
                target: decimal(target),
                basis_hash: basis_hash.clone(),
                trigger_epoch: decimal(trigger_epoch),
                adoption: adoption.clone(),
            },
            OriginalWork::GcPage { cursor } => Self::GcPage {
                cursor: Cursor::from(cursor),
            },
            OriginalWork::OwnerActivate {
                input,
                owner_policy_digest,
            } => Self::OwnerActivate {
                input: OwnerInput::from(input),
                owner_policy_digest: owner_policy_digest.clone(),
            },
            OriginalWork::RetireStorage { source } => Self::RetireStorage {
                source: Retirement::from(source),
            },
        }
    }
}

projection!(Original from OriginalIntent {
    admission: Admission => Admission::from,
    accepted_revision: String => decimal,
    payload: Payload => Payload::from,
});

#[derive(Serialize)]
struct Identity {
    scope: ScopeProjection,
    policy_epoch: String,
    intent_serial: String,
    policy_digest: String,
    original: Original,
}

/// Canonical policy bytes exclude the domain separator; field order is fixed.
pub fn canonical_policy(policy: &MaintenancePolicy) -> Vec<u8> {
    serde_json::to_vec(&Policy::from(policy)).expect("typed maintenance policy serializes")
}

/// The full immutable original admission, including its derived bounded input.
pub fn canonical_original(original: &OriginalIntent) -> Vec<u8> {
    serde_json::to_vec(&Original::from(original)).expect("typed maintenance original serializes")
}

pub fn policy_digest(policy: &MaintenancePolicy) -> String {
    let mut bytes = b"SCAPMAINTENANCEPOLICY1\0".to_vec();
    bytes.extend(canonical_policy(policy));
    digest(&bytes)
}

/// Scope, both reference counters, policy commitment and the complete original.
/// The eventual intent hash and changing work phase are deliberately excluded.
pub fn intent_digest(
    scope: &Scope,
    policy_epoch: u64,
    intent_serial: u64,
    policy_digest: &str,
    original: &OriginalIntent,
) -> String {
    let identity = Identity {
        scope: ScopeProjection::from(scope),
        policy_epoch: decimal(&policy_epoch),
        intent_serial: decimal(&intent_serial),
        policy_digest: policy_digest.to_owned(),
        original: Original::from(original),
    };
    let mut bytes = b"SCAPMAINTENANCE1\0".to_vec();
    bytes.extend(serde_json::to_vec(&identity).expect("typed maintenance identity serializes"));
    digest(&bytes)
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Work {
    CloseFull,
    Capture,
    Release,
    Compact,
    GcPage { phase: Phase },
    OwnerActivate,
    RetireStorage,
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Phase {
    Discover,
    Batch { batch_serial: String },
}

impl From<&MaintenanceWork> for Work {
    fn from(value: &MaintenanceWork) -> Self {
        match value {
            MaintenanceWork::CloseFull {} => Self::CloseFull,
            MaintenanceWork::Capture {} => Self::Capture,
            MaintenanceWork::Release {} => Self::Release,
            MaintenanceWork::Compact {} => Self::Compact,
            MaintenanceWork::GcPage { phase } => Self::GcPage {
                phase: match phase {
                    GcPhase::Discover {} => Phase::Discover,
                    GcPhase::Batch { batch_serial } => Phase::Batch {
                        batch_serial: decimal(batch_serial),
                    },
                },
            },
            MaintenanceWork::OwnerActivate {} => Self::OwnerActivate,
            MaintenanceWork::RetireStorage {} => Self::RetireStorage,
        }
    }
}

projection!(Intent from MaintenanceIntent {
    reference: Reference => Reference::from,
    original: Original => Original::from,
    work: Work => Work::from,
});

projection!(Receipt from MaintenanceReceipt {
    reference: Reference => Reference::from,
    terminal_serial: String => decimal,
    outcome: MaintenanceOutcome => same,
});

projection!(Progress from MaintenanceProgress {
    closed_through_epoch: String => decimal,
    captured_through_epoch: String => decimal,
    compacted_through_epoch: String => decimal,
    snapshot_attempts: String => decimal,
    activation_attempts: String => decimal,
    need_activation: bool => same,
    gc: Cursor => Cursor::from,
});

#[derive(Serialize)]
struct Slot {
    version: u32,
    policy_epoch: String,
    policy: Policy,
    policy_digest: String,
    enabled: bool,
    issued_through: String,
    pending: Option<Intent>,
    last: Option<Receipt>,
    progress: Progress,
    managed_snapshots: Vec<SnapshotReference>,
}

/// The service status slot uses the same field types and order as identity
/// canonicalization. Parsing these bytes as a JSON value loses no u64 bits.
pub fn canonical_maintenance(maintenance: &Maintenance) -> Vec<u8> {
    let slot = Slot {
        version: maintenance.version,
        policy_epoch: decimal(&maintenance.policy_epoch),
        policy: Policy::from(&maintenance.policy),
        policy_digest: maintenance.policy_digest.clone(),
        enabled: maintenance.enabled,
        issued_through: decimal(&maintenance.issued_through),
        pending: maintenance.pending.as_ref().map(Intent::from),
        last: maintenance.last.as_ref().map(Receipt::from),
        progress: Progress::from(&maintenance.progress),
        managed_snapshots: maintenance
            .managed_snapshots
            .iter()
            .map(SnapshotReference::from)
            .collect(),
    };
    serde_json::to_vec(&slot).expect("typed maintenance status serializes")
}
