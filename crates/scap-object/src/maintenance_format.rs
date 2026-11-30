//! Bounded, exact maintenance identities for HEAD10.
//!
//! Persisted integers use the HEAD codec. The public canonical projection in
//! `canonical` is a separate codec: each u64 is a decimal string on HTTP.

use serde::{Deserialize, Deserializer, Serialize};

use crate::format::{
    FormatError, NamedCreation, NamedDeletion, Retention, SnapshotLimits, SnapshotPoint,
    SnapshotRef, Window,
};
use crate::owner_format::PrepareOwnerInput;
use crate::snapshot_records::PrepareSnapshotInput;

pub const MAX_MAINTENANCE_POLICY_BYTES: usize = 4096;
pub const MAX_MAINTENANCE_BYTES: usize = 32 * 1024;
pub const MAX_MAINTENANCE_STEP_MS: u64 = 30_000;
pub const MAX_MAINTENANCE_RECOVERY_MS: u64 = 1_800_000;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaintenancePolicy {
    pub version: u32,
    pub creator: u64,
    pub close_full: bool,
    #[serde(deserialize_with = "required_option")]
    pub capture_every_closed_windows: Option<u64>,
    pub keep_last_managed_points: u32,
    #[serde(deserialize_with = "required_option")]
    pub compact_every_closed_windows: Option<u64>,
    pub gc: bool,
    pub sweep_interval_ms: u64,
    #[serde(deserialize_with = "required_option")]
    pub owner_policy_digest: Option<String>,
    pub activate_after_compaction: bool,
    pub max_allocated_generations: u64,
    pub max_snapshot_attempts: u64,
    pub max_activation_attempts: u64,
    pub step_timeout_ms: u64,
    pub recovery_timeout_ms: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IntentRef {
    pub policy_epoch: u64,
    pub intent_serial: u64,
    pub intent_hash: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Maintenance {
    pub version: u32,
    pub policy_epoch: u64,
    pub policy: MaintenancePolicy,
    pub policy_digest: String,
    pub enabled: bool,
    pub issued_through: u64,
    #[serde(deserialize_with = "required_option")]
    pub pending: Option<MaintenanceIntent>,
    #[serde(deserialize_with = "required_option")]
    pub last: Option<MaintenanceReceipt>,
    pub progress: MaintenanceProgress,
    pub managed_snapshots: Vec<SnapshotRef>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaintenanceIntent {
    pub reference: IntentRef,
    pub original: OriginalIntent,
    pub work: MaintenanceWork,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OriginalIntent {
    pub admission: AcceptMaintenance,
    pub accepted_revision: u64,
    pub payload: OriginalWork,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaintenanceReceipt {
    pub reference: IntentRef,
    pub terminal_serial: u64,
    pub outcome: MaintenanceOutcome,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MaintenanceOutcome {
    Completed,
    CancelledPastUnknown,
    CancelledAdmission,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaintenanceProgress {
    pub closed_through_epoch: u64,
    /// Only a successful capture of a full current window advances this.
    /// An explicit capture of a partially filled window gives no such credit.
    pub captured_through_epoch: u64,
    pub compacted_through_epoch: u64,
    pub snapshot_attempts: u64,
    pub activation_attempts: u64,
    pub need_activation: bool,
    pub gc: GcCursor,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GcCursor {
    pub round: u64,
    pub through_generation: u64,
    pub generation: u64,
    #[serde(deserialize_with = "required_option")]
    pub after: Option<String>,
    pub at_round_end: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigureMaintenance {
    pub expected_head_serial: u64,
    #[serde(deserialize_with = "required_option")]
    pub expected_policy_epoch: Option<u64>,
    pub policy: MaintenancePolicy,
    pub enabled: bool,
    #[serde(deserialize_with = "required_option")]
    pub initial_snapshot_limits: Option<SnapshotLimits>,
    pub adoption: MaintenanceAdoption,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MaintenanceAdoption {
    None {},
    Copy { plan_serial: u64 },
    Sweep { batch_serial: u64 },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AcceptMaintenance {
    pub expected_head_serial: u64,
    pub policy_epoch: u64,
    pub mode: MaintenanceMode,
    pub action: MaintenanceAction,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MaintenanceMode {
    Automatic,
    Explicit,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MaintenanceAction {
    CloseFull {},
    Capture {},
    Release { reference: SnapshotRef },
    Compact {},
    GcPage {},
    OwnerActivate {},
    RetireStorage { source: RetirementSource },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RetirementSource {
    Direct {},
    Named {
        creation: NamedCreation,
        deletion: NamedDeletion,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MaintenanceWork {
    CloseFull {},
    Capture {},
    Release {},
    Compact {},
    GcPage { phase: GcPhase },
    OwnerActivate {},
    RetireStorage {},
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum GcPhase {
    Discover {},
    Batch { batch_serial: u64 },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum OriginalWork {
    CloseFull {
        request_epoch: u64,
        window: Window,
        retention: Retention,
        nonce: u64,
    },
    Capture {
        input: PrepareSnapshotInput,
        point: SnapshotPoint,
        limits: SnapshotLimits,
        #[serde(deserialize_with = "required_option")]
        trigger_epoch: Option<u64>,
    },
    Release {
        reference: SnapshotRef,
    },
    Compact {
        plan_serial: u64,
        source: u64,
        target: u64,
        basis_hash: String,
        trigger_epoch: u64,
        #[serde(deserialize_with = "required_option")]
        adoption: Option<CopyAdoption>,
    },
    GcPage {
        cursor: GcCursor,
    },
    OwnerActivate {
        input: PrepareOwnerInput,
        owner_policy_digest: String,
    },
    RetireStorage {
        source: RetirementSource,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CopyAdoption {
    pub adopted_from_format: u32,
    pub original_basis_hash: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum AdvanceStep {
    CloseFull {},
    Capture {},
    Release {},
    CompactCopy {},
    CompactPromote {},
    GcDiscover {},
    GcDispose {},
    OwnerPrepare {},
    OwnerClaim { expected_worker_instance: u64 },
    OwnerResume { expected_worker_instance: u64 },
    RetireStorage {},
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CancelMaintenance {
    pub expected_head_serial: u64,
    pub target: CancelTarget,
    pub pause_after: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CancelTarget {
    Accepted { intent: IntentRef },
    Admission { input: AcceptMaintenance },
}

fn required_option<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    Option::deserialize(deserializer)
}

pub(crate) fn present_maintenance<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Maintenance>, D::Error> {
    Maintenance::deserialize(deserializer).map(Some)
}

pub(crate) fn valid(condition: bool) -> Result<(), FormatError> {
    if condition {
        Ok(())
    } else {
        Err(FormatError::Invalid)
    }
}
