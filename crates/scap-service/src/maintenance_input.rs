//! Strict decimal management inputs. No wire object can grant a core capability.

use scap_object::format::{NamedCreation, NamedDeletion, NamedDeletionKind};
use scap_object::maintenance as core;
use serde::{Deserialize, Deserializer};

use crate::snapshot_wire;
use crate::wire::Decimal;
use crate::Failure;

pub(crate) fn required_option<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    Option::deserialize(deserializer)
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub version: u32,
    pub creator: Decimal,
    pub close_full: bool,
    #[serde(deserialize_with = "required_option")]
    pub capture_every_closed_windows: Option<Decimal>,
    pub keep_last_managed_points: u32,
    #[serde(deserialize_with = "required_option")]
    pub compact_every_closed_windows: Option<Decimal>,
    pub gc: bool,
    pub sweep_interval_ms: Decimal,
    #[serde(deserialize_with = "required_option")]
    pub owner_policy_digest: Option<String>,
    pub activate_after_compaction: bool,
    pub max_allocated_generations: Decimal,
    pub max_snapshot_attempts: Decimal,
    pub max_activation_attempts: Decimal,
    pub step_timeout_ms: Decimal,
    pub recovery_timeout_ms: Decimal,
}

impl Policy {
    pub fn native(&self) -> Result<core::MaintenancePolicy, Failure> {
        let value = core::MaintenancePolicy {
            version: self.version,
            creator: self.creator.0,
            close_full: self.close_full,
            capture_every_closed_windows: self.capture_every_closed_windows.map(|v| v.0),
            keep_last_managed_points: self.keep_last_managed_points,
            compact_every_closed_windows: self.compact_every_closed_windows.map(|v| v.0),
            gc: self.gc,
            sweep_interval_ms: self.sweep_interval_ms.0,
            owner_policy_digest: self.owner_policy_digest.clone(),
            activate_after_compaction: self.activate_after_compaction,
            max_allocated_generations: self.max_allocated_generations.0,
            max_snapshot_attempts: self.max_snapshot_attempts.0,
            max_activation_attempts: self.max_activation_attempts.0,
            step_timeout_ms: self.step_timeout_ms.0,
            recovery_timeout_ms: self.recovery_timeout_ms.0,
        };
        value.validate().map_err(|_| Failure::new("INVALID"))?;
        Ok(value)
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Reference {
    pub policy_epoch: Decimal,
    pub intent_serial: Decimal,
    pub intent_hash: String,
}

impl Reference {
    pub fn native(&self) -> Result<core::IntentRef, Failure> {
        let value = core::IntentRef {
            policy_epoch: self.policy_epoch.0,
            intent_serial: self.intent_serial.0,
            intent_hash: self.intent_hash.clone(),
        };
        value.validate().map_err(|_| Failure::new("INVALID"))?;
        Ok(value)
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Adoption {
    None {},
    Copy { plan_serial: Decimal },
    Sweep { batch_serial: Decimal },
}

impl Adoption {
    fn native(&self) -> Result<core::MaintenanceAdoption, Failure> {
        match self {
            Self::None {} => Ok(core::MaintenanceAdoption::None {}),
            Self::Copy { plan_serial } => {
                nonzero(plan_serial.0)?;
                Ok(core::MaintenanceAdoption::Copy {
                    plan_serial: plan_serial.0,
                })
            }
            Self::Sweep { batch_serial } => {
                nonzero(batch_serial.0)?;
                Ok(core::MaintenanceAdoption::Sweep {
                    batch_serial: batch_serial.0,
                })
            }
        }
    }
}

fn nonzero(value: u64) -> Result<(), Failure> {
    if value == 0 {
        Err(Failure::new("INVALID"))
    } else {
        Ok(())
    }
}

pub fn configuration(
    expected_head_serial: Decimal,
    expected_policy_epoch: Option<Decimal>,
    policy: &Policy,
    enabled: bool,
    initial_snapshot_limits: &Option<snapshot_wire::Limits>,
    adoption: &Adoption,
) -> Result<core::ConfigureMaintenance, Failure> {
    nonzero(expected_head_serial.0)?;
    if let Some(epoch) = expected_policy_epoch {
        nonzero(epoch.0)?;
    }
    Ok(core::ConfigureMaintenance {
        expected_head_serial: expected_head_serial.0,
        expected_policy_epoch: expected_policy_epoch.map(|v| v.0),
        policy: policy.native()?,
        enabled,
        initial_snapshot_limits: initial_snapshot_limits
            .as_ref()
            .map(snapshot_wire::Limits::native)
            .transpose()?,
        adoption: adoption.native()?,
    })
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Creation {
    pub creator: Decimal,
    pub operation: Decimal,
    pub name_hash: String,
    pub descriptor_hash: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Deletion {
    pub kind: NamedDeletionKind,
    pub principal: Decimal,
    pub operation: Decimal,
    pub expected_name_revision: Decimal,
    #[serde(deserialize_with = "required_option")]
    pub expected_head_revision: Option<Decimal>,
    pub nonce: Decimal,
    pub descriptor_hash: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Retirement {
    Direct {},
    Named {
        creation: Creation,
        deletion: Deletion,
    },
}

impl Retirement {
    fn native(&self) -> core::RetirementSource {
        match self {
            Self::Direct {} => core::RetirementSource::Direct {},
            Self::Named { creation, deletion } => core::RetirementSource::Named {
                creation: NamedCreation {
                    creator: creation.creator.0,
                    operation: creation.operation.0,
                    name_hash: creation.name_hash.clone(),
                    descriptor_hash: creation.descriptor_hash.clone(),
                },
                deletion: NamedDeletion {
                    kind: deletion.kind.clone(),
                    principal: deletion.principal.0,
                    operation: deletion.operation.0,
                    expected_name_revision: deletion.expected_name_revision.0,
                    expected_head_revision: deletion.expected_head_revision.map(|v| v.0),
                    nonce: deletion.nonce.0,
                    descriptor_hash: deletion.descriptor_hash.clone(),
                },
            },
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Work {
    CloseFull {},
    Capture {},
    Release { reference: snapshot_wire::Reference },
    Compact {},
    GcPage {},
    OwnerActivate {},
    RetireStorage { source: Retirement },
}

impl Work {
    fn native(&self) -> Result<core::MaintenanceAction, Failure> {
        Ok(match self {
            Self::CloseFull {} => core::MaintenanceAction::CloseFull {},
            Self::Capture {} => core::MaintenanceAction::Capture {},
            Self::Release { reference } => core::MaintenanceAction::Release {
                reference: reference.native()?,
            },
            Self::Compact {} => core::MaintenanceAction::Compact {},
            Self::GcPage {} => core::MaintenanceAction::GcPage {},
            Self::OwnerActivate {} => core::MaintenanceAction::OwnerActivate {},
            Self::RetireStorage { source } => core::MaintenanceAction::RetireStorage {
                source: source.native(),
            },
        })
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Accept {
    pub expected_head_serial: Decimal,
    pub policy_epoch: Decimal,
    pub mode: core::MaintenanceMode,
    pub action: Work,
}

impl Accept {
    pub fn native(&self) -> Result<core::AcceptMaintenance, Failure> {
        let value = core::AcceptMaintenance {
            expected_head_serial: self.expected_head_serial.0,
            policy_epoch: self.policy_epoch.0,
            mode: self.mode,
            action: self.action.native()?,
        };
        value.validate().map_err(|_| Failure::new("INVALID"))?;
        Ok(value)
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Step {
    CloseFull {},
    Capture {},
    Release {},
    CompactCopy {},
    CompactPromote {},
    GcDiscover {},
    GcDispose {},
    OwnerPrepare {},
    OwnerClaim { expected_worker_instance: Decimal },
    OwnerResume { expected_worker_instance: Decimal },
    RetireStorage {},
}

impl Step {
    pub fn expected_worker(&self) -> Option<u64> {
        match self {
            Self::OwnerClaim {
                expected_worker_instance,
            }
            | Self::OwnerResume {
                expected_worker_instance,
            } => Some(expected_worker_instance.0),
            _ => None,
        }
    }

    pub fn recovery(&self) -> bool {
        matches!(
            self,
            Self::CompactCopy {}
                | Self::GcDiscover {}
                | Self::GcDispose {}
                | Self::OwnerResume { .. }
        )
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CancelTarget {
    Accepted { intent: Reference },
    Admission { input: Accept },
}

pub fn cancellation(
    expected_head_serial: Decimal,
    target: &CancelTarget,
    pause_after: bool,
) -> Result<core::CancelMaintenance, Failure> {
    nonzero(expected_head_serial.0)?;
    let target = match target {
        CancelTarget::Accepted { intent } => core::CancelTarget::Accepted {
            intent: intent.native()?,
        },
        CancelTarget::Admission { input } => core::CancelTarget::Admission {
            input: input.native()?,
        },
    };
    Ok(core::CancelMaintenance {
        expected_head_serial: expected_head_serial.0,
        target,
        pause_after,
    })
}

#[cfg(test)]
#[path = "maintenance_input/tests.rs"]
mod tests;
