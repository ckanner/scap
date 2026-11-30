//! Explicit policy and exact, restartable maintenance on the HEAD authority.
//!
//! An observed state is not an ACK for an earlier HTTP request. Each call
//! makes at most its own original-ETag publication and never retargets it.

pub use crate::maintenance_canonical::{
    canonical_maintenance, canonical_original, canonical_policy, intent_digest, policy_digest,
};
pub use crate::maintenance_format::{
    AcceptMaintenance, AdvanceStep, CancelMaintenance, CancelTarget, ConfigureMaintenance,
    CopyAdoption, GcCursor, GcPhase, IntentRef, Maintenance, MaintenanceAction,
    MaintenanceAdoption, MaintenanceIntent, MaintenanceMode, MaintenanceOutcome, MaintenancePolicy,
    MaintenanceProgress, MaintenanceReceipt, MaintenanceWork, OriginalIntent, OriginalWork,
    RetirementSource, MAX_MAINTENANCE_BYTES, MAX_MAINTENANCE_POLICY_BYTES,
    MAX_MAINTENANCE_RECOVERY_MS, MAX_MAINTENANCE_STEP_MS,
};

use std::time::Instant;

use crate::format::{FormatError, Head, Lifecycle, NamedDeletionKind};
use crate::head_publication::PreparedHead;
use crate::{Database, Error, Snapshot};

#[path = "maintenance_control.rs"]
mod control;
#[path = "maintenance_decision.rs"]
mod decision;
#[path = "maintenance_owner.rs"]
mod owner;
#[path = "maintenance_short.rs"]
mod short;
#[path = "maintenance_storage.rs"]
mod storage;

pub(crate) use owner::{owner_transition, OwnerAccess};
pub(crate) use short::{captured, released, snapshot_transition, snapshot_unmanaged_transition};
pub(crate) use storage::{empty_gc_page, technical_effect, technical_publication};

pub(crate) struct MaintenanceCancellation {
    reference: IntentRef,
    expected_head_serial: u64,
    pause_after: bool,
}

pub(super) struct VerifiedMaintenanceTransition {
    base: Snapshot,
    next: Head,
}

/// Only maintenance admission creates this capability. Storage/snapshot/owner
/// modules must recheck it against each fresh HEAD used by their old algorithm.
pub(crate) struct MaintenancePermit {
    reference: IntentRef,
    step: AdvanceStep,
}

impl MaintenancePermit {
    fn new(head: &Head, reference: &IntentRef, step: AdvanceStep) -> Result<Self, Error> {
        let permit = Self {
            reference: reference.clone(),
            step,
        };
        permit.check(head, &permit.step)?;
        Ok(permit)
    }

    pub(crate) fn check(
        &self,
        head: &Head,
        step: &AdvanceStep,
    ) -> Result<MaintenanceIntent, Error> {
        if self.step != *step {
            return Err(Error::Conflict);
        }
        let intent = original(head, &self.reference)?;
        let matches = matches!(
            (&intent.work, step),
            (MaintenanceWork::CloseFull {}, AdvanceStep::CloseFull {})
                | (MaintenanceWork::Capture {}, AdvanceStep::Capture {})
                | (MaintenanceWork::Release {}, AdvanceStep::Release {})
                | (
                    MaintenanceWork::Compact {},
                    AdvanceStep::CompactCopy {} | AdvanceStep::CompactPromote {},
                )
                | (
                    MaintenanceWork::GcPage {
                        phase: GcPhase::Discover {},
                    },
                    AdvanceStep::GcDiscover {},
                )
                | (
                    MaintenanceWork::GcPage {
                        phase: GcPhase::Batch { .. },
                    },
                    AdvanceStep::GcDispose {},
                )
                | (
                    MaintenanceWork::OwnerActivate {},
                    AdvanceStep::OwnerPrepare {}
                        | AdvanceStep::OwnerClaim { .. }
                        | AdvanceStep::OwnerResume { .. },
                )
                | (
                    MaintenanceWork::RetireStorage {},
                    AdvanceStep::RetireStorage {}
                )
        );
        if !matches {
            return Err(Error::Conflict);
        }
        let exact_admission = matches!(
            intent.work,
            MaintenanceWork::CloseFull {}
                | MaintenanceWork::Capture {}
                | MaintenanceWork::Release {}
                | MaintenanceWork::RetireStorage {}
        ) || (matches!(intent.work, MaintenanceWork::OwnerActivate {})
            && !head.owner_plan.as_ref().is_some_and(|plan| plan.pending()));
        if exact_admission
            && (head.head_serial != intent.reference.intent_serial
                || head.revision != intent.original.accepted_revision)
        {
            return Err(Error::Conflict);
        }
        Ok(intent)
    }
}

pub(crate) fn mutation_access(
    head: &Head,
    permit: Option<&MaintenancePermit>,
    step: &AdvanceStep,
) -> Result<(), Error> {
    match permit {
        Some(permit) => permit.check(head, step).map(|_| ()),
        None => legacy_mutation(head),
    }
}

impl VerifiedMaintenanceTransition {
    pub(super) fn into_parts(self) -> (Snapshot, Head) {
        (self.base, self.next)
    }
}

fn prepared(
    database: &Database,
    base: &Snapshot,
    next: &Head,
    deadline: Instant,
) -> Result<PreparedHead, Error> {
    let candidate = VerifiedMaintenanceTransition {
        base: base.clone(),
        next: next.clone(),
    };
    PreparedHead::maintenance(database, candidate, deadline)
}

fn publish(
    database: &Database,
    base: &Snapshot,
    next: &Head,
    deadline: Instant,
) -> Result<(), Error> {
    let candidate = prepared(database, base, next, deadline)?;
    database.publish_healthy(candidate)
}

fn technical_next(head: &Head) -> Result<Head, Error> {
    let mut next = head.clone();
    next.head_serial = next.head_serial.checked_add(1).ok_or(Error::Limit)?;
    Ok(next)
}

fn slot(head: &Head) -> Result<&Maintenance, Error> {
    head.maintenance.as_ref().ok_or(Error::Fenced)
}

fn slot_mut(head: &mut Head) -> Result<&mut Maintenance, Error> {
    head.maintenance.as_mut().ok_or(Error::Fenced)
}

fn pending(head: &Head) -> Option<&MaintenanceIntent> {
    head.maintenance
        .as_ref()
        .and_then(|maintenance| maintenance.pending.as_ref())
}

fn original(head: &Head, reference: &IntentRef) -> Result<MaintenanceIntent, Error> {
    reference.validate().map_err(Error::Format)?;
    pending(head)
        .filter(|intent| intent.reference == *reference)
        .cloned()
        .ok_or(Error::Conflict)
}

fn admin(database: &Database, principal: u64, deadline: Instant) -> Result<Snapshot, Error> {
    let base = database.read_head(deadline)?;
    Database::permission(&base.head, principal, false, false, true)?;
    if base.head.lifecycle == Lifecycle::Provisioning {
        return Err(Error::Lifecycle);
    }
    Ok(base)
}

fn end(
    next: &mut Head,
    original: &MaintenanceIntent,
    outcome: MaintenanceOutcome,
) -> Result<(), Error> {
    let terminal_serial = next.head_serial;
    let maintenance = slot_mut(next)?;
    if maintenance.pending.as_ref() != Some(original) {
        return Err(Error::Conflict);
    }
    maintenance.pending = None;
    maintenance.last = Some(MaintenanceReceipt {
        reference: original.reference.clone(),
        terminal_serial,
        outcome,
    });
    Ok(())
}

pub(crate) fn legacy_mutation(head: &Head) -> Result<(), Error> {
    if head.maintenance.is_some() {
        Err(Error::Fenced)
    } else {
        Ok(())
    }
}

pub(crate) fn no_pending(head: &Head) -> Result<(), Error> {
    if pending(head).is_some() {
        Err(Error::Fenced)
    } else {
        Ok(())
    }
}

pub(crate) fn allow_business(head: &Head) -> Result<(), Error> {
    match pending(head).map(|intent| &intent.work) {
        None | Some(MaintenanceWork::GcPage { .. }) => Ok(()),
        _ => Err(Error::Fenced),
    }
}

pub(crate) fn allow_quota(head: &Head) -> Result<(), Error> {
    match pending(head).map(|intent| &intent.work) {
        None | Some(MaintenanceWork::GcPage { .. }) => Ok(()),
        Some(MaintenanceWork::OwnerActivate {})
            if head.owner_plan.as_ref().is_some_and(|plan| plan.pending()) =>
        {
            Ok(())
        }
        _ => Err(Error::Fenced),
    }
}

/// Ordinary and group capabilities cannot create or edit a maintenance slot.
/// Pending short work permits only an ACL update; GC permits normal writes.
pub(crate) fn ordinary_transition(base: &Head, next: &Head) -> Result<(), Error> {
    if next.maintenance != base.maintenance {
        return Err(Error::Format(FormatError::Invalid));
    }
    if base.maintenance.is_none() {
        return Ok(());
    }
    if next.format != base.format || next.request_epoch != base.request_epoch {
        return Err(Error::Fenced);
    }
    let named_delete = base.lifecycle != Lifecycle::Deleted
        && next.lifecycle == Lifecycle::Deleted
        && next.creation.is_some()
        && next
            .deletion
            .as_ref()
            .is_some_and(|deletion| deletion.kind == NamedDeletionKind::Delete)
        && base.owner_epoch.checked_add(1) == Some(next.owner_epoch);
    if next.owner_instance != base.owner_instance
        || (!base.active && next.active)
        || (next.owner_epoch != base.owner_epoch && !named_delete)
    {
        return Err(Error::Fenced);
    }
    let Some(intent) = pending(base) else {
        return Ok(());
    };
    if matches!(intent.work, MaintenanceWork::GcPage { .. }) {
        if next.lifecycle != base.lifecycle || next.deletion != base.deletion {
            return Err(Error::Fenced);
        }
        return Ok(());
    }
    let mut allowed = base.clone();
    allowed.revision = next.revision;
    allowed.head_serial = next.head_serial;
    allowed.transition = next.transition.clone();
    allowed.policy = next.policy.clone();
    allowed.auth_epoch = next.auth_epoch;
    if matches!(intent.work, MaintenanceWork::OwnerActivate {})
        && base.owner_plan.as_ref().is_some_and(|plan| plan.pending())
    {
        allowed.quota = next.quota.clone();
    }
    if allowed != *next {
        return Err(Error::Fenced);
    }
    Ok(())
}

#[cfg(test)]
#[path = "maintenance_tests.rs"]
pub(crate) mod tests;
