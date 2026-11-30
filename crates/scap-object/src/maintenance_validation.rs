//! Static HEAD10 validation and cleanup room shared by every publication.

use std::collections::BTreeSet;

use crate::format::{
    digest, hash_valid, CopyPhase, FormatError, Head, Lifecycle, SweepDisposition,
    MAX_SNAPSHOT_POINTS,
};
use crate::maintenance_canonical::{bounded, intent_digest, policy_digest};
use crate::maintenance_format::*;
use crate::owner_format::{OwnerMode, OwnerNonces};

impl MaintenancePolicy {
    pub fn validate(&self) -> Result<(), FormatError> {
        valid(self.version == 1 && self.creator != 0)?;
        if let Some(period) = self.capture_every_closed_windows {
            valid(period != 0 && self.keep_last_managed_points != 0)?;
        }
        valid(self.keep_last_managed_points <= MAX_SNAPSHOT_POINTS)?;
        if let Some(period) = self.compact_every_closed_windows {
            valid(period != 0)?;
        }
        valid(!self.gc || self.sweep_interval_ms != 0)?;
        if let Some(hash) = &self.owner_policy_digest {
            valid(hash_valid(hash))?;
        }
        valid(!self.activate_after_compaction || self.owner_policy_digest.is_some())?;
        valid(self.max_allocated_generations != 0)?;
        valid((1..=MAX_MAINTENANCE_STEP_MS).contains(&self.step_timeout_ms))?;
        valid((1..=MAX_MAINTENANCE_RECOVERY_MS).contains(&self.recovery_timeout_ms))?;
        bounded(self, MAX_MAINTENANCE_POLICY_BYTES)
    }
}

impl IntentRef {
    pub fn validate(&self) -> Result<(), FormatError> {
        valid(self.policy_epoch != 0 && self.intent_serial != 0 && hash_valid(&self.intent_hash))
    }
}

impl AcceptMaintenance {
    pub fn validate(&self) -> Result<(), FormatError> {
        valid(self.expected_head_serial != 0 && self.policy_epoch != 0)?;
        match &self.action {
            MaintenanceAction::Release { reference } => reference.validate(),
            MaintenanceAction::RetireStorage { source } => source.validate(),
            _ => Ok(()),
        }
    }
}

impl RetirementSource {
    fn validate(&self) -> Result<(), FormatError> {
        match self {
            Self::Direct {} => Ok(()),
            Self::Named { creation, deletion } => {
                creation.validate()?;
                deletion.validate()
            }
        }
    }

    pub(crate) fn matches(&self, head: &Head) -> bool {
        match self {
            Self::Direct {} => head.creation.is_none() && head.deletion.is_none(),
            Self::Named { creation, deletion } => {
                head.creation.as_ref() == Some(creation) && head.deletion.as_ref() == Some(deletion)
            }
        }
    }
}

impl GcCursor {
    pub(crate) fn validate(&self, allocated: u64, serial: u64) -> Result<(), FormatError> {
        valid(self.round != 0 && self.round <= serial)?;
        valid(self.through_generation != 0 && self.through_generation <= allocated)?;
        valid(self.generation != 0 && self.generation <= self.through_generation)?;
        if let Some(after) = &self.after {
            valid(hash_valid(after))?;
        }
        valid(
            !self.at_round_end
                || (self.generation == self.through_generation && self.after.is_none()),
        )
    }
}

pub(crate) fn validate_head(head: &Head) -> Result<(), FormatError> {
    if !matches!(head.format, 10 | 11) {
        return valid(head.maintenance.is_none());
    }
    let slot = head.maintenance.as_ref().ok_or(FormatError::Invalid)?;
    valid(head.lifecycle != Lifecycle::Provisioning)?;
    valid(slot.version == 1 && slot.policy_epoch != 0 && slot.policy_epoch <= head.head_serial)?;
    slot.policy.validate()?;
    valid(slot.policy_digest == policy_digest(&slot.policy))?;
    valid(slot.issued_through <= head.head_serial)?;
    validate_progress(slot, head)?;
    validate_managed(slot, head)?;
    if let Some(last) = &slot.last {
        last.reference.validate()?;
        valid(last.reference.policy_epoch <= slot.policy_epoch)?;
        valid(last.reference.intent_serial <= slot.issued_through)?;
        valid(last.terminal_serial <= head.head_serial)?;
        match last.outcome {
            MaintenanceOutcome::CancelledAdmission => {
                valid(last.terminal_serial == last.reference.intent_serial)?;
            }
            _ => valid(last.terminal_serial > last.reference.intent_serial)?,
        }
    }
    if let Some(intent) = &slot.pending {
        validate_intent(intent, slot, head)?;
        if let Some(last) = &slot.last {
            valid(last.terminal_serial < intent.reference.intent_serial)?;
        }
    } else {
        // HEAD10 storage work is always owned by one durable maintenance intent.
        valid(head.storage.plan.is_none() && head.storage.sweep.is_none())?;
    }
    bounded(slot, MAX_MAINTENANCE_BYTES)?;
    valid(room(head))
}

fn validate_progress(slot: &Maintenance, head: &Head) -> Result<(), FormatError> {
    let progress = &slot.progress;
    valid(progress.closed_through_epoch == head.request_epoch - 1)?;
    valid(progress.captured_through_epoch <= head.request_epoch)?;
    valid(progress.compacted_through_epoch <= progress.closed_through_epoch)?;
    valid(progress.snapshot_attempts <= slot.policy.max_snapshot_attempts)?;
    valid(progress.activation_attempts <= slot.policy.max_activation_attempts)?;
    valid(head.storage.allocated_through <= slot.policy.max_allocated_generations)?;
    progress
        .gc
        .validate(head.storage.allocated_through, head.head_serial)
}

fn validate_managed(slot: &Maintenance, head: &Head) -> Result<(), FormatError> {
    let snapshots = head.snapshots.as_ref().ok_or(FormatError::Invalid)?;
    let limits = head.snapshot_limits.as_ref().ok_or(FormatError::Invalid)?;
    valid(slot.managed_snapshots.len() <= MAX_SNAPSHOT_POINTS as usize)?;
    if slot.policy.capture_every_closed_windows.is_some() {
        valid(slot.policy.keep_last_managed_points < limits.max_points)?;
    }
    let mut serial = 0;
    let mut identities = BTreeSet::new();
    for reference in &slot.managed_snapshots {
        reference.validate()?;
        valid(reference.capture_serial > serial)?;
        valid(identities.insert((reference.creator, reference.operation)))?;
        valid(
            snapshots
                .iter()
                .any(|snapshot| snapshot.reference == *reference),
        )?;
        serial = reference.capture_serial;
    }
    Ok(())
}

fn validate_intent(
    intent: &MaintenanceIntent,
    slot: &Maintenance,
    head: &Head,
) -> Result<(), FormatError> {
    let reference = &intent.reference;
    let original = &intent.original;
    reference.validate()?;
    original.admission.validate()?;
    valid(reference.policy_epoch == slot.policy_epoch)?;
    valid(reference.intent_serial == slot.issued_through)?;
    valid(original.admission.expected_head_serial.checked_add(1) == Some(reference.intent_serial))?;
    valid(original.admission.policy_epoch == reference.policy_epoch)?;
    valid(original.accepted_revision != 0 && original.accepted_revision <= head.revision)?;
    valid(original.accepted_revision <= reference.intent_serial)?;
    valid(
        reference.intent_hash
            == intent_digest(
                &head.scope,
                reference.policy_epoch,
                reference.intent_serial,
                &slot.policy_digest,
                original,
            ),
    )?;
    valid(original.payload.action() == original.admission.action)?;
    match (&intent.work, &original.payload) {
        (
            MaintenanceWork::CloseFull {},
            OriginalWork::CloseFull {
                request_epoch,
                window,
                retention,
                nonce,
            },
        ) => {
            valid(head.lifecycle == Lifecycle::Ready)?;
            valid(*request_epoch == head.request_epoch && window == &head.windows[0])?;
            valid(retention == &head.retention && window.full(retention))?;
            valid(*nonce == reference.intent_serial)?;
            no_storage_work(head)?;
        }
        (
            MaintenanceWork::Capture {},
            OriginalWork::Capture {
                input,
                point,
                limits,
                trigger_epoch,
            },
        ) => {
            valid(head.lifecycle == Lifecycle::Ready)?;
            input.validate()?;
            point.validate()?;
            limits.validate()?;
            valid(
                input.creator == slot.policy.creator && input.operation == reference.intent_serial,
            )?;
            valid(input.expected_revision == original.accepted_revision)?;
            valid(input.expected_head_serial == reference.intent_serial)?;
            valid(
                input.label
                    == format!(
                        "maintenance:{}:{}",
                        reference.policy_epoch, reference.intent_serial
                    ),
            )?;
            valid(point.source_revision == original.accepted_revision)?;
            valid(point.data_root == head.data_root && point.sequence == head.sequence)?;
            valid(Some(limits) == head.snapshot_limits.as_ref())?;
            let entries = head.snapshots.as_ref().ok_or(FormatError::Invalid)?;
            valid(entries.len() < limits.max_points as usize)?;
            let gross = crate::snapshot_format::gross_bytes(entries)?;
            valid(
                gross + point.page_count as u64 * crate::format::PAGE_SIZE as u64
                    <= limits.max_logical_bytes,
            )?;
            valid(
                *trigger_epoch
                    == head.windows[0]
                        .full(&head.retention)
                        .then_some(head.request_epoch),
            )?;
            valid(slot.progress.snapshot_attempts != 0)?;
            no_storage_work(head)?;
        }
        (MaintenanceWork::Release {}, OriginalWork::Release { reference }) => {
            reference.validate()?;
            valid(head.snapshots.as_ref().is_some_and(|snapshots| {
                snapshots
                    .iter()
                    .any(|snapshot| snapshot.reference == *reference)
            }))?;
            if original.admission.mode == MaintenanceMode::Automatic {
                valid(slot.managed_snapshots.contains(reference))?;
            }
            no_storage_work(head)?;
        }
        (
            MaintenanceWork::Compact {},
            OriginalWork::Compact {
                plan_serial,
                source,
                target,
                basis_hash,
                trigger_epoch,
                adoption,
            },
        ) => {
            let plan = head.storage.plan.as_ref().ok_or(FormatError::Invalid)?;
            valid(*plan_serial == plan.serial && *source == plan.source && *target == plan.target)?;
            valid(*basis_hash == copy_basis_digest(&plan.basis))?;
            valid(*trigger_epoch <= slot.progress.closed_through_epoch)?;
            if let Some(adoption) = adoption {
                valid((6..=9).contains(&adoption.adopted_from_format))?;
                valid(hash_valid(&adoption.original_basis_hash))?;
                valid(*plan_serial < reference.intent_serial)?;
            } else {
                valid(*plan_serial == reference.intent_serial)?;
            }
        }
        (MaintenanceWork::GcPage { phase }, OriginalWork::GcPage { cursor }) => {
            valid(cursor == &slot.progress.gc && !cursor.at_round_end)?;
            valid(head.storage.plan.is_none())?;
            match phase {
                GcPhase::Discover {} => valid(head.storage.sweep.is_none())?,
                GcPhase::Batch { batch_serial } => {
                    let batch = head.storage.sweep.as_ref().ok_or(FormatError::Invalid)?;
                    valid(batch.serial == *batch_serial && batch.generation == cursor.generation)?;
                }
            }
        }
        (
            MaintenanceWork::OwnerActivate {},
            OriginalWork::OwnerActivate {
                input,
                owner_policy_digest,
            },
        ) => {
            input.validate()?;
            valid(head.lifecycle == Lifecycle::Ready && !head.active)?;
            valid(input.mode == OwnerMode::Activate)?;
            valid(
                input.creator == slot.policy.creator && input.operation == reference.intent_serial,
            )?;
            valid(input.expected_revision == original.accepted_revision)?;
            valid(input.expected_head_serial == reference.intent_serial)?;
            valid(input.nonces == owner_nonces(reference.intent_serial)?)?;
            valid(input.target_worker == head.owner_instance)?;
            valid(Some(owner_policy_digest) == slot.policy.owner_policy_digest.as_ref())?;
            valid(slot.progress.activation_attempts != 0)?;
            no_storage_work(head)?;
            if let Some(plan) = head.owner_plan.as_ref().filter(|plan| plan.pending()) {
                valid(
                    plan.reference.creator == input.creator
                        && plan.reference.operation == input.operation,
                )?;
                valid(original.accepted_revision.checked_add(1) == Some(plan.admission.revision))?;
                valid(reference.intent_serial.checked_add(1) == Some(plan.admission.head_serial))?;
                let nonce = if plan.phase.kind == crate::format::OwnerPhaseKind::Claimed {
                    input.nonces.claim
                } else {
                    input.nonces.cancel
                };
                valid(plan.phase.nonce == nonce)?;
            }
        }
        (MaintenanceWork::RetireStorage {}, OriginalWork::RetireStorage { source }) => {
            source.validate()?;
            valid(source.matches(head) && head.lifecycle == Lifecycle::Deleted)?;
            valid(head.storage.terminal.is_none())?;
            no_storage_work(head)?;
        }
        _ => return Err(FormatError::Invalid),
    }
    if !matches!(intent.work, MaintenanceWork::OwnerActivate {}) {
        valid(!head.owner_plan.as_ref().is_some_and(|plan| plan.pending()))?;
    }
    Ok(())
}

fn no_storage_work(head: &Head) -> Result<(), FormatError> {
    valid(head.storage.plan.is_none() && head.storage.sweep.is_none())
}

impl OriginalWork {
    pub(crate) fn action(&self) -> MaintenanceAction {
        match self {
            Self::CloseFull { .. } => MaintenanceAction::CloseFull {},
            Self::Capture { .. } => MaintenanceAction::Capture {},
            Self::Release { reference } => MaintenanceAction::Release {
                reference: reference.clone(),
            },
            Self::Compact { .. } => MaintenanceAction::Compact {},
            Self::GcPage { .. } => MaintenanceAction::GcPage {},
            Self::OwnerActivate { .. } => MaintenanceAction::OwnerActivate {},
            Self::RetireStorage { source } => MaintenanceAction::RetireStorage {
                source: source.clone(),
            },
        }
    }
}

/// Existing finite S1 cleanup semantics remain unchanged before HEAD10.
pub(crate) fn room(head: &Head) -> bool {
    if !matches!(head.format, 10 | 11) {
        return true;
    }
    let Some(slot) = &head.maintenance else {
        return false;
    };
    let pending = slot.pending.as_ref().map(|intent| &intent.work);
    let owner_pending = head.owner_plan.as_ref().is_some_and(|plan| plan.pending());
    let managed_owner = matches!(pending, Some(MaintenanceWork::OwnerActivate {}));
    let (phase_serials, phase_revisions) = match pending {
        None => (0, 0),
        Some(MaintenanceWork::CloseFull {}) => {
            if head.request_epoch == u64::MAX {
                return false;
            }
            (1, 1)
        }
        Some(
            MaintenanceWork::Capture {}
            | MaintenanceWork::Release {}
            | MaintenanceWork::RetireStorage {},
        ) => (1, 0),
        Some(MaintenanceWork::Compact {}) => {
            let copying = head
                .storage
                .plan
                .as_ref()
                .is_some_and(|plan| plan.phase == CopyPhase::Copying);
            (if copying { 2 } else { 1 }, 0)
        }
        Some(MaintenanceWork::GcPage {
            phase: GcPhase::Discover {},
        }) => (3, 0),
        Some(MaintenanceWork::GcPage {
            phase: GcPhase::Batch { .. },
        }) => {
            let unsettled = head.storage.sweep.as_ref().is_some_and(|batch| {
                batch
                    .entries
                    .iter()
                    .any(|entry| entry.disposition == SweepDisposition::Pending)
            });
            (if unsettled { 2 } else { 1 }, 0)
        }
        Some(MaintenanceWork::OwnerActivate {}) => {
            if owner_pending {
                (1, 1)
            } else {
                (2, 2)
            }
        }
    };
    let points = head
        .snapshots
        .as_ref()
        .map_or(0, |snapshots| snapshots.len() as u64);
    if points > MAX_SNAPSHOT_POINTS as u64 {
        return false;
    }
    let future_points = points + u64::from(matches!(pending, Some(MaintenanceWork::Capture {})));
    let independent_owner = u64::from(owner_pending && !managed_owner);
    let deletion = u64::from(head.lifecycle != Lifecycle::Deleted);
    let retirement = 2 * u64::from(head.storage.terminal.is_none());
    let history_abandon = u64::from(head.history.as_ref().is_some_and(Option::is_some));
    let serials = phase_serials
        + 2 * future_points
        + independent_owner
        + deletion
        + retirement
        + history_abandon;
    let revisions = phase_revisions + independent_owner + deletion;
    head.head_serial.checked_add(serials).is_some()
        && head.revision.checked_add(revisions).is_some()
        && (deletion == 0 || head.creation.is_none() || head.owner_epoch < u64::MAX)
}

pub(crate) fn copy_basis_digest(basis: &crate::format::CopyBasis) -> String {
    let mut bytes = b"SCAPCOPYBASIS1\0".to_vec();
    bytes.extend(serde_json::to_vec(basis).expect("typed copy basis serializes"));
    digest(&bytes)
}

pub(crate) fn owner_nonces(serial: u64) -> Result<OwnerNonces, FormatError> {
    Ok(OwnerNonces {
        claim: serial,
        cancel: serial.checked_add(1).ok_or(FormatError::Limit)?,
        activate: serial.checked_add(2).ok_or(FormatError::Limit)?,
        abort: serial.checked_add(3).ok_or(FormatError::Limit)?,
    })
}

#[cfg(test)]
#[path = "maintenance_format_tests.rs"]
mod tests;
