//! Derive the one bounded original input from its exact pre-admission HEAD.

use super::*;
use crate::data_tree;
use crate::format::{CopyBasis, CopyPhase, CopyPlan, SnapshotPoint, PAGE_SIZE};
use crate::maintenance_validation::{copy_basis_digest, owner_nonces};
use crate::object_context::ObjectContext;
use crate::owner_format::{OwnerMode, PrepareOwnerInput};
use crate::snapshot_records::PrepareSnapshotInput;

pub(super) fn prepare(
    database: &Database,
    principal: u64,
    base: &Snapshot,
    input: &AcceptMaintenance,
    deadline: Instant,
) -> Result<Head, Error> {
    input.validate().map_err(Error::Format)?;
    Database::no_pending_owner(&base.head)?;
    let policy = slot(&base.head)?;
    if base.head.head_serial != input.expected_head_serial
        || policy.policy_epoch != input.policy_epoch
        || policy.pending.is_some()
    {
        return Err(Error::Conflict);
    }
    if input.mode == MaintenanceMode::Automatic && !policy.enabled {
        return Err(Error::Fenced);
    }
    let mut next = technical_next(&base.head)?;
    let (payload, work) = match &input.action {
        MaintenanceAction::CloseFull {} => close(&base.head, input, next.head_serial)?,
        MaintenanceAction::Capture {} => {
            capture(database, principal, base, input, &mut next, deadline)?
        }
        MaintenanceAction::Release { reference } => release(&base.head, input, reference)?,
        MaintenanceAction::Compact {} => compact(&base.head, input, &mut next)?,
        MaintenanceAction::GcPage {} => gc(&base.head, input, &mut next)?,
        MaintenanceAction::OwnerActivate {} => owner(&base.head, input, &mut next)?,
        MaintenanceAction::RetireStorage { source } => retire(&base.head, input, source)?,
    };
    let serial = next.head_serial;
    control::install(
        &mut next,
        input.clone(),
        base.head.revision,
        payload,
        work,
        serial,
    )?;
    if !crate::maintenance_validation::room(&next) {
        return Err(Error::Limit);
    }
    next.validate().map_err(Error::Format)?;
    Ok(next)
}

pub(super) fn capture_due(head: &Head) -> Result<bool, Error> {
    let maintenance = slot(head)?;
    Ok(maintenance
        .policy
        .capture_every_closed_windows
        .is_some_and(|period| {
            head.windows[0].full(&head.retention)
                && head.request_epoch - maintenance.progress.captured_through_epoch >= period
        }))
}

fn close(
    head: &Head,
    input: &AcceptMaintenance,
    serial: u64,
) -> Result<(OriginalWork, MaintenanceWork), Error> {
    Database::ready(head)?;
    if !head.windows[0].full(&head.retention) {
        return Err(Error::WindowFull);
    }
    if input.mode == MaintenanceMode::Automatic
        && (!slot(head)?.policy.close_full || capture_due(head)?)
    {
        return Err(Error::Fenced);
    }
    head.request_epoch.checked_add(1).ok_or(Error::Limit)?;
    Ok((
        OriginalWork::CloseFull {
            request_epoch: head.request_epoch,
            window: head.windows[0].clone(),
            retention: head.retention.clone(),
            nonce: serial,
        },
        MaintenanceWork::CloseFull {},
    ))
}

fn capture(
    database: &Database,
    principal: u64,
    base: &Snapshot,
    admission: &AcceptMaintenance,
    next: &mut Head,
    deadline: Instant,
) -> Result<(OriginalWork, MaintenanceWork), Error> {
    Database::ready(&base.head)?;
    Database::permission(&base.head, principal, true, false, true)?;
    let maintenance = slot(&base.head)?;
    if admission.mode == MaintenanceMode::Automatic && !capture_due(&base.head)? {
        return Err(Error::Fenced);
    }
    let attempts = maintenance
        .progress
        .snapshot_attempts
        .checked_add(1)
        .ok_or(Error::Limit)?;
    if attempts > maintenance.policy.max_snapshot_attempts {
        return Err(Error::Limit);
    }
    let limits = base.head.snapshot_limits.as_ref().ok_or(Error::Fenced)?;
    let entries = base.head.snapshots.as_ref().ok_or(Error::Fenced)?;
    if entries.len() >= limits.max_points as usize {
        return Err(Error::Limit);
    }
    let objects = ObjectContext::from_snapshot(database, base, deadline)?;
    let manifest = data_tree::manifest(&objects, &base.head.data_root, deadline)
        .map_err(|error| objects.observe(error))?;
    let gross = crate::snapshot_format::gross_bytes(entries).map_err(Error::Format)?;
    let logical = manifest.page_count as u64 * PAGE_SIZE as u64;
    if gross
        .checked_add(logical)
        .is_none_or(|bytes| bytes > limits.max_logical_bytes)
    {
        return Err(Error::Limit);
    }
    let input = PrepareSnapshotInput {
        creator: maintenance.policy.creator,
        operation: next.head_serial,
        expected_revision: base.head.revision,
        expected_head_serial: next.head_serial,
        label: format!(
            "maintenance:{}:{}",
            maintenance.policy_epoch, next.head_serial
        ),
    };
    let point = SnapshotPoint {
        data_root: base.head.data_root.clone(),
        page_count: manifest.page_count,
        sequence: base.head.sequence,
        source_revision: base.head.revision,
    };
    let trigger_epoch = base.head.windows[0]
        .full(&base.head.retention)
        .then_some(base.head.request_epoch);
    slot_mut(next)?.progress.snapshot_attempts = attempts;
    Ok((
        OriginalWork::Capture {
            input,
            point,
            limits: limits.clone(),
            trigger_epoch,
        },
        MaintenanceWork::Capture {},
    ))
}

fn release(
    head: &Head,
    input: &AcceptMaintenance,
    reference: &crate::format::SnapshotRef,
) -> Result<(OriginalWork, MaintenanceWork), Error> {
    let maintenance = slot(head)?;
    if !head
        .snapshots
        .as_ref()
        .is_some_and(|entries| entries.iter().any(|entry| entry.reference == *reference))
    {
        return Err(Error::Conflict);
    }
    if input.mode == MaintenanceMode::Automatic
        && (maintenance.managed_snapshots.len()
            <= maintenance.policy.keep_last_managed_points as usize
            || maintenance.managed_snapshots.first() != Some(reference))
    {
        return Err(Error::Fenced);
    }
    Ok((
        OriginalWork::Release {
            reference: reference.clone(),
        },
        MaintenanceWork::Release {},
    ))
}

fn compact(
    head: &Head,
    input: &AcceptMaintenance,
    next: &mut Head,
) -> Result<(OriginalWork, MaintenanceWork), Error> {
    Database::ready(head)?;
    if !head.active {
        return Err(Error::Fenced);
    }
    let maintenance = slot(head)?;
    if input.mode == MaintenanceMode::Automatic
        && !maintenance
            .policy
            .compact_every_closed_windows
            .is_some_and(|period| {
                maintenance.progress.closed_through_epoch
                    - maintenance.progress.compacted_through_epoch
                    >= period
            })
    {
        return Err(Error::Fenced);
    }
    let target = head
        .storage
        .allocated_through
        .checked_add(1)
        .ok_or(Error::Limit)?;
    if target > maintenance.policy.max_allocated_generations {
        return Err(Error::Limit);
    }
    let basis = CopyBasis::capture(head);
    let payload = OriginalWork::Compact {
        plan_serial: next.head_serial,
        source: head.storage.active_generation,
        target,
        basis_hash: copy_basis_digest(&basis),
        trigger_epoch: maintenance.progress.closed_through_epoch,
        adoption: None,
    };
    next.storage.allocated_through = target;
    next.storage.plan = Some(CopyPlan {
        serial: next.head_serial,
        source: head.storage.active_generation,
        target,
        phase: CopyPhase::Copying,
        basis,
    });
    next.active = false;
    Ok((payload, MaintenanceWork::Compact {}))
}

fn gc(
    head: &Head,
    input: &AcceptMaintenance,
    next: &mut Head,
) -> Result<(OriginalWork, MaintenanceWork), Error> {
    if head.lifecycle != Lifecycle::Ready && head.storage.terminal.is_none() {
        return Err(Error::Lifecycle);
    }
    if head.lifecycle == Lifecycle::Ready && !head.active {
        return Err(Error::Fenced);
    }
    let maintenance = slot(head)?;
    if input.mode == MaintenanceMode::Automatic && !maintenance.policy.gc {
        return Err(Error::Fenced);
    }
    let mut cursor = maintenance.progress.gc.clone();
    if cursor.at_round_end {
        cursor = GcCursor {
            round: cursor.round.checked_add(1).ok_or(Error::Limit)?,
            through_generation: head.storage.allocated_through,
            generation: 1,
            after: None,
            at_round_end: false,
        };
    }
    slot_mut(next)?.progress.gc = cursor.clone();
    Ok((
        OriginalWork::GcPage { cursor },
        MaintenanceWork::GcPage {
            phase: GcPhase::Discover {},
        },
    ))
}

fn owner(
    head: &Head,
    input: &AcceptMaintenance,
    next: &mut Head,
) -> Result<(OriginalWork, MaintenanceWork), Error> {
    Database::ready(head)?;
    let maintenance = slot(head)?;
    if head.active
        || (input.mode == MaintenanceMode::Automatic
            && (!maintenance.progress.need_activation
                || !maintenance.policy.activate_after_compaction))
    {
        return Err(Error::Fenced);
    }
    let owner_policy_digest = maintenance
        .policy
        .owner_policy_digest
        .clone()
        .ok_or(Error::Fenced)?;
    let attempts = maintenance
        .progress
        .activation_attempts
        .checked_add(1)
        .ok_or(Error::Limit)?;
    if attempts > maintenance.policy.max_activation_attempts {
        return Err(Error::Limit);
    }
    let input = PrepareOwnerInput {
        creator: maintenance.policy.creator,
        operation: next.head_serial,
        expected_revision: head.revision,
        expected_head_serial: next.head_serial,
        mode: OwnerMode::Activate,
        target_worker: head.owner_instance,
        nonces: owner_nonces(next.head_serial).map_err(Error::Format)?,
    };
    slot_mut(next)?.progress.activation_attempts = attempts;
    Ok((
        OriginalWork::OwnerActivate {
            input,
            owner_policy_digest,
        },
        MaintenanceWork::OwnerActivate {},
    ))
}

fn retire(
    head: &Head,
    input: &AcceptMaintenance,
    source: &RetirementSource,
) -> Result<(OriginalWork, MaintenanceWork), Error> {
    if input.mode != MaintenanceMode::Explicit {
        return Err(Error::Fenced);
    }
    if head.lifecycle != Lifecycle::Deleted
        || !source.matches(head)
        || head.storage.terminal.is_some()
    {
        return Err(Error::Conflict);
    }
    if head
        .snapshots
        .as_ref()
        .is_some_and(|entries| !entries.is_empty())
    {
        return Err(Error::Fenced);
    }
    Ok((
        OriginalWork::RetireStorage {
            source: source.clone(),
        },
        MaintenanceWork::RetireStorage {},
    ))
}
