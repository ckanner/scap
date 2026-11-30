//! Short effects keep the accepted admission; no extra prepared HEAD phase.

use super::*;
use crate::format::{SnapshotEntry, SnapshotRef, Window};
use crate::object_context::ObjectContext;
use crate::request_index;

impl Database {
    pub fn maintenance_close_full(
        &self,
        principal: u64,
        reference: &IntentRef,
        deadline: Instant,
    ) -> Result<Head, Error> {
        let base = admin(self, principal, deadline)?;
        let permit = MaintenancePermit::new(&base.head, reference, AdvanceStep::CloseFull {})?;
        let intent = permit.check(&base.head, &AdvanceStep::CloseFull {})?;
        let OriginalWork::CloseFull {
            request_epoch,
            nonce,
            ..
        } = &intent.original.payload
        else {
            return Err(Error::Conflict);
        };
        let mut next = Self::next(&base.head, *nonce)?;
        next.request_epoch = request_epoch.checked_add(1).ok_or(Error::Limit)?;
        let objects = ObjectContext::from_snapshot(self, &base, deadline)?;
        let root = request_index::empty(&objects, next.request_epoch, deadline)?;
        next.windows.insert(
            0,
            Window {
                epoch: next.request_epoch,
                root,
                count: 0,
                result_bytes: 0,
            },
        );
        next.windows.truncate(3);
        slot_mut(&mut next)?.progress.closed_through_epoch = *request_epoch;
        end(&mut next, &intent, MaintenanceOutcome::Completed)?;
        let candidate = prepared(self, &base, &next, deadline)?;
        self.publish_manifest(&objects, &next, candidate, deadline)?;
        Ok(next)
    }

    pub fn maintenance_capture(
        &self,
        principal: u64,
        reference: &IntentRef,
        deadline: Instant,
    ) -> Result<Head, Error> {
        let base = admin(self, principal, deadline)?;
        let permit = MaintenancePermit::new(&base.head, reference, AdvanceStep::Capture {})?;
        let intent = permit.check(&base.head, &AdvanceStep::Capture {})?;
        let OriginalWork::Capture { input, .. } = &intent.original.payload else {
            return Err(Error::Conflict);
        };
        let prepared = self.snapshot_prepare_inner(principal, input, Some(&permit), deadline)?;
        let observed =
            self.snapshot_capture_inner(principal, &prepared.reference, Some(&permit), deadline)?;
        Ok(observed.head)
    }

    pub fn maintenance_release(
        &self,
        principal: u64,
        reference: &IntentRef,
        deadline: Instant,
    ) -> Result<Head, Error> {
        let base = admin(self, principal, deadline)?;
        let permit = MaintenancePermit::new(&base.head, reference, AdvanceStep::Release {})?;
        let intent = permit.check(&base.head, &AdvanceStep::Release {})?;
        let OriginalWork::Release { reference } = &intent.original.payload else {
            return Err(Error::Conflict);
        };
        Ok(self
            .snapshot_release_inner(principal, reference, Some(&permit), deadline)?
            .head)
    }
}

pub(crate) fn captured(base: &Head, next: &mut Head, entry: &SnapshotEntry) -> Result<(), Error> {
    let Some(intent) = pending(base).cloned() else {
        return Ok(());
    };
    let OriginalWork::Capture {
        input,
        point,
        limits,
        trigger_epoch,
    } = &intent.original.payload
    else {
        return Err(Error::Conflict);
    };
    if entry.reference.creator != input.creator
        || entry.reference.operation != input.operation
        || entry.reference.capture_serial != next.head_serial
        || entry.label != input.label
        || entry.point != *point
        || next.snapshot_limits.as_ref() != Some(limits)
    {
        return Err(Error::Conflict);
    }
    let maintenance = slot_mut(next)?;
    maintenance.managed_snapshots.push(entry.reference.clone());
    if let Some(epoch) = trigger_epoch {
        maintenance.progress.captured_through_epoch = *epoch;
    }
    end(next, &intent, MaintenanceOutcome::Completed)
}

pub(crate) fn released(base: &Head, next: &mut Head, reference: &SnapshotRef) -> Result<(), Error> {
    let Some(intent) = pending(base).cloned() else {
        return Ok(());
    };
    if intent.original.payload
        != (OriginalWork::Release {
            reference: reference.clone(),
        })
    {
        return Err(Error::Conflict);
    }
    slot_mut(next)?
        .managed_snapshots
        .retain(|managed| managed != reference);
    end(next, &intent, MaintenanceOutcome::Completed)
}

pub(crate) fn snapshot_transition(
    database: &Database,
    candidate: crate::snapshot::VerifiedSnapshotTransition,
    permit: &MaintenancePermit,
    deadline: Instant,
) -> Result<(), Error> {
    let (base, next) = candidate.into_parts();
    let intent = permit.check(&base.head, &permit.step)?;
    if !matches!(
        intent.work,
        MaintenanceWork::Capture {} | MaintenanceWork::Release {}
    ) {
        return Err(Error::Conflict);
    }
    publish(database, &base, &next, deadline)
}

/// The old limits API remains an ordinary metadata operation while idle. It
/// may not alter roots or policy, and never downgrades a configured HEAD10.
pub(crate) fn snapshot_unmanaged_transition(base: &Head, next: &Head) -> Result<(), Error> {
    if base.maintenance.is_none() {
        return Ok(());
    }
    no_pending(base)?;
    let mut allowed = base.clone();
    allowed.head_serial = next.head_serial;
    allowed.revision = next.revision;
    allowed.transition = next.transition.clone();
    allowed.snapshot_limits = next.snapshot_limits.clone();
    if allowed != *next {
        return Err(Error::Fenced);
    }
    Ok(())
}
