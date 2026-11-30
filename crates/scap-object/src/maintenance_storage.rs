//! Compose existing COPY, retired-key DELETE and terminal capabilities with
//! one durable maintenance cursor and the accepted original intent.

use scap_object_store::{Garbage, Listings};

use super::*;
use crate::format::{hash_valid, CopyPhase, SweepDisposition};

impl Database {
    pub fn maintenance_compact_copy(
        &self,
        principal: u64,
        reference: &IntentRef,
        deadline: Instant,
    ) -> Result<Head, Error> {
        let base = admin(self, principal, deadline)?;
        let permit = MaintenancePermit::new(&base.head, reference, AdvanceStep::CompactCopy {})?;
        let intent = permit.check(&base.head, &AdvanceStep::CompactCopy {})?;
        let serial = copy_serial(&intent)?;
        self.compact_copy_inner(principal, serial, Some(&permit), deadline)
    }

    pub fn maintenance_compact_promote(
        &self,
        principal: u64,
        reference: &IntentRef,
        deadline: Instant,
    ) -> Result<Head, Error> {
        let base = admin(self, principal, deadline)?;
        let permit = MaintenancePermit::new(&base.head, reference, AdvanceStep::CompactPromote {})?;
        let intent = permit.check(&base.head, &AdvanceStep::CompactPromote {})?;
        let serial = copy_serial(&intent)?;
        self.compact_promote_inner(principal, serial, Some(&permit), deadline)
    }

    pub fn maintenance_gc_prepare(
        &self,
        principal: u64,
        reference: &IntentRef,
        listings: &dyn Listings,
        garbage: &dyn Garbage,
        deadline: Instant,
    ) -> Result<Head, Error> {
        let base = admin(self, principal, deadline)?;
        let permit = MaintenancePermit::new(&base.head, reference, AdvanceStep::GcDiscover {})?;
        let intent = permit.check(&base.head, &AdvanceStep::GcDiscover {})?;
        let OriginalWork::GcPage { cursor } = &intent.original.payload else {
            return Err(Error::Conflict);
        };
        if !base.head.storage.retired(cursor.generation) {
            // Current A/T protection is established by this exact HEAD. This
            // round may skip it, but the next round starts again at generation 1.
            let mut next = technical_next(&base.head)?;
            slot_mut(&mut next)?.progress.gc = advance_cursor(cursor, None, true)?;
            end(&mut next, &intent, MaintenanceOutcome::Completed)?;
            publish(self, &base, &next, deadline)?;
            return Ok(next);
        }
        Ok(self
            .gc_prepare_inner(
                principal,
                base.head.head_serial,
                cursor.generation,
                cursor.after.as_deref(),
                listings,
                garbage,
                Some(&permit),
                deadline,
            )?
            .head)
    }

    pub fn maintenance_gc_resume(
        &self,
        principal: u64,
        reference: &IntentRef,
        garbage: &dyn Garbage,
        deadline: Instant,
    ) -> Result<Head, Error> {
        let base = admin(self, principal, deadline)?;
        let permit = MaintenancePermit::new(&base.head, reference, AdvanceStep::GcDispose {})?;
        let intent = permit.check(&base.head, &AdvanceStep::GcDispose {})?;
        let MaintenanceWork::GcPage {
            phase: GcPhase::Batch { batch_serial },
        } = intent.work
        else {
            return Err(Error::Conflict);
        };
        Ok(self
            .gc_resume_inner(principal, batch_serial, garbage, Some(&permit), deadline)?
            .head)
    }

    pub fn maintenance_retire_storage(
        &self,
        principal: u64,
        reference: &IntentRef,
        deadline: Instant,
    ) -> Result<Head, Error> {
        let base = admin(self, principal, deadline)?;
        let permit = MaintenancePermit::new(&base.head, reference, AdvanceStep::RetireStorage {})?;
        let intent = permit.check(&base.head, &AdvanceStep::RetireStorage {})?;
        if intent.original.payload
            != (OriginalWork::RetireStorage {
                source: RetirementSource::Direct {},
            })
        {
            return Err(Error::Lifecycle);
        }
        let serial = base.head.head_serial;
        self.retire_deleted_inner(base, serial, Some(&permit), deadline)
    }

    pub(crate) fn maintenance_retire_named(
        &self,
        source: crate::catalogue::VerifiedDeletionSource,
        reference: &IntentRef,
        deadline: Instant,
    ) -> Result<Head, Error> {
        let base = source.into_snapshot();
        let permit = MaintenancePermit::new(&base.head, reference, AdvanceStep::RetireStorage {})?;
        let intent = permit.check(&base.head, &AdvanceStep::RetireStorage {})?;
        if !matches!(
            intent.original.payload,
            OriginalWork::RetireStorage {
                source: RetirementSource::Named { .. }
            }
        ) {
            return Err(Error::Lifecycle);
        }
        let serial = base.head.head_serial;
        self.retire_deleted_inner(base, serial, Some(&permit), deadline)
    }
}

fn copy_serial(intent: &MaintenanceIntent) -> Result<u64, Error> {
    match intent.original.payload {
        OriginalWork::Compact { plan_serial, .. } => Ok(plan_serial),
        _ => Err(Error::Conflict),
    }
}

pub(crate) fn technical_effect(
    base: &Head,
    next: &mut Head,
    permit: &MaintenancePermit,
) -> Result<(), Error> {
    let intent = permit.check(base, &permit.step)?;
    match (&permit.step, &intent.original.payload) {
        (AdvanceStep::CompactCopy {}, OriginalWork::Compact { .. }) => {
            if !next
                .storage
                .plan
                .as_ref()
                .is_some_and(|plan| plan.phase == CopyPhase::Sealed)
            {
                return Err(Error::Conflict);
            }
        }
        (
            AdvanceStep::CompactPromote {},
            OriginalWork::Compact {
                target,
                trigger_epoch,
                ..
            },
        ) => {
            if next.storage.active_generation != *target || next.storage.plan.is_some() {
                return Err(Error::Conflict);
            }
            let maintenance = slot_mut(next)?;
            maintenance.progress.compacted_through_epoch = *trigger_epoch;
            maintenance.progress.need_activation = true;
            end(next, &intent, MaintenanceOutcome::Completed)?;
        }
        (AdvanceStep::GcDiscover {}, OriginalWork::GcPage { .. }) => {
            let batch = next.storage.sweep.as_ref().ok_or(Error::Conflict)?;
            let serial = batch.serial;
            slot_mut(next)?
                .pending
                .as_mut()
                .ok_or(Error::Conflict)?
                .work = MaintenanceWork::GcPage {
                phase: GcPhase::Batch {
                    batch_serial: serial,
                },
            };
        }
        (AdvanceStep::GcDispose {}, OriginalWork::GcPage { cursor }) => {
            if next.storage.sweep.is_none() {
                let batch = base.storage.sweep.as_ref().ok_or(Error::Conflict)?;
                if batch
                    .entries
                    .iter()
                    .any(|entry| entry.disposition == SweepDisposition::Pending)
                {
                    return Err(Error::Conflict);
                }
                slot_mut(next)?.progress.gc =
                    advance_cursor(cursor, batch.next_after.as_deref(), batch.exhausted)?;
                end(next, &intent, MaintenanceOutcome::Completed)?;
            }
        }
        (AdvanceStep::RetireStorage {}, OriginalWork::RetireStorage { .. }) => {
            if next.storage.terminal.as_ref().map(|seal| seal.serial) != Some(next.head_serial) {
                return Err(Error::Conflict);
            }
            end(next, &intent, MaintenanceOutcome::Completed)?;
        }
        _ => return Err(Error::Conflict),
    }
    Ok(())
}

pub(crate) fn technical_publication(
    database: &Database,
    candidate: crate::reclamation::TechnicalHead,
    permit: &MaintenancePermit,
    deadline: Instant,
) -> Result<(), Error> {
    let (base, next) = candidate.into_parts();
    permit.check(&base.head, &permit.step)?;
    publish(database, &base, &next, deadline)
}

pub(crate) fn empty_gc_page(
    database: &Database,
    candidate: crate::reclamation::TechnicalHead,
    permit: &MaintenancePermit,
    next_after: Option<&str>,
    exhausted: bool,
    deadline: Instant,
) -> Result<Head, Error> {
    let (base, mut next) = candidate.into_parts();
    let intent = permit.check(&base.head, &AdvanceStep::GcDiscover {})?;
    let OriginalWork::GcPage { cursor } = &intent.original.payload else {
        return Err(Error::Conflict);
    };
    slot_mut(&mut next)?.progress.gc = advance_cursor(cursor, next_after, exhausted)?;
    end(&mut next, &intent, MaintenanceOutcome::Completed)?;
    publish(database, &base, &next, deadline)?;
    Ok(next)
}

fn advance_cursor(
    cursor: &GcCursor,
    next_after: Option<&str>,
    exhausted: bool,
) -> Result<GcCursor, Error> {
    let mut next = cursor.clone();
    if exhausted {
        if next_after.is_some() {
            return Err(Error::Corrupt);
        }
        next.after = None;
        if cursor.generation == cursor.through_generation {
            next.at_round_end = true;
        } else {
            next.generation = next.generation.checked_add(1).ok_or(Error::Limit)?;
        }
    } else {
        let after = next_after.ok_or(Error::Corrupt)?;
        if !hash_valid(after) || cursor.after.as_deref().is_some_and(|old| old >= after) {
            return Err(Error::Corrupt);
        }
        next.after = Some(after.to_owned());
    }
    Ok(next)
}
