//! Policy admission, persistent original intents, pause and exact cancellation.

use super::*;
use crate::format::SnapshotLimits;
use crate::maintenance_validation::copy_basis_digest;

impl Database {
    pub fn maintenance_configure(
        &self,
        principal: u64,
        input: &ConfigureMaintenance,
        deadline: Instant,
    ) -> Result<Head, Error> {
        input.policy.validate().map_err(Error::Format)?;
        let base = admin(self, principal, deadline)?;
        Self::no_pending_owner(&base.head)?;
        no_pending(&base.head)?;
        if base.head.head_serial != input.expected_head_serial
            || base.head.maintenance.as_ref().map(|slot| slot.policy_epoch)
                != input.expected_policy_epoch
        {
            return Err(Error::Conflict);
        }
        let old = base.head.maintenance.as_ref();
        if old.is_some() && !matches!(input.adoption, MaintenanceAdoption::None {}) {
            return Err(Error::Conflict);
        }
        let mut next = technical_next(&base.head)?;
        let old_format = next.format;
        let old_basis = next
            .storage
            .plan
            .as_ref()
            .map(|plan| copy_basis_digest(&plan.basis));
        configure_snapshots(&mut next, input.initial_snapshot_limits.as_ref())?;
        let policy_epoch = old.map_or(Ok(1), |slot| {
            slot.policy_epoch.checked_add(1).ok_or(Error::Limit)
        })?;
        let progress = old.map_or_else(
            || initial_progress(&base.head),
            |slot| slot.progress.clone(),
        );
        if input.policy.max_allocated_generations < next.storage.allocated_through
            || input.policy.max_snapshot_attempts < progress.snapshot_attempts
            || input.policy.max_activation_attempts < progress.activation_attempts
        {
            return Err(Error::Limit);
        }
        if input.policy.capture_every_closed_windows.is_some() {
            let limits = next
                .snapshot_limits
                .as_ref()
                .expect("configure installs snapshot family");
            let count = next
                .snapshots
                .as_ref()
                .expect("configure installs snapshot family")
                .len();
            if input.policy.keep_last_managed_points >= limits.max_points
                || count >= limits.max_points as usize
            {
                return Err(Error::Limit);
            }
        }
        next.format = next.format.max(10);
        next.maintenance = Some(Maintenance {
            version: 1,
            policy_epoch,
            policy: input.policy.clone(),
            policy_digest: policy_digest(&input.policy),
            enabled: input.enabled,
            issued_through: old.map_or(0, |slot| slot.issued_through),
            pending: None,
            last: old.and_then(|slot| slot.last.clone()),
            progress,
            managed_snapshots: old.map_or_else(Vec::new, |slot| slot.managed_snapshots.clone()),
        });
        configure_adoption(
            &base.head,
            &mut next,
            &input.adoption,
            old_format,
            old_basis,
        )?;
        publish(self, &base, &next, deadline)?;
        Ok(next)
    }

    pub fn maintenance_accept(
        &self,
        principal: u64,
        input: &AcceptMaintenance,
        deadline: Instant,
    ) -> Result<Head, Error> {
        let base = admin(self, principal, deadline)?;
        let next = decision::prepare(self, principal, &base, input, deadline)?;
        publish(self, &base, &next, deadline)?;
        Ok(next)
    }

    pub fn maintenance_pause(
        &self,
        principal: u64,
        expected_head_serial: u64,
        policy_epoch: u64,
        deadline: Instant,
    ) -> Result<Head, Error> {
        let base = admin(self, principal, deadline)?;
        // Owner phase proofs require ΔR == ΔS. S-only pause cannot interleave.
        Self::no_pending_owner(&base.head)?;
        if base.head.head_serial != expected_head_serial
            || slot(&base.head)?.policy_epoch != policy_epoch
        {
            return Err(Error::Conflict);
        }
        let mut next = technical_next(&base.head)?;
        slot_mut(&mut next)?.enabled = false;
        publish(self, &base, &next, deadline)?;
        Ok(next)
    }

    pub fn maintenance_cancel(
        &self,
        principal: u64,
        input: &CancelMaintenance,
        deadline: Instant,
    ) -> Result<Head, Error> {
        let base = admin(self, principal, deadline)?;
        if base.head.head_serial != input.expected_head_serial {
            return Err(Error::Conflict);
        }
        match &input.target {
            CancelTarget::Admission { input: admission } => {
                if admission.expected_head_serial != input.expected_head_serial {
                    return Err(Error::Conflict);
                }
                // Derive the exact would-be input on this still-original base.
                // Its allocation/attempt counters are not accepted by a fence.
                let accepted = decision::prepare(self, principal, &base, admission, deadline)?;
                let intent = slot(&accepted)?
                    .pending
                    .as_ref()
                    .expect("prepare creates exact intent");
                let mut next = technical_next(&base.head)?;
                let terminal_serial = next.head_serial;
                let maintenance = slot_mut(&mut next)?;
                maintenance.issued_through = intent.reference.intent_serial;
                maintenance.last = Some(MaintenanceReceipt {
                    reference: intent.reference.clone(),
                    terminal_serial,
                    outcome: MaintenanceOutcome::CancelledAdmission,
                });
                if input.pause_after {
                    maintenance.enabled = false;
                }
                publish(self, &base, &next, deadline)?;
                Ok(next)
            }
            CancelTarget::Accepted { intent: reference } => {
                reference.validate().map_err(Error::Format)?;
                if slot(&base.head)?
                    .last
                    .as_ref()
                    .is_some_and(|last| last.reference == *reference)
                {
                    // Current terminal evidence cannot be undone by cancelling.
                    // This read-only observation says nothing about an old RPC.
                    return Ok(base.head);
                }
                let intent = original(&base.head, reference)?;
                if matches!(intent.work, MaintenanceWork::OwnerActivate {})
                    && base
                        .head
                        .owner_plan
                        .as_ref()
                        .is_some_and(|plan| plan.pending())
                {
                    return self.maintenance_owner_cancel(
                        principal,
                        &base,
                        &intent,
                        input.pause_after,
                        deadline,
                    );
                }
                let mut next = technical_next(&base.head)?;
                match intent.work {
                    MaintenanceWork::Compact {} => {
                        next.storage.plan = None;
                        next.active = false;
                        slot_mut(&mut next)?.progress.need_activation = true;
                    }
                    MaintenanceWork::GcPage { .. } => next.storage.sweep = None,
                    _ => {}
                }
                end(&mut next, &intent, MaintenanceOutcome::CancelledPastUnknown)?;
                if input.pause_after {
                    slot_mut(&mut next)?.enabled = false;
                }
                publish(self, &base, &next, deadline)?;
                Ok(next)
            }
        }
    }
}

fn configure_snapshots(next: &mut Head, initial: Option<&SnapshotLimits>) -> Result<(), Error> {
    if next.format >= 9 {
        if initial.is_some() {
            return Err(Error::Conflict);
        }
        return Ok(());
    }
    let limits = initial.ok_or(Error::Conflict)?;
    limits.validate().map_err(Error::Format)?;
    if let Some(plan) = next.storage.plan.as_mut() {
        if plan.basis.snapshots.is_some() || plan.basis.snapshot_limits.is_some() {
            return Err(Error::Conflict);
        }
        // Exactly the same empty closure is installed in HEAD and its basis.
        plan.basis.snapshots = Some(Vec::new());
        plan.basis.snapshot_limits = Some(limits.clone());
    }
    next.snapshots = Some(Vec::new());
    next.snapshot_limits = Some(limits.clone());
    next.restore_origin = Some(None);
    Ok(())
}

fn initial_progress(head: &Head) -> MaintenanceProgress {
    MaintenanceProgress {
        closed_through_epoch: head.request_epoch - 1,
        captured_through_epoch: 0,
        compacted_through_epoch: 0,
        snapshot_attempts: 0,
        activation_attempts: 0,
        need_activation: head.lifecycle == Lifecycle::Ready && !head.active,
        gc: GcCursor {
            round: 1,
            through_generation: head.storage.allocated_through,
            generation: 1,
            after: None,
            at_round_end: false,
        },
    }
}

fn configure_adoption(
    base: &Head,
    next: &mut Head,
    adoption: &MaintenanceAdoption,
    old_format: u32,
    old_basis: Option<String>,
) -> Result<(), Error> {
    let (payload, work) = match adoption {
        MaintenanceAdoption::None {} => {
            if next.storage.plan.is_some() || next.storage.sweep.is_some() {
                return Err(Error::Conflict);
            }
            return Ok(());
        }
        MaintenanceAdoption::Copy { plan_serial } => {
            let plan = next
                .storage
                .plan
                .as_ref()
                .filter(|plan| plan.serial == *plan_serial)
                .ok_or(Error::Conflict)?;
            (
                OriginalWork::Compact {
                    plan_serial: plan.serial,
                    source: plan.source,
                    target: plan.target,
                    basis_hash: copy_basis_digest(&plan.basis),
                    trigger_epoch: slot(next)?.progress.closed_through_epoch,
                    adoption: Some(CopyAdoption {
                        adopted_from_format: old_format,
                        original_basis_hash: old_basis.ok_or(Error::Conflict)?,
                    }),
                },
                MaintenanceWork::Compact {},
            )
        }
        MaintenanceAdoption::Sweep { batch_serial } => {
            let batch = next
                .storage
                .sweep
                .as_ref()
                .filter(|batch| batch.serial == *batch_serial)
                .ok_or(Error::Conflict)?;
            let cursor = GcCursor {
                round: 1,
                through_generation: next.storage.allocated_through,
                generation: batch.generation,
                after: None,
                at_round_end: false,
            };
            slot_mut(next)?.progress.gc = cursor.clone();
            (
                OriginalWork::GcPage { cursor },
                MaintenanceWork::GcPage {
                    phase: GcPhase::Batch {
                        batch_serial: *batch_serial,
                    },
                },
            )
        }
    };
    let serial = next.head_serial;
    let policy_epoch = slot(next)?.policy_epoch;
    let admission = AcceptMaintenance {
        expected_head_serial: base.head_serial,
        policy_epoch,
        mode: MaintenanceMode::Explicit,
        action: payload.action(),
    };
    install(next, admission, base.revision, payload, work, serial)
}

pub(super) fn install(
    next: &mut Head,
    admission: AcceptMaintenance,
    accepted_revision: u64,
    payload: OriginalWork,
    work: MaintenanceWork,
    serial: u64,
) -> Result<(), Error> {
    let original = OriginalIntent {
        admission,
        accepted_revision,
        payload,
    };
    let maintenance = slot(next)?;
    let reference = IntentRef {
        policy_epoch: maintenance.policy_epoch,
        intent_serial: serial,
        intent_hash: intent_digest(
            &next.scope,
            maintenance.policy_epoch,
            serial,
            &maintenance.policy_digest,
            &original,
        ),
    };
    let maintenance = slot_mut(next)?;
    maintenance.issued_through = serial;
    maintenance.pending = Some(MaintenanceIntent {
        reference,
        original,
        work,
    });
    Ok(())
}
