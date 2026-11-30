//! Exact owner descriptors and native sessions remain in the owner runtime.

use std::path::Path;

use super::*;
use crate::format::OwnerPhaseKind;
use crate::owner::{OwnerIdentity, OwnerPreparation, PreparedOwner};
use crate::owner_format::PrepareOwnerInput;
use crate::Session;

#[derive(Clone, Copy)]
pub(crate) enum OwnerAccess<'a> {
    Independent,
    Advance(&'a MaintenancePermit),
    Cancel(&'a MaintenanceCancellation),
}

impl OwnerAccess<'_> {
    pub(crate) fn check(&self, head: &Head, step: &AdvanceStep) -> Result<(), Error> {
        match self {
            Self::Independent => no_pending(head),
            Self::Advance(permit) => permit.check(head, step).map(|_| ()),
            Self::Cancel(cancel) => {
                let intent = original(head, &cancel.reference)?;
                if head.head_serial != cancel.expected_head_serial
                    || !matches!(intent.work, MaintenanceWork::OwnerActivate {})
                    || !head.owner_plan.as_ref().is_some_and(|plan| plan.pending())
                {
                    return Err(Error::Conflict);
                }
                Ok(())
            }
        }
    }

    pub(crate) fn input(&self, head: &Head, input: &PrepareOwnerInput) -> Result<(), Error> {
        let reference = match self {
            Self::Independent => return no_pending(head),
            Self::Advance(permit) => &permit.reference,
            Self::Cancel(cancel) => &cancel.reference,
        };
        let intent = original(head, reference)?;
        if !matches!(intent.original.payload, OriginalWork::OwnerActivate { input: ref original, .. } if original == input)
        {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    pub(crate) fn managed(&self) -> bool {
        !matches!(self, Self::Independent)
    }
}

impl Database {
    pub fn maintenance_owner_prepare(
        &self,
        principal: u64,
        reference: &IntentRef,
        deadline: Instant,
    ) -> Result<(Head, PreparedOwner), Error> {
        let base = admin(self, principal, deadline)?;
        let permit = MaintenancePermit::new(&base.head, reference, AdvanceStep::OwnerPrepare {})?;
        let intent = permit.check(&base.head, &AdvanceStep::OwnerPrepare {})?;
        let input = owner_input(&intent)?;
        let prepared = match self.owner_prepare_inner(
            principal,
            input,
            OwnerAccess::Advance(&permit),
            deadline,
        )? {
            OwnerPreparation::Prepared(prepared) => prepared,
            OwnerPreparation::Pending(_) => return Err(Error::Conflict),
        };
        let current = admin(self, principal, deadline)?;
        permit.check(&current.head, &AdvanceStep::OwnerPrepare {})?;
        Ok((current.head, prepared))
    }

    pub fn maintenance_owner_claim(
        &self,
        principal: u64,
        reference: &IntentRef,
        expected_worker_instance: u64,
        deadline: Instant,
    ) -> Result<Head, Error> {
        if self.worker != expected_worker_instance {
            return Err(Error::Fenced);
        }
        let base = admin(self, principal, deadline)?;
        let step = AdvanceStep::OwnerClaim {
            expected_worker_instance,
        };
        let permit = MaintenancePermit::new(&base.head, reference, step.clone())?;
        let intent = permit.check(&base.head, &step)?;
        let prepared = self.maintenance_owner_reference(principal, &intent, deadline)?;
        Ok(self
            .owner_claim_inner(
                principal,
                &prepared.reference,
                OwnerAccess::Advance(&permit),
                deadline,
            )?
            .head)
    }

    pub fn maintenance_owner_resume(
        &self,
        principal: u64,
        reference: &IntentRef,
        expected_worker_instance: u64,
        directory: &Path,
        deadline: Instant,
    ) -> Result<(Head, Option<Session>), Error> {
        if self.worker != expected_worker_instance {
            return Err(Error::Fenced);
        }
        let base = admin(self, principal, deadline)?;
        let step = AdvanceStep::OwnerResume {
            expected_worker_instance,
        };
        let permit = MaintenancePermit::new(&base.head, reference, step.clone())?;
        let intent = permit.check(&base.head, &step)?;
        let prepared = self.maintenance_owner_reference(principal, &intent, deadline)?;
        let (observed, session) = self.owner_resume_inner(
            principal,
            &prepared.reference,
            directory,
            OwnerAccess::Advance(&permit),
            deadline,
        )?;
        Ok((observed.head, session))
    }

    pub(super) fn maintenance_owner_cancel(
        &self,
        principal: u64,
        base: &Snapshot,
        intent: &MaintenanceIntent,
        pause_after: bool,
        deadline: Instant,
    ) -> Result<Head, Error> {
        let prepared = self.maintenance_owner_reference(principal, intent, deadline)?;
        let cancellation = MaintenanceCancellation {
            reference: intent.reference.clone(),
            expected_head_serial: base.head.head_serial,
            pause_after,
        };
        Ok(self
            .owner_abort_inner(
                principal,
                &prepared.reference,
                OwnerAccess::Cancel(&cancellation),
                deadline,
            )?
            .head)
    }

    fn maintenance_owner_reference(
        &self,
        principal: u64,
        intent: &MaintenanceIntent,
        deadline: Instant,
    ) -> Result<PreparedOwner, Error> {
        let input = owner_input(intent)?;
        let identity = OwnerIdentity {
            creator: input.creator,
            operation: input.operation,
        };
        let observed = self.owner_inspect(principal, &identity, deadline)?;
        if observed.prepared.input != *input {
            return Err(Error::Conflict);
        }
        original(&observed.head, &intent.reference)?;
        Ok(observed.prepared)
    }
}

fn owner_input(intent: &MaintenanceIntent) -> Result<&PrepareOwnerInput, Error> {
    match &intent.original.payload {
        OriginalWork::OwnerActivate { input, .. } => Ok(input),
        _ => Err(Error::Conflict),
    }
}

/// Called only after the original owner descriptor/marker validation and
/// recovery barrier, immediately before the same sealed owner publication.
pub(crate) fn owner_transition(
    base: &Head,
    next: &mut Head,
    access: OwnerAccess<'_>,
) -> Result<(), Error> {
    match access {
        OwnerAccess::Independent => {
            no_pending(base)?;
            if next.maintenance != base.maintenance {
                return Err(Error::Format(FormatError::Invalid));
            }
            let actual_active = !base.active
                && next.active
                && next.lifecycle == Lifecycle::Ready
                && base
                    .owner_plan
                    .as_ref()
                    .zip(next.owner_plan.as_ref())
                    .is_some_and(|(before, after)| {
                        before.phase.kind == OwnerPhaseKind::Claimed
                            && after.phase.kind == OwnerPhaseKind::Active
                            && before.reference == after.reference
                            && before.admission == after.admission
                    });
            if actual_active {
                if let Some(maintenance) = next.maintenance.as_mut() {
                    maintenance.progress.need_activation = false;
                }
            }
        }
        OwnerAccess::Advance(permit) => {
            let intent = permit.check(base, &permit.step)?;
            let input = owner_input(&intent)?;
            let marker = next.owner_plan.as_ref().ok_or(Error::Conflict)?;
            if marker.reference.creator != input.creator
                || marker.reference.operation != input.operation
            {
                return Err(Error::Conflict);
            }
            match marker.phase.kind {
                OwnerPhaseKind::Claimed => {}
                OwnerPhaseKind::Active => {
                    slot_mut(next)?.progress.need_activation = false;
                    end(next, &intent, MaintenanceOutcome::Completed)?;
                }
                _ => return Err(Error::Conflict),
            }
        }
        OwnerAccess::Cancel(cancellation) => {
            let intent = original(base, &cancellation.reference)?;
            let input = owner_input(&intent)?;
            let marker = next.owner_plan.as_ref().ok_or(Error::Conflict)?;
            if base.head_serial != cancellation.expected_head_serial
                || marker.phase.kind != OwnerPhaseKind::Aborted
                || marker.reference.creator != input.creator
                || marker.reference.operation != input.operation
            {
                return Err(Error::Conflict);
            }
            let maintenance = slot_mut(next)?;
            maintenance.progress.need_activation = true;
            if cancellation.pause_after {
                maintenance.enabled = false;
            }
            end(next, &intent, MaintenanceOutcome::CancelledPastUnknown)?;
        }
    }
    Ok(())
}
