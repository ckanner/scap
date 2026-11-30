//! Each strict step calls one typed core transition and the existing resource pool.

use super::*;
use crate::maintenance_input::Step;
use scap_object::catalogue::{Caller, Catalogue};
use scap_object::format::Head;
use scap_object::maintenance::IntentRef;

impl Engine {
    pub(super) fn maintenance_advance(
        &self,
        principal: &Principal,
        entry: &mut Cached,
        intent: &IntentRef,
        step: Step,
        path: &Path,
        deadline: Instant,
    ) -> Result<Head, Failure> {
        // Recovery operations keep the same owned permit through real I/O and
        // native cleanup. A light step cannot select a heavy core implementation.
        let _recovery = if step.recovery() {
            Some(
                self.recovery
                    .try_acquire()
                    .map_err(Failure::native_recovery)?,
            )
        } else {
            None
        };
        let database = &entry.database;
        let caller = principal.principal;
        let head = match step {
            Step::CloseFull {} => database.maintenance_close_full(caller, intent, deadline)?,
            Step::Capture {} => database.maintenance_capture(caller, intent, deadline)?,
            Step::Release {} => database.maintenance_release(caller, intent, deadline)?,
            Step::CompactCopy {} => database.maintenance_compact_copy(caller, intent, deadline)?,
            Step::CompactPromote {} => {
                entry.session = None;
                database.maintenance_compact_promote(caller, intent, deadline)?
            }
            Step::GcDiscover {} => {
                let collector = self.collector(principal.deployment)?;
                database.maintenance_gc_prepare(
                    caller,
                    intent,
                    collector.listings.as_ref(),
                    collector.garbage.as_ref(),
                    deadline,
                )?
            }
            Step::GcDispose {} => {
                let collector = self.collector(principal.deployment)?;
                database.maintenance_gc_resume(
                    caller,
                    intent,
                    collector.garbage.as_ref(),
                    deadline,
                )?
            }
            Step::OwnerPrepare {} => {
                let (head, _) = database.maintenance_owner_prepare(caller, intent, deadline)?;
                head
            }
            Step::OwnerClaim {
                expected_worker_instance,
            } => {
                entry.session = None;
                database.maintenance_owner_claim(
                    caller,
                    intent,
                    expected_worker_instance.0,
                    deadline,
                )?
            }
            Step::OwnerResume {
                expected_worker_instance,
            } => {
                entry.session = None;
                let (head, session) = database.maintenance_owner_resume(
                    caller,
                    intent,
                    expected_worker_instance.0,
                    path,
                    deadline,
                )?;
                // A historical Active observation never manufactures a Session.
                entry.session = session;
                head
            }
            Step::RetireStorage {} => {
                entry.session = None;
                let catalogue = Catalogue::new(
                    self.objects.clone(),
                    principal.deployment,
                    principal.tenant,
                    self.worker,
                    self.options.clone(),
                )?;
                catalogue.maintenance_retire_storage(
                    Caller {
                        principal: caller,
                        provision: principal.provision,
                    },
                    &entry.scope,
                    intent,
                    deadline,
                )?
            }
        };
        Ok(head)
    }
}
