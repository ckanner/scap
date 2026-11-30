use super::*;
use crate::format::*;
use crate::tests::{deadline, identity, sql, Memory, TEST_WINDOW};
use std::sync::atomic::Ordering;
use std::sync::Arc;

use crate::owner::{OwnerMode, OwnerNonces, OwnerPreparation, PrepareOwnerInput};
use crate::reclamation::tests::GarbageMemory;
use scap_object_store::{Condition, Objects, StoreError, Stored};

// Snapshot and owner descriptors retain the exact quoted S3 ETag. Keep the
// older raw in-memory fixture for its fault controls, but expose S3 syntax at
// the Objects boundary, as the existing owner and snapshot fixtures do.
struct Quoted(Arc<Memory>);

impl Objects for Quoted {
    fn get(&self, key: &str, maximum: usize, until: Instant) -> Result<Stored, StoreError> {
        let mut stored = self.0.get(key, maximum, until)?;
        stored.etag = format!("\"{}\"", stored.etag);
        Ok(stored)
    }

    fn put(
        &self,
        key: &str,
        bytes: &[u8],
        condition: Condition<'_>,
        until: Instant,
    ) -> Result<String, StoreError> {
        let condition = match condition {
            Condition::Absent => Condition::Absent,
            Condition::Match(etag) => Condition::Match(
                etag.strip_prefix('"')
                    .and_then(|value| value.strip_suffix('"'))
                    .unwrap(),
            ),
        };
        self.0
            .put(key, bytes, condition, until)
            .map(|etag| format!("\"{etag}\""))
    }
}

fn fixture() -> (Arc<Memory>, Database) {
    let (objects, mut database) = crate::tests::fixture();
    database.objects = Arc::new(Quoted(objects.clone()));
    (objects, database)
}

pub(crate) fn policy() -> MaintenancePolicy {
    MaintenancePolicy {
        version: 1,
        creator: 7,
        close_full: false,
        capture_every_closed_windows: None,
        keep_last_managed_points: 2,
        compact_every_closed_windows: None,
        gc: false,
        sweep_interval_ms: 1000,
        owner_policy_digest: Some("b".repeat(64)),
        activate_after_compaction: false,
        max_allocated_generations: 16,
        max_snapshot_attempts: 64,
        max_activation_attempts: 16,
        step_timeout_ms: 30_000,
        recovery_timeout_ms: 1_800_000,
    }
}

pub(crate) fn configured() -> (Arc<Memory>, Database, Head) {
    let (objects, database) = fixture();
    let before = database.read_head(deadline()).unwrap();
    let head = database
        .maintenance_configure(
            7,
            &ConfigureMaintenance {
                expected_head_serial: before.head.head_serial,
                expected_policy_epoch: None,
                policy: policy(),
                enabled: false,
                initial_snapshot_limits: Some(SnapshotLimits::default()),
                adoption: MaintenanceAdoption::None {},
            },
            deadline(),
        )
        .unwrap();
    (objects, database, head)
}

pub(crate) fn accept(
    database: &Database,
    action: MaintenanceAction,
    mode: MaintenanceMode,
) -> Head {
    let before = database.maintenance_status(7, deadline()).unwrap();
    database
        .maintenance_accept(
            7,
            &AcceptMaintenance {
                expected_head_serial: before.head_serial,
                policy_epoch: before.maintenance.as_ref().unwrap().policy_epoch,
                mode,
                action,
            },
            deadline(),
        )
        .unwrap()
}

pub(crate) fn reference(head: &Head) -> IntentRef {
    head.maintenance
        .as_ref()
        .unwrap()
        .pending
        .as_ref()
        .unwrap()
        .reference
        .clone()
}

fn cancel_current(database: &Database, pause_after: bool) -> Head {
    let head = database.maintenance_status(7, deadline()).unwrap();
    database
        .maintenance_cancel(
            7,
            &CancelMaintenance {
                expected_head_serial: head.head_serial,
                target: CancelTarget::Accepted {
                    intent: reference(&head),
                },
                pause_after,
            },
            deadline(),
        )
        .unwrap()
}

#[test]
fn explicit_configuration_is_metadata_only_and_automatic_work_remains_disabled() {
    let (objects, database) = fixture();
    let old = database.read_head(deadline()).unwrap().head;
    let operations = objects.operation_count();
    let configured = database
        .maintenance_configure(
            7,
            &ConfigureMaintenance {
                expected_head_serial: old.head_serial,
                expected_policy_epoch: None,
                policy: policy(),
                enabled: false,
                initial_snapshot_limits: Some(SnapshotLimits::default()),
                adoption: MaintenanceAdoption::None {},
            },
            deadline(),
        )
        .unwrap();
    assert_eq!(objects.operation_count() - operations, 2);
    assert_eq!(configured.format, 10);
    assert_eq!(configured.head_serial, old.head_serial + 1);
    assert_eq!(configured.revision, old.revision);
    assert_eq!(configured.transition, old.transition);
    assert_eq!(configured.data_root, old.data_root);
    assert_eq!(configured.windows, old.windows);
    assert!(configured.snapshots.as_ref().unwrap().is_empty());
    assert_eq!(configured.restore_origin, Some(None));
    assert!(!configured.maintenance.as_ref().unwrap().enabled);
    assert!(matches!(
        database.maintenance_accept(
            7,
            &AcceptMaintenance {
                expected_head_serial: configured.head_serial,
                policy_epoch: 1,
                mode: MaintenanceMode::Automatic,
                action: MaintenanceAction::Capture {},
            },
            deadline()
        ),
        Err(Error::Fenced)
    ));
    let pending = accept(
        &database,
        MaintenanceAction::Capture {},
        MaintenanceMode::Explicit,
    );
    let complete = database
        .maintenance_capture(7, &reference(&pending), deadline())
        .unwrap();
    assert_eq!(
        complete
            .maintenance
            .as_ref()
            .unwrap()
            .managed_snapshots
            .len(),
        1
    );
    assert_eq!(
        complete
            .maintenance
            .as_ref()
            .unwrap()
            .progress
            .captured_through_epoch,
        0
    );
}

#[test]
fn accepted_short_intent_blocks_new_business_but_known_results_and_acl_still_work() {
    let (_objects, database, _) = configured();
    let known = identity(1);
    database.cancel(7, &known, deadline()).unwrap();
    let pending = accept(
        &database,
        MaintenanceAction::Capture {},
        MaintenanceMode::Explicit,
    );
    assert!(matches!(
        database.cancel(7, &known, deadline()),
        Ok(crate::Resolution::Cancelled { .. })
    ));
    assert!(matches!(
        database.cancel(7, &identity(2), deadline()),
        Err(Error::Fenced)
    ));
    assert!(matches!(
        database.set_quota(7, pending.revision, 99, pending.quota.clone(), deadline()),
        Err(Error::Fenced)
    ));
    let changed = database
        .set_policy(7, pending.revision, 100, pending.policy.clone(), deadline())
        .unwrap();
    assert_eq!(changed.maintenance, pending.maintenance);
    assert!(matches!(
        database.maintenance_capture(7, &reference(&pending), deadline()),
        Err(Error::Conflict)
    ));
    let cancelled = cancel_current(&database, false);
    assert!(cancelled.maintenance.as_ref().unwrap().pending.is_none());
    assert_eq!(cancelled.revision, changed.revision);
    assert_eq!(
        cancelled
            .maintenance
            .as_ref()
            .unwrap()
            .last
            .as_ref()
            .unwrap()
            .outcome,
        MaintenanceOutcome::CancelledPastUnknown
    );
}

#[test]
fn half_window_capture_does_not_consume_the_full_window_boundary_after_restart() {
    let (objects, database, before) = configured();
    let mut automatic = policy();
    automatic.close_full = true;
    automatic.capture_every_closed_windows = Some(1);
    database
        .maintenance_configure(
            7,
            &ConfigureMaintenance {
                expected_head_serial: before.head_serial,
                expected_policy_epoch: Some(1),
                policy: automatic,
                enabled: true,
                initial_snapshot_limits: None,
                adoption: MaintenanceAdoption::None {},
            },
            deadline(),
        )
        .unwrap();
    database.cancel(7, &identity(1), deadline()).unwrap();
    let early = accept(
        &database,
        MaintenanceAction::Capture {},
        MaintenanceMode::Explicit,
    );
    let first = database
        .maintenance_capture(7, &reference(&early), deadline())
        .unwrap();
    assert_eq!(
        first
            .maintenance
            .as_ref()
            .unwrap()
            .progress
            .captured_through_epoch,
        0
    );
    for id in 2..=TEST_WINDOW as u64 {
        database.cancel(7, &identity(id), deadline()).unwrap();
    }
    let head = database.maintenance_status(7, deadline()).unwrap();
    assert!(head.windows[0].full(&head.retention));
    assert!(matches!(
        database.maintenance_accept(
            7,
            &AcceptMaintenance {
                expected_head_serial: head.head_serial,
                policy_epoch: 2,
                mode: MaintenanceMode::Automatic,
                action: MaintenanceAction::CloseFull {},
            },
            deadline()
        ),
        Err(Error::Fenced)
    ));
    let full = accept(
        &database,
        MaintenanceAction::Capture {},
        MaintenanceMode::Automatic,
    );
    let second = database
        .maintenance_capture(7, &reference(&full), deadline())
        .unwrap();
    assert_eq!(
        second
            .maintenance
            .as_ref()
            .unwrap()
            .progress
            .captured_through_epoch,
        1
    );
    let restarted = Database::with_options(
        Arc::new(Quoted(objects)),
        database.scope.clone(),
        database.worker,
        database.options.clone(),
    )
    .unwrap();
    let close = accept(
        &restarted,
        MaintenanceAction::CloseFull {},
        MaintenanceMode::Automatic,
    );
    let closed = restarted
        .maintenance_close_full(7, &reference(&close), deadline())
        .unwrap();
    assert_eq!(closed.request_epoch, 2);
    assert_eq!(
        closed
            .maintenance
            .as_ref()
            .unwrap()
            .progress
            .closed_through_epoch,
        1
    );
    assert!(matches!(
        restarted.lookup(7, &identity(1), deadline()),
        Ok(crate::Resolution::Cancelled { .. })
    ));
    assert_eq!(closed.snapshots.as_ref().unwrap().len(), 2);
}

#[test]
fn exact_ref_cancellation_pause_and_cancelled_admission_fence_old_first_dispatch() {
    let (_objects, database, head) = configured();
    let input = AcceptMaintenance {
        expected_head_serial: head.head_serial,
        policy_epoch: 1,
        mode: MaintenanceMode::Explicit,
        action: MaintenanceAction::Capture {},
    };
    let fenced = database
        .maintenance_cancel(
            7,
            &CancelMaintenance {
                expected_head_serial: head.head_serial,
                target: CancelTarget::Admission {
                    input: input.clone(),
                },
                pause_after: true,
            },
            deadline(),
        )
        .unwrap();
    assert_eq!(
        fenced
            .maintenance
            .as_ref()
            .unwrap()
            .progress
            .snapshot_attempts,
        0
    );
    assert_eq!(
        fenced
            .maintenance
            .as_ref()
            .unwrap()
            .last
            .as_ref()
            .unwrap()
            .outcome,
        MaintenanceOutcome::CancelledAdmission
    );
    assert!(matches!(
        database.maintenance_accept(7, &input, deadline()),
        Err(Error::Conflict)
    ));
    let pending = accept(
        &database,
        MaintenanceAction::Capture {},
        MaintenanceMode::Explicit,
    );
    let mut foreign = reference(&pending);
    foreign.intent_hash = "a".repeat(64);
    assert!(matches!(
        database.maintenance_cancel(
            7,
            &CancelMaintenance {
                expected_head_serial: pending.head_serial,
                target: CancelTarget::Accepted { intent: foreign },
                pause_after: false,
            },
            deadline()
        ),
        Err(Error::Conflict)
    ));
    let paused = database
        .maintenance_pause(7, pending.head_serial, 1, deadline())
        .unwrap();
    assert_eq!(
        paused.maintenance.as_ref().unwrap().pending,
        pending.maintenance.as_ref().unwrap().pending
    );
    assert!(matches!(
        database.maintenance_capture(7, &reference(&pending), deadline()),
        Err(Error::Conflict)
    ));
    cancel_current(&database, true);
}

#[test]
fn accepted_release_updates_both_exact_sets_and_completed_cancel_is_read_only() {
    let (objects, database, _) = configured();
    let pending = accept(
        &database,
        MaintenanceAction::Capture {},
        MaintenanceMode::Explicit,
    );
    let captured = database
        .maintenance_capture(7, &reference(&pending), deadline())
        .unwrap();
    let point = captured.snapshots.as_ref().unwrap()[0].reference.clone();
    let release = accept(
        &database,
        MaintenanceAction::Release { reference: point },
        MaintenanceMode::Explicit,
    );
    let released = database
        .maintenance_release(7, &reference(&release), deadline())
        .unwrap();
    assert!(released.snapshots.as_ref().unwrap().is_empty());
    assert!(released
        .maintenance
        .as_ref()
        .unwrap()
        .managed_snapshots
        .is_empty());
    assert_eq!(released.revision, captured.revision);
    let puts = objects.puts_for(&head_key(&database.scope));
    let observed = database
        .maintenance_cancel(
            7,
            &CancelMaintenance {
                expected_head_serial: released.head_serial,
                target: CancelTarget::Accepted {
                    intent: reference(&release),
                },
                pause_after: false,
            },
            deadline(),
        )
        .unwrap();
    assert_eq!(observed, released);
    assert_eq!(objects.puts_for(&head_key(&database.scope)), puts);
}

#[test]
fn persisted_original_candidate_never_rebinds_after_pause_or_a_lost_accept_reply() {
    let (objects, database, head) = configured();
    let base = database.read_head(deadline()).unwrap();
    let input = AcceptMaintenance {
        expected_head_serial: head.head_serial,
        policy_epoch: 1,
        mode: MaintenanceMode::Explicit,
        action: MaintenanceAction::Capture {},
    };
    let next = decision::prepare(&database, 7, &base, &input, deadline()).unwrap();
    let old = prepared(&database, &base, &next, deadline()).unwrap();
    database
        .maintenance_pause(7, head.head_serial, 1, deadline())
        .unwrap();
    assert!(matches!(old.publish(), Err(Error::Conflict)));
    let head = database.maintenance_status(7, deadline()).unwrap();
    let input = AcceptMaintenance {
        expected_head_serial: head.head_serial,
        ..input
    };
    objects.lose_next_cas();
    assert!(matches!(
        database.maintenance_accept(7, &input, deadline()),
        Err(Error::Store(scap_object_store::StoreError::Unknown))
    ));
    let observed = database.maintenance_status(7, deadline()).unwrap();
    assert_eq!(
        observed
            .maintenance
            .as_ref()
            .unwrap()
            .pending
            .as_ref()
            .unwrap()
            .original
            .admission,
        input
    );
    let complete = database
        .maintenance_capture(7, &reference(&observed), deadline())
        .unwrap();
    assert_eq!(
        complete
            .maintenance
            .as_ref()
            .unwrap()
            .progress
            .snapshot_attempts,
        1
    );
    assert_eq!(complete.snapshots.as_ref().unwrap().len(), 1);
}

#[test]
fn managed_copy_owner_and_gc_preserve_current_and_retained_roots_after_unknown_delete() {
    let (objects, database, _) = configured();
    let directory = tempfile::tempdir().unwrap();
    let mut create = sql("CREATE TABLE entries (value INTEGER)");
    create.extend(sql("INSERT INTO entries VALUES (1)"));
    let create_id = crate::request(1, 1, 7, &create).unwrap();
    database
        .execute(
            7,
            &create_id,
            &create,
            &directory.path().join("image"),
            deadline(),
        )
        .unwrap();
    let first = accept(
        &database,
        MaintenanceAction::Capture {},
        MaintenanceMode::Explicit,
    );
    database
        .maintenance_capture(7, &reference(&first), deadline())
        .unwrap();
    let write = sql("INSERT INTO entries VALUES (2)");
    let write_id = crate::request(1, 2, 7, &write).unwrap();
    let second_directory = tempfile::tempdir().unwrap();
    database
        .execute(
            7,
            &write_id,
            &write,
            &second_directory.path().join("image"),
            deadline(),
        )
        .unwrap();
    let second = accept(
        &database,
        MaintenanceAction::Capture {},
        MaintenanceMode::Explicit,
    );
    let captured = database
        .maintenance_capture(7, &reference(&second), deadline())
        .unwrap();
    let retained = captured.snapshots.as_ref().unwrap().clone();
    assert_ne!(retained[0].point.data_root, retained[1].point.data_root);
    let copy = accept(
        &database,
        MaintenanceAction::Compact {},
        MaintenanceMode::Explicit,
    );
    let sealed = database
        .maintenance_compact_copy(7, &reference(&copy), deadline())
        .unwrap();
    assert_eq!(
        sealed.storage.plan.as_ref().unwrap().phase,
        CopyPhase::Sealed
    );
    let promoted = database
        .maintenance_compact_promote(7, &reference(&copy), deadline())
        .unwrap();
    assert_eq!(promoted.storage.active_generation, 2);
    assert_eq!(promoted.snapshots.as_ref().unwrap(), &retained);
    assert!(
        promoted
            .maintenance
            .as_ref()
            .unwrap()
            .progress
            .need_activation
    );
    assert!(!promoted.active);
    let activation = accept(
        &database,
        MaintenanceAction::OwnerActivate {},
        MaintenanceMode::Explicit,
    );
    database
        .maintenance_owner_prepare(7, &reference(&activation), deadline())
        .unwrap();
    let claimed = database
        .maintenance_owner_claim(7, &reference(&activation), 10, deadline())
        .unwrap();
    assert!(claimed.owner_plan.as_ref().unwrap().pending());
    assert!(matches!(
        database.maintenance_pause(7, claimed.head_serial, 1, deadline()),
        Err(Error::Fenced)
    ));
    let restore = tempfile::tempdir().unwrap();
    let (active, session) = database
        .maintenance_owner_resume(
            7,
            &reference(&activation),
            10,
            &restore.path().join("image"),
            deadline(),
        )
        .unwrap();
    assert!(active.active && session.is_some());
    drop(session);
    assert!(
        !active
            .maintenance
            .as_ref()
            .unwrap()
            .progress
            .need_activation
    );
    let garbage = GarbageMemory::new(objects.clone());
    let sweep = accept(
        &database,
        MaintenanceAction::GcPage {},
        MaintenanceMode::Explicit,
    );
    let batch = database
        .maintenance_gc_prepare(7, &reference(&sweep), &garbage, &garbage, deadline())
        .unwrap();
    assert!(batch.storage.sweep.is_some());
    garbage.lose_delete.store(true, Ordering::Release);
    assert!(matches!(
        database.maintenance_gc_resume(7, &reference(&sweep), &garbage, deadline()),
        Err(Error::Gc(scap_object_store::GcError::Unknown))
    ));
    let current = database.maintenance_status(7, deadline()).unwrap();
    assert_eq!(
        current.maintenance.as_ref().unwrap().progress.gc,
        sweep.maintenance.as_ref().unwrap().progress.gc
    );
    let finished = database
        .maintenance_gc_resume(7, &reference(&sweep), &garbage, deadline())
        .unwrap();
    assert!(finished.storage.sweep.is_none());
    assert!(finished.maintenance.as_ref().unwrap().pending.is_none());
    for point in &retained {
        assert!(objects
            .entries()
            .iter()
            .any(|(key, _)| key == &object_key(&database.scope, 2, &point.point.data_root)));
    }
    assert!(matches!(
        database.lookup(7, &create_id, deadline()),
        Ok(crate::Resolution::Committed { .. })
    ));
    assert!(matches!(
        database.lookup(7, &write_id, deadline()),
        Ok(crate::Resolution::Committed { .. })
    ));
    assert!(objects
        .entries()
        .iter()
        .all(|(key, _)| !key.starts_with(&object_key(&database.scope, 1, ""))));
}

#[test]
fn adopting_an_inactive_sweep_preserves_activation_priority_after_completion() {
    let (objects, database) = fixture();
    let head = database.status(7, deadline()).unwrap();
    let copying = database
        .compact_begin(7, head.head_serial, deadline())
        .unwrap();
    let serial = copying.storage.plan.as_ref().unwrap().serial;
    database.compact_copy(7, serial, deadline()).unwrap();
    let promoted = database.compact_promote(7, serial, deadline()).unwrap();
    let garbage = GarbageMemory::new(objects);
    let legacy = database
        .gc_prepare(
            7,
            promoted.head_serial,
            1,
            None,
            &garbage,
            &garbage,
            deadline(),
        )
        .unwrap();
    let batch = legacy.head.storage.sweep.as_ref().unwrap().serial;
    let mut automatic = policy();
    automatic.gc = true;
    automatic.activate_after_compaction = true;
    let adopted = database
        .maintenance_configure(
            7,
            &ConfigureMaintenance {
                expected_head_serial: legacy.head.head_serial,
                expected_policy_epoch: None,
                policy: automatic,
                enabled: true,
                initial_snapshot_limits: Some(SnapshotLimits::default()),
                adoption: MaintenanceAdoption::Sweep {
                    batch_serial: batch,
                },
            },
            deadline(),
        )
        .unwrap();
    assert!(
        adopted
            .maintenance
            .as_ref()
            .unwrap()
            .progress
            .need_activation
    );
    let complete = database
        .maintenance_gc_resume(7, &reference(&adopted), &garbage, deadline())
        .unwrap();
    assert!(
        complete
            .maintenance
            .as_ref()
            .unwrap()
            .progress
            .need_activation
    );
    assert!(matches!(
        database.maintenance_accept(
            7,
            &AcceptMaintenance {
                expected_head_serial: complete.head_serial,
                policy_epoch: 1,
                mode: MaintenanceMode::Automatic,
                action: MaintenanceAction::GcPage {},
            },
            deadline()
        ),
        Err(Error::Fenced)
    ));
    let activation = accept(
        &database,
        MaintenanceAction::OwnerActivate {},
        MaintenanceMode::Automatic,
    );
    database
        .maintenance_owner_prepare(7, &reference(&activation), deadline())
        .unwrap();
    database
        .maintenance_owner_claim(7, &reference(&activation), 10, deadline())
        .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let (active, session) = database
        .maintenance_owner_resume(
            7,
            &reference(&activation),
            10,
            &directory.path().join("image"),
            deadline(),
        )
        .unwrap();
    assert!(active.active && session.is_some());
    assert!(
        !active
            .maintenance
            .as_ref()
            .unwrap()
            .progress
            .need_activation
    );
}

#[test]
fn managed_owner_cancellation_uses_one_original_business_transition_and_pause() {
    let (_objects, database, _) = configured();
    let copy = accept(
        &database,
        MaintenanceAction::Compact {},
        MaintenanceMode::Explicit,
    );
    let cancelled_copy = cancel_current(&database, false);
    assert!(cancelled_copy.storage.plan.is_none());
    assert_eq!(cancelled_copy.storage.allocated_through, 2);
    assert!(cancelled_copy.storage.retired(2));
    assert!(matches!(
        database.maintenance_compact_copy(7, &reference(&copy), deadline()),
        Err(Error::Conflict)
    ));
    let activation = accept(
        &database,
        MaintenanceAction::OwnerActivate {},
        MaintenanceMode::Explicit,
    );
    database
        .maintenance_owner_prepare(7, &reference(&activation), deadline())
        .unwrap();
    let claimed = database
        .maintenance_owner_claim(7, &reference(&activation), 10, deadline())
        .unwrap();
    let aborted = cancel_current(&database, true);
    assert_eq!(aborted.revision, claimed.revision + 1);
    assert_eq!(aborted.head_serial, claimed.head_serial + 1);
    assert_eq!(
        aborted.owner_plan.as_ref().unwrap().phase.kind,
        OwnerPhaseKind::Aborted
    );
    assert!(aborted.maintenance.as_ref().unwrap().pending.is_none());
    assert!(!aborted.maintenance.as_ref().unwrap().enabled);
    assert!(
        aborted
            .maintenance
            .as_ref()
            .unwrap()
            .progress
            .need_activation
    );
    assert!(matches!(
        database.maintenance_owner_claim(7, &reference(&activation), 10, deadline()),
        Err(Error::Conflict)
    ));
}

#[test]
fn independent_owner_clears_flag_only_on_current_active_cas_not_historical_observation() {
    let (objects, database, _) = configured();
    accept(
        &database,
        MaintenanceAction::Compact {},
        MaintenanceMode::Explicit,
    );
    let idle = cancel_current(&database, false);
    let input = PrepareOwnerInput {
        creator: 7,
        operation: 800,
        expected_revision: idle.revision,
        expected_head_serial: idle.head_serial,
        mode: OwnerMode::Activate,
        target_worker: 10,
        nonces: OwnerNonces {
            claim: 801,
            cancel: 802,
            activate: 803,
            abort: 804,
        },
    };
    let OwnerPreparation::Prepared(prepared) =
        database.owner_prepare(7, &input, deadline()).unwrap()
    else {
        panic!("fresh independent input")
    };
    database
        .owner_claim(7, &prepared.reference, deadline())
        .unwrap();
    objects.fail(
        true,
        head_key(&database.scope),
        scap_object_store::StoreError::Conflict,
    );
    let failed_directory = tempfile::tempdir().unwrap();
    assert!(matches!(
        database.owner_resume(
            7,
            &prepared.reference,
            &failed_directory.path().join("image"),
            deadline()
        ),
        Err(Error::Conflict)
    ));
    assert!(
        database
            .maintenance_status(7, deadline())
            .unwrap()
            .maintenance
            .as_ref()
            .unwrap()
            .progress
            .need_activation
    );
    let directory = tempfile::tempdir().unwrap();
    let (active, session) = database
        .owner_resume(
            7,
            &prepared.reference,
            &directory.path().join("image"),
            deadline(),
        )
        .unwrap();
    drop(session);
    assert!(
        !active
            .head
            .maintenance
            .as_ref()
            .unwrap()
            .progress
            .need_activation
    );
    assert_eq!(
        active
            .head
            .maintenance
            .as_ref()
            .unwrap()
            .progress
            .activation_attempts,
        0
    );
    accept(
        &database,
        MaintenanceAction::Compact {},
        MaintenanceMode::Explicit,
    );
    let inactive = cancel_current(&database, false);
    let writes = objects.puts_for(&head_key(&database.scope));
    let other_directory = tempfile::tempdir().unwrap();
    let (historical, session) = database
        .owner_resume(
            7,
            &prepared.reference,
            &other_directory.path().join("image"),
            deadline(),
        )
        .unwrap();
    assert!(session.is_none());
    assert_eq!(historical.head, inactive);
    assert!(
        historical
            .head
            .maintenance
            .as_ref()
            .unwrap()
            .progress
            .need_activation
    );
    assert_eq!(objects.puts_for(&head_key(&database.scope)), writes);
}

#[test]
fn retired_storage_requires_explicit_original_source_and_preserves_final_seal() {
    let (objects, database, configured) = configured();
    let deleted = database
        .set_lifecycle(7, configured.revision, 200, Lifecycle::Deleted, deadline())
        .unwrap();
    let automatic = AcceptMaintenance {
        expected_head_serial: deleted.head_serial,
        policy_epoch: 1,
        mode: MaintenanceMode::Automatic,
        action: MaintenanceAction::RetireStorage {
            source: RetirementSource::Direct {},
        },
    };
    // Even an enabled GC policy is not authority to retire the final active generation.
    let mut enabled_policy = policy();
    enabled_policy.gc = true;
    let enabled = database
        .maintenance_configure(
            7,
            &ConfigureMaintenance {
                expected_head_serial: deleted.head_serial,
                expected_policy_epoch: Some(1),
                policy: enabled_policy,
                enabled: true,
                initial_snapshot_limits: None,
                adoption: MaintenanceAdoption::None {},
            },
            deadline(),
        )
        .unwrap();
    let automatic = AcceptMaintenance {
        expected_head_serial: enabled.head_serial,
        policy_epoch: 2,
        ..automatic
    };
    assert!(matches!(
        database.maintenance_accept(7, &automatic, deadline()),
        Err(Error::Fenced)
    ));
    let mut foreign = automatic.clone();
    foreign.mode = MaintenanceMode::Explicit;
    foreign.action = MaintenanceAction::RetireStorage {
        source: RetirementSource::Named {
            creation: NamedCreation {
                creator: 7,
                operation: 1,
                name_hash: "a".repeat(64),
                descriptor_hash: "b".repeat(64),
            },
            deletion: NamedDeletion {
                kind: NamedDeletionKind::Abort,
                principal: 7,
                operation: 2,
                expected_name_revision: 1,
                expected_head_revision: None,
                nonce: 3,
                descriptor_hash: "c".repeat(64),
            },
        },
    };
    assert!(matches!(
        database.maintenance_accept(7, &foreign, deadline()),
        Err(Error::Conflict)
    ));
    let pending = accept(
        &database,
        MaintenanceAction::RetireStorage {
            source: RetirementSource::Direct {},
        },
        MaintenanceMode::Explicit,
    );
    let catalogue = crate::catalogue::Catalogue::new(
        database.objects.clone(),
        database.scope.deployment,
        database.scope.tenant,
        10,
        database.options.clone(),
    )
    .unwrap();
    let sealed = catalogue
        .maintenance_retire_storage(
            crate::catalogue::Caller {
                principal: 7,
                provision: false,
            },
            &database.scope,
            &reference(&pending),
            deadline(),
        )
        .unwrap();
    assert!(sealed.storage.terminal.is_some());
    assert!(!sealed.active);
    assert_eq!(sealed.revision, deleted.revision);
    assert_eq!(
        sealed
            .maintenance
            .as_ref()
            .unwrap()
            .last
            .as_ref()
            .unwrap()
            .outcome,
        MaintenanceOutcome::Completed
    );
    assert!(matches!(
        database.maintenance_accept(7, &automatic, deadline()),
        Err(Error::Conflict)
    ));
    let before = objects.puts_for(&head_key(&database.scope));
    assert!(matches!(
        catalogue.maintenance_retire_storage(
            crate::catalogue::Caller {
                principal: 7,
                provision: false
            },
            &database.scope,
            &reference(&pending),
            deadline()
        ),
        Err(crate::catalogue::CatalogueError::Conflict)
    ));
    assert_eq!(objects.puts_for(&head_key(&database.scope)), before);
}

fn compacted_fixture() -> (Arc<Memory>, Database, Head) {
    let (objects, database) = fixture();
    let before = database.status(7, deadline()).unwrap();
    let copying = database
        .compact_begin(7, before.head_serial, deadline())
        .unwrap();
    let serial = copying.storage.plan.as_ref().unwrap().serial;
    database.compact_copy(7, serial, deadline()).unwrap();
    let promoted = database.compact_promote(7, serial, deadline()).unwrap();
    let active = database
        .activate(7, promoted.revision, 99, deadline())
        .unwrap();
    let head = database
        .maintenance_configure(
            7,
            &ConfigureMaintenance {
                expected_head_serial: active.head_serial,
                expected_policy_epoch: None,
                policy: policy(),
                enabled: false,
                initial_snapshot_limits: Some(SnapshotLimits::default()),
                adoption: MaintenanceAdoption::None {},
            },
            deadline(),
        )
        .unwrap();
    (objects, database, head)
}

struct ForbidListing;

impl scap_object_store::Listings for ForbidListing {
    fn list_page(
        &self,
        _: &scap_object_store::ListRequest<'_>,
        _: Instant,
    ) -> Result<scap_object_store::ListPage, scap_object_store::ListError> {
        panic!("an active generation must not be listed as disposable");
    }
}

#[test]
fn durable_gc_cursor_fairly_revisits_a_late_lower_key_without_touching_active_generation() {
    let (objects, database, head) = compacted_fixture();
    let active_prefix = object_key(&database.scope, 2, "");
    let active_before: Vec<_> = objects
        .entries()
        .into_iter()
        .filter(|(key, _)| key.starts_with(&active_prefix))
        .collect();
    let mut candidates = Vec::new();
    for byte in 0..=MAX_SWEEP_ENTRIES + 2 {
        let bytes = encode_object(&Envelope {
            format: 2,
            scope: database.scope.clone(),
            payload: Payload::Chunk {
                first_page: 1,
                bytes: vec![byte as u8; PAGE_SIZE],
            },
        })
        .unwrap();
        let hash = digest(&bytes);
        candidates.push((hash, bytes));
    }
    candidates.sort_by(|a, b| a.0.cmp(&b.0));
    let (late_hash, late_bytes) = candidates.remove(0);
    let late_key = object_key(&database.scope, 1, &late_hash);
    for (hash, bytes) in candidates {
        objects.set(object_key(&database.scope, 1, &hash), bytes);
    }
    let garbage = GarbageMemory::new(objects.clone());
    let first = accept(
        &database,
        MaintenanceAction::GcPage {},
        MaintenanceMode::Explicit,
    );
    let prepared = database
        .maintenance_gc_prepare(7, &reference(&first), &garbage, &garbage, deadline())
        .unwrap();
    let checkpoint = prepared.storage.sweep.as_ref().unwrap();
    assert_eq!(checkpoint.entries.len(), MAX_SWEEP_ENTRIES);
    assert!(!checkpoint.exhausted);
    assert!(checkpoint.next_after.as_ref().unwrap() > &late_hash);
    database
        .maintenance_gc_resume(7, &reference(&first), &garbage, deadline())
        .unwrap();
    objects.set(late_key.clone(), late_bytes);
    let restarted = Database::with_options(
        database.objects.clone(),
        database.scope.clone(),
        database.worker,
        database.options.clone(),
    )
    .unwrap();
    let second = accept(
        &restarted,
        MaintenanceAction::GcPage {},
        MaintenanceMode::Explicit,
    );
    let prepared = restarted
        .maintenance_gc_prepare(7, &reference(&second), &garbage, &garbage, deadline())
        .unwrap();
    assert!(prepared
        .storage
        .sweep
        .as_ref()
        .unwrap()
        .entries
        .iter()
        .all(|entry| entry.hash != late_hash));
    let finished = restarted
        .maintenance_gc_resume(7, &reference(&second), &garbage, deadline())
        .unwrap();
    assert_eq!(
        finished
            .maintenance
            .as_ref()
            .unwrap()
            .progress
            .gc
            .generation,
        2
    );
    assert!(objects.entries().iter().any(|(key, _)| key == &late_key));
    let skip = accept(
        &restarted,
        MaintenanceAction::GcPage {},
        MaintenanceMode::Explicit,
    );
    let end = restarted
        .maintenance_gc_prepare(7, &reference(&skip), &ForbidListing, &garbage, deadline())
        .unwrap();
    assert!(end.maintenance.as_ref().unwrap().progress.gc.at_round_end);
    assert_eq!(end.storage, head.storage);
    let next_round = accept(
        &restarted,
        MaintenanceAction::GcPage {},
        MaintenanceMode::Explicit,
    );
    let cursor = &next_round.maintenance.as_ref().unwrap().progress.gc;
    assert_eq!((cursor.round, cursor.generation), (2, 1));
    assert!(cursor.after.is_none());
    let page = restarted
        .maintenance_gc_prepare(7, &reference(&next_round), &garbage, &garbage, deadline())
        .unwrap();
    assert_eq!(page.storage.sweep.as_ref().unwrap().entries.len(), 1);
    assert_eq!(
        page.storage.sweep.as_ref().unwrap().entries[0].hash,
        late_hash
    );
    restarted
        .maintenance_gc_resume(7, &reference(&next_round), &garbage, deadline())
        .unwrap();
    assert!(objects.entries().iter().all(|(key, _)| key != &late_key));
    let active_after: Vec<_> = objects
        .entries()
        .into_iter()
        .filter(|(key, _)| key.starts_with(&active_prefix))
        .collect();
    assert_eq!(active_after, active_before);
}

struct VanishingList<'a> {
    inner: &'a GarbageMemory,
    objects: &'a Memory,
}

impl scap_object_store::Listings for VanishingList<'_> {
    fn list_page(
        &self,
        request: &scap_object_store::ListRequest<'_>,
        until: Instant,
    ) -> Result<scap_object_store::ListPage, scap_object_store::ListError> {
        let page = scap_object_store::Listings::list_page(self.inner, request, until)?;
        for entry in &page.entries {
            self.objects.remove(&entry.key);
        }
        Ok(page)
    }
}

#[test]
fn empty_or_all_missing_gc_page_commits_cursor_once_and_cancel_keeps_original_cursor() {
    for missing in [false, true] {
        let (objects, database, _) = compacted_fixture();
        let garbage = GarbageMemory::new(objects.clone());
        if !missing {
            let prefix = object_key(&database.scope, 1, "");
            for (key, _) in objects.entries() {
                if key.starts_with(&prefix) {
                    objects.remove(&key);
                }
            }
        }
        let pending = accept(
            &database,
            MaintenanceAction::GcPage {},
            MaintenanceMode::Explicit,
        );
        let serial = pending.head_serial;
        let done = database
            .maintenance_gc_prepare(
                7,
                &reference(&pending),
                &VanishingList {
                    inner: &garbage,
                    objects: &objects,
                },
                &garbage,
                deadline(),
            )
            .unwrap();
        assert_eq!(done.head_serial, serial + 1);
        assert!(done.storage.sweep.is_none());
        assert!(done.maintenance.as_ref().unwrap().pending.is_none());
        assert_eq!(done.maintenance.as_ref().unwrap().progress.gc.generation, 2);
        let next = accept(
            &database,
            MaintenanceAction::GcPage {},
            MaintenanceMode::Explicit,
        );
        let cancelled = cancel_current(&database, false);
        assert_eq!(
            cancelled.maintenance.as_ref().unwrap().progress.gc,
            next.maintenance.as_ref().unwrap().progress.gc
        );
        assert!(matches!(
            database.maintenance_gc_prepare(7, &reference(&next), &garbage, &garbage, deadline()),
            Err(Error::Conflict)
        ));
    }
}

#[test]
fn metadata_cannot_consume_the_serials_needed_to_cancel_delete_and_seal() {
    let (objects, database, _) = configured();
    crate::tests::replace_head(&objects, &database, |head| head.head_serial = u64::MAX - 7);
    let pending = accept(
        &database,
        MaintenanceAction::GcPage {},
        MaintenanceMode::Explicit,
    );
    assert_eq!(pending.head_serial, u64::MAX - 6);
    let writes = objects.puts_for(&head_key(&database.scope));
    assert!(matches!(
        database.set_policy(7, pending.revision, 500, pending.policy.clone(), deadline()),
        Err(Error::Limit)
    ));
    assert!(matches!(
        database.set_quota(7, pending.revision, 501, pending.quota.clone(), deadline()),
        Err(Error::Limit)
    ));
    assert!(matches!(
        database.maintenance_pause(7, pending.head_serial, 1, deadline()),
        Err(Error::Limit)
    ));
    assert_eq!(objects.puts_for(&head_key(&database.scope)), writes);
    assert_eq!(database.maintenance_status(7, deadline()).unwrap(), pending);
    let cancelled = cancel_current(&database, false);
    let deleted = database
        .set_lifecycle(7, cancelled.revision, 502, Lifecycle::Deleted, deadline())
        .unwrap();
    assert_eq!(deleted.head_serial, u64::MAX - 4);
    let retirement = accept(
        &database,
        MaintenanceAction::RetireStorage {
            source: RetirementSource::Direct {},
        },
        MaintenanceMode::Explicit,
    );
    let sealed = database
        .maintenance_retire_storage(7, &reference(&retirement), deadline())
        .unwrap();
    assert_eq!(sealed.head_serial, u64::MAX - 2);
    assert!(sealed.storage.terminal.is_some());
}

#[test]
fn copy_adoption_keeps_exact_original_closure_for_both_snapshot_formats_and_phases() {
    for retained in [false, true] {
        for sealed in [false, true] {
            let (_objects, database) = fixture();
            if retained {
                let head = database.snapshot_list(7, deadline()).unwrap();
                let point = database
                    .snapshot_prepare(
                        7,
                        &crate::snapshot::PrepareSnapshotInput {
                            creator: 7,
                            operation: 700,
                            expected_revision: head.revision,
                            expected_head_serial: head.head_serial,
                            label: "unmanaged".into(),
                        },
                        deadline(),
                    )
                    .unwrap();
                database
                    .snapshot_capture(7, &point.reference, deadline())
                    .unwrap();
            }
            let head = database.status(7, deadline()).unwrap();
            let plan = database
                .compact_begin(7, head.head_serial, deadline())
                .unwrap();
            let serial = plan.storage.plan.as_ref().unwrap().serial;
            if sealed {
                database.compact_copy(7, serial, deadline()).unwrap();
            }
            let before = database.read_head(deadline()).unwrap().head;
            let old_basis = before.storage.plan.as_ref().unwrap().basis.clone();
            let input = ConfigureMaintenance {
                expected_head_serial: before.head_serial,
                expected_policy_epoch: None,
                policy: policy(),
                enabled: false,
                initial_snapshot_limits: if retained {
                    None
                } else {
                    Some(SnapshotLimits::default())
                },
                adoption: MaintenanceAdoption::Copy {
                    plan_serial: serial,
                },
            };
            for wrong in [
                MaintenanceAdoption::None {},
                MaintenanceAdoption::Copy {
                    plan_serial: serial + 1,
                },
                MaintenanceAdoption::Sweep {
                    batch_serial: serial,
                },
            ] {
                assert!(matches!(
                    database.maintenance_configure(
                        7,
                        &ConfigureMaintenance {
                            adoption: wrong,
                            ..input.clone()
                        },
                        deadline()
                    ),
                    Err(Error::Conflict)
                ));
            }
            let adopted = database
                .maintenance_configure(7, &input, deadline())
                .unwrap();
            let plan = adopted.storage.plan.as_ref().unwrap();
            assert_eq!(adopted.head_serial, before.head_serial + 1);
            assert_eq!(adopted.revision, before.revision);
            assert_eq!((plan.serial, plan.source, plan.target), (serial, 1, 2));
            assert_eq!(plan.basis.data_root, old_basis.data_root);
            assert_eq!(plan.basis.windows, old_basis.windows);
            assert_eq!(plan.basis.snapshots, adopted.snapshots);
            assert_eq!(plan.basis.snapshot_limits, adopted.snapshot_limits);
            let intent = adopted
                .maintenance
                .as_ref()
                .unwrap()
                .pending
                .as_ref()
                .unwrap();
            let OriginalWork::Compact {
                adoption: Some(original),
                basis_hash,
                ..
            } = &intent.original.payload
            else {
                panic!("adopted original basis is retained");
            };
            assert_eq!(original.adopted_from_format, before.format);
            assert_eq!(
                original.original_basis_hash,
                crate::maintenance_validation::copy_basis_digest(&old_basis)
            );
            assert_eq!(
                *basis_hash,
                crate::maintenance_validation::copy_basis_digest(&plan.basis)
            );
            if retained {
                assert_eq!(plan.basis, old_basis);
            } else {
                assert!(old_basis.snapshots.is_none());
                assert_ne!(*basis_hash, original.original_basis_hash);
            }
            let copied = database
                .maintenance_compact_copy(7, &reference(&adopted), deadline())
                .unwrap();
            if sealed {
                assert_eq!(copied, adopted);
            }
            let promoted = database
                .maintenance_compact_promote(7, &reference(&adopted), deadline())
                .unwrap();
            assert_eq!(promoted.storage.active_generation, 2);
            assert_eq!(promoted.data_root, before.data_root);
            assert_eq!(promoted.windows, before.windows);
            assert_eq!(
                promoted.snapshots.as_deref().unwrap(),
                before.snapshots.as_deref().unwrap_or(&[])
            );
            assert!(promoted
                .maintenance
                .as_ref()
                .unwrap()
                .managed_snapshots
                .is_empty());
        }
    }
}

#[test]
fn reconfiguration_never_refunds_accepted_attempts_or_allocated_generations() {
    let (_objects, database, _) = configured();
    accept(
        &database,
        MaintenanceAction::Capture {},
        MaintenanceMode::Explicit,
    );
    cancel_current(&database, false);
    accept(
        &database,
        MaintenanceAction::Compact {},
        MaintenanceMode::Explicit,
    );
    cancel_current(&database, false);
    accept(
        &database,
        MaintenanceAction::OwnerActivate {},
        MaintenanceMode::Explicit,
    );
    let idle = cancel_current(&database, false);
    let old = idle.maintenance.as_ref().unwrap();
    assert_eq!(
        (
            idle.storage.allocated_through,
            old.progress.snapshot_attempts,
            old.progress.activation_attempts
        ),
        (2, 1, 1)
    );
    let input = ConfigureMaintenance {
        expected_head_serial: idle.head_serial,
        expected_policy_epoch: Some(1),
        policy: policy(),
        enabled: false,
        initial_snapshot_limits: None,
        adoption: MaintenanceAdoption::None {},
    };
    for lower in 0..3 {
        let mut changed = input.clone();
        match lower {
            0 => changed.policy.max_allocated_generations = 1,
            1 => changed.policy.max_snapshot_attempts = 0,
            _ => changed.policy.max_activation_attempts = 0,
        }
        assert!(matches!(
            database.maintenance_configure(7, &changed, deadline()),
            Err(Error::Limit)
        ));
    }
    for mismatch in 0..4 {
        let mut changed = input.clone();
        match mismatch {
            0 => changed.expected_head_serial -= 1,
            1 => changed.expected_policy_epoch = None,
            2 => changed.initial_snapshot_limits = Some(SnapshotLimits::default()),
            _ => changed.adoption = MaintenanceAdoption::Copy { plan_serial: 1 },
        }
        assert!(matches!(
            database.maintenance_configure(7, &changed, deadline()),
            Err(Error::Conflict)
        ));
    }
    let changed = database
        .maintenance_configure(7, &input, deadline())
        .unwrap();
    let new = changed.maintenance.as_ref().unwrap();
    assert_eq!(new.policy_epoch, 2);
    assert_eq!(new.issued_through, old.issued_through);
    assert_eq!(new.progress, old.progress);
    assert_eq!(new.last, old.last);
    assert_eq!(new.managed_snapshots, old.managed_snapshots);
}

#[derive(Clone)]
enum FaultCall {
    Configure(ConfigureMaintenance),
    Accept(AcceptMaintenance),
    Pause {
        serial: u64,
        epoch: u64,
    },
    Cancel(CancelMaintenance),
    Advance {
        reference: IntentRef,
        step: AdvanceStep,
    },
}

impl FaultCall {
    fn run(
        &self,
        db: &Database,
        garbage: &GarbageMemory,
        directory: &std::path::Path,
    ) -> Result<(), Error> {
        match self {
            Self::Configure(input) => db.maintenance_configure(7, input, deadline()).map(drop),
            Self::Accept(input) => db.maintenance_accept(7, input, deadline()).map(drop),
            Self::Pause { serial, epoch } => db
                .maintenance_pause(7, *serial, *epoch, deadline())
                .map(drop),
            Self::Cancel(input) => db.maintenance_cancel(7, input, deadline()).map(drop),
            Self::Advance { reference, step } => match step {
                AdvanceStep::CloseFull {} => db
                    .maintenance_close_full(7, reference, deadline())
                    .map(drop),
                AdvanceStep::Capture {} => {
                    db.maintenance_capture(7, reference, deadline()).map(drop)
                }
                AdvanceStep::Release {} => {
                    db.maintenance_release(7, reference, deadline()).map(drop)
                }
                AdvanceStep::CompactCopy {} => db
                    .maintenance_compact_copy(7, reference, deadline())
                    .map(drop),
                AdvanceStep::CompactPromote {} => db
                    .maintenance_compact_promote(7, reference, deadline())
                    .map(drop),
                AdvanceStep::GcDiscover {} => db
                    .maintenance_gc_prepare(7, reference, garbage, garbage, deadline())
                    .map(drop),
                AdvanceStep::GcDispose {} => db
                    .maintenance_gc_resume(7, reference, garbage, deadline())
                    .map(drop),
                AdvanceStep::OwnerPrepare {} => db
                    .maintenance_owner_prepare(7, reference, deadline())
                    .map(drop),
                AdvanceStep::OwnerClaim {
                    expected_worker_instance,
                } => db
                    .maintenance_owner_claim(7, reference, *expected_worker_instance, deadline())
                    .map(drop),
                AdvanceStep::OwnerResume {
                    expected_worker_instance,
                } => db
                    .maintenance_owner_resume(
                        7,
                        reference,
                        *expected_worker_instance,
                        directory,
                        deadline(),
                    )
                    .map(drop),
                AdvanceStep::RetireStorage {} => db
                    .maintenance_retire_storage(7, reference, deadline())
                    .map(drop),
            },
        }
    }
}

fn fork_database(objects: &Memory, database: &Database) -> (Arc<Memory>, Database) {
    let fork = objects.fork();
    let db = Database::with_options(
        Arc::new(Quoted(fork.clone())),
        database.scope.clone(),
        database.worker,
        database.options.clone(),
    )
    .unwrap();
    (fork, db)
}

fn fault_each_io(objects: Arc<Memory>, database: Database, call: FaultCall, label: &str) {
    let (success, db) = fork_database(&objects, &database);
    let directory = tempfile::tempdir().unwrap();
    call.run(
        &db,
        &GarbageMemory::new(success.clone()),
        &directory.path().join("image"),
    )
    .unwrap();
    let operations = success.operation_count();
    assert!(
        operations >= 2,
        "{label} must include exact original HEAD admission"
    );
    for offset in 1..=operations {
        let (failed, db) = fork_database(&objects, &database);
        failed.fail_after(offset);
        let directory = tempfile::tempdir().unwrap();
        let result = call.run(
            &db,
            &GarbageMemory::new(failed.clone()),
            &directory.path().join("image"),
        );
        assert!(
            matches!(
                result,
                Err(Error::Unknown
                    | Error::Store(StoreError::Unknown)
                    | Error::Gc(scap_object_store::GcError::Unknown))
            ),
            "{label} I/O {offset}: {result:?}"
        );
        let trace = failed.operation_trace();
        // S1 and owner keep their pre-existing bounded authorization barriers:
        // buffered raw errors are interpreted only after the fresh HEAD. They
        // may finish at most the original two metadata GETs, never publish or
        // enter another phase in response to this invocation's UNKNOWN.
        assert!(
            trace.len() <= offset + 2,
            "{label} restarted after UNKNOWN {offset}: {trace:?}"
        );
        for (put, key) in &trace[offset..] {
            assert!(
                !put && (key == &head_key(&db.scope)
                    || key.starts_with(&crate::snapshot_records::prefix(&db.scope))),
                "{label} performed new work after UNKNOWN {offset}: {trace:?}"
            );
        }
    }
}

#[test]
fn every_typed_maintenance_io_keeps_unknown_and_only_finishes_original_read_barriers() {
    let (objects, db, head) = configured();
    fault_each_io(
        objects.clone(),
        db.clone(),
        FaultCall::Configure(ConfigureMaintenance {
            expected_head_serial: head.head_serial,
            expected_policy_epoch: Some(1),
            policy: policy(),
            enabled: false,
            initial_snapshot_limits: None,
            adoption: MaintenanceAdoption::None {},
        }),
        "configure",
    );
    let admission = AcceptMaintenance {
        expected_head_serial: head.head_serial,
        policy_epoch: 1,
        mode: MaintenanceMode::Explicit,
        action: MaintenanceAction::Capture {},
    };
    fault_each_io(
        objects.clone(),
        db.clone(),
        FaultCall::Accept(admission.clone()),
        "accept capture",
    );
    fault_each_io(
        objects.clone(),
        db.clone(),
        FaultCall::Pause {
            serial: head.head_serial,
            epoch: 1,
        },
        "pause",
    );
    fault_each_io(
        objects.clone(),
        db.clone(),
        FaultCall::Cancel(CancelMaintenance {
            expected_head_serial: head.head_serial,
            target: CancelTarget::Admission { input: admission },
            pause_after: true,
        }),
        "cancel admission",
    );
    let pending = accept(
        &db,
        MaintenanceAction::Capture {},
        MaintenanceMode::Explicit,
    );
    fault_each_io(
        objects.clone(),
        db.clone(),
        FaultCall::Advance {
            reference: reference(&pending),
            step: AdvanceStep::Capture {},
        },
        "capture",
    );
    fault_each_io(
        objects.clone(),
        db.clone(),
        FaultCall::Cancel(CancelMaintenance {
            expected_head_serial: pending.head_serial,
            target: CancelTarget::Accepted {
                intent: reference(&pending),
            },
            pause_after: true,
        }),
        "cancel accepted",
    );
    let captured = db
        .maintenance_capture(7, &reference(&pending), deadline())
        .unwrap();
    let pending = accept(
        &db,
        MaintenanceAction::Release {
            reference: captured.snapshots.as_ref().unwrap()[0].reference.clone(),
        },
        MaintenanceMode::Explicit,
    );
    fault_each_io(
        objects.clone(),
        db.clone(),
        FaultCall::Advance {
            reference: reference(&pending),
            step: AdvanceStep::Release {},
        },
        "release",
    );
    db.maintenance_release(7, &reference(&pending), deadline())
        .unwrap();
    for id in 1..=TEST_WINDOW as u64 {
        db.cancel(7, &identity(id), deadline()).unwrap();
    }
    let pending = accept(
        &db,
        MaintenanceAction::CloseFull {},
        MaintenanceMode::Explicit,
    );
    fault_each_io(
        objects.clone(),
        db.clone(),
        FaultCall::Advance {
            reference: reference(&pending),
            step: AdvanceStep::CloseFull {},
        },
        "close",
    );
    db.maintenance_close_full(7, &reference(&pending), deadline())
        .unwrap();
    let pending = accept(
        &db,
        MaintenanceAction::Compact {},
        MaintenanceMode::Explicit,
    );
    fault_each_io(
        objects.clone(),
        db.clone(),
        FaultCall::Advance {
            reference: reference(&pending),
            step: AdvanceStep::CompactCopy {},
        },
        "copy",
    );
    db.maintenance_compact_copy(7, &reference(&pending), deadline())
        .unwrap();
    fault_each_io(
        objects.clone(),
        db.clone(),
        FaultCall::Advance {
            reference: reference(&pending),
            step: AdvanceStep::CompactPromote {},
        },
        "promote",
    );
    db.maintenance_compact_promote(7, &reference(&pending), deadline())
        .unwrap();
    let pending = accept(
        &db,
        MaintenanceAction::OwnerActivate {},
        MaintenanceMode::Explicit,
    );
    fault_each_io(
        objects.clone(),
        db.clone(),
        FaultCall::Advance {
            reference: reference(&pending),
            step: AdvanceStep::OwnerPrepare {},
        },
        "owner prepare",
    );
    db.maintenance_owner_prepare(7, &reference(&pending), deadline())
        .unwrap();
    fault_each_io(
        objects.clone(),
        db.clone(),
        FaultCall::Advance {
            reference: reference(&pending),
            step: AdvanceStep::OwnerClaim {
                expected_worker_instance: 10,
            },
        },
        "owner claim",
    );
    let claimed = db
        .maintenance_owner_claim(7, &reference(&pending), 10, deadline())
        .unwrap();
    fault_each_io(
        objects.clone(),
        db.clone(),
        FaultCall::Advance {
            reference: reference(&pending),
            step: AdvanceStep::OwnerResume {
                expected_worker_instance: 10,
            },
        },
        "owner resume",
    );
    fault_each_io(
        objects.clone(),
        db.clone(),
        FaultCall::Cancel(CancelMaintenance {
            expected_head_serial: claimed.head_serial,
            target: CancelTarget::Accepted {
                intent: reference(&pending),
            },
            pause_after: true,
        }),
        "claimed owner cancel",
    );
    let directory = tempfile::tempdir().unwrap();
    let (_, session) = db
        .maintenance_owner_resume(
            7,
            &reference(&pending),
            10,
            &directory.path().join("image"),
            deadline(),
        )
        .unwrap();
    drop(session);
    let pending = accept(&db, MaintenanceAction::GcPage {}, MaintenanceMode::Explicit);
    fault_each_io(
        objects.clone(),
        db.clone(),
        FaultCall::Advance {
            reference: reference(&pending),
            step: AdvanceStep::GcDiscover {},
        },
        "gc discover",
    );
    let garbage = GarbageMemory::new(objects.clone());
    db.maintenance_gc_prepare(7, &reference(&pending), &garbage, &garbage, deadline())
        .unwrap();
    fault_each_io(
        objects.clone(),
        db.clone(),
        FaultCall::Advance {
            reference: reference(&pending),
            step: AdvanceStep::GcDispose {},
        },
        "gc dispose",
    );
    db.maintenance_gc_resume(7, &reference(&pending), &garbage, deadline())
        .unwrap();
    let head = db.maintenance_status(7, deadline()).unwrap();
    db.set_lifecycle(7, head.revision, 600, Lifecycle::Deleted, deadline())
        .unwrap();
    let pending = accept(
        &db,
        MaintenanceAction::RetireStorage {
            source: RetirementSource::Direct {},
        },
        MaintenanceMode::Explicit,
    );
    fault_each_io(
        objects,
        db,
        FaultCall::Advance {
            reference: reference(&pending),
            step: AdvanceStep::RetireStorage {},
        },
        "retire",
    );
}
