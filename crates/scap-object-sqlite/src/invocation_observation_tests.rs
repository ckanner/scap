use super::*;
use crate::group::GroupEffects;
use scap_observe::{Cohort, CohortSnapshot, Registry, Stage, StageSnapshot};
use std::panic::{catch_unwind, AssertUnwindSafe};

fn captured(registry: &Registry, cohort: Cohort) -> CohortSnapshot {
    let snapshot = registry.snapshot();
    assert!(snapshot.valid, "{snapshot:?}");
    let snapshot = snapshot
        .cohorts
        .into_iter()
        .find(|snapshot| snapshot.cohort == cohort)
        .unwrap();
    assert_eq!(snapshot.active, 0);
    assert_eq!(snapshot.started, snapshot.returned + snapshot.incomplete);
    assert_eq!(snapshot.buckets.iter().sum::<u64>(), snapshot.returned);
    assert_eq!(
        snapshot
            .stages
            .iter()
            .map(|stage| stage.exclusive_ns)
            .sum::<u64>(),
        snapshot.observed_ns
    );
    for stage in snapshot.stages {
        assert_eq!(stage.calls, stage.returned + stage.censored);
        assert_eq!(stage.buckets.iter().sum::<u64>(), stage.returned);
        assert!(stage.returned_inclusive_ns <= stage.inclusive_ns);
    }
    snapshot
}

fn phase(snapshot: &CohortSnapshot, stage: Stage) -> StageSnapshot {
    *snapshot
        .stages
        .iter()
        .find(|item| item.stage == stage)
        .unwrap()
}

fn group_limits() -> GroupLimits {
    GroupLimits {
        max_members: 8,
        max_changed_pages: 64,
        max_result_bytes: 1024 * 1024,
    }
}

fn members(input: &[Vec<Statement>]) -> Vec<GroupMember<'_>> {
    input
        .iter()
        .map(|statements| GroupMember {
            statements,
            interrupt: uninterrupted(),
        })
        .collect()
}

#[test]
fn ordinary_native_phases_cover_one_transaction_and_preserve_its_result() {
    let (_root, mut writer, plan) = setup();
    let registry = Arc::new(Registry::new());
    let invocation = registry.start(Cohort::SingleExecute);
    let result = writer
        .execute(
            &[
                statement("CREATE TABLE observed(value BLOB)"),
                statement("INSERT INTO observed VALUES(randomblob(32)) RETURNING value"),
            ],
            uninterrupted(),
        )
        .unwrap();
    invocation.returned();
    let snapshot = captured(&registry, Cohort::SingleExecute);
    assert_eq!((snapshot.started, snapshot.returned), (1, 1));
    for stage in [
        Stage::NativeSql,
        Stage::ResultEncode,
        Stage::NativeCommit,
        Stage::NativeFrames,
        Stage::NativeCheckpoint,
        Stage::ResultDecode,
    ] {
        let phase = phase(&snapshot, stage);
        assert_eq!(
            (phase.calls, phase.returned, phase.reached_invocations),
            (1, 1, 1)
        );
    }
    assert!(
        phase(&snapshot, Stage::NativeCommit).inclusive_ns
            >= phase(&snapshot, Stage::NativeFrames).inclusive_ns
    );
    assert_eq!(plan.borrow().writes.len(), 1);
    assert_eq!(
        result.statements[1].rows,
        writer
            .query(&[statement("SELECT value FROM observed")], uninterrupted())
            .unwrap()
            .statements[0]
            .rows
    );
    // A later unobserved query cannot contribute to the closed write sample.
    assert_eq!(registry.snapshot().cohorts[0], snapshot);
}

#[test]
fn group_phases_count_attempted_members_and_do_not_count_the_unstarted_suffix() {
    let (_root, mut writer, ordinary) = setup();
    let input = [
        vec![statement("CREATE TABLE prefix(value INTEGER)")],
        vec![statement("INSERT INTO absent VALUES(1)")],
        vec![statement("INSERT INTO prefix VALUES(99)")],
    ];
    let registry = Arc::new(Registry::new());
    let invocation = registry.start(Cohort::GroupAttempt);
    let mut published = 0;
    let run = writer.execute_group(
        &members(&input),
        group_limits(),
        &mut |prefix: &[StagedTransaction]| {
            assert_eq!(prefix.len(), 1);
            published += 1;
            GateDecision::Accepted
        },
        uninterrupted(),
    );
    invocation.returned();
    assert_eq!((run.attempted, run.staged, published), (2, 1, 1));
    assert!(run.member_error.is_some());
    assert_eq!(run.outcome.unwrap().len(), 1);
    assert!(ordinary.borrow().writes.is_empty());
    let snapshot = captured(&registry, Cohort::GroupAttempt);
    assert_eq!(phase(&snapshot, Stage::NativeSql).returned, 2);
    assert_eq!(phase(&snapshot, Stage::ResultEncode).returned, 1);
    assert_eq!(phase(&snapshot, Stage::NativeCommit).returned, 1);
    assert_eq!(phase(&snapshot, Stage::NativeFrames).returned, 1);
    assert_eq!(phase(&snapshot, Stage::NativeCheckpoint).returned, 1);
    assert_eq!(phase(&snapshot, Stage::ResultDecode).calls, 0);
    assert!(snapshot.stages.iter().all(|stage| stage.censored == 0));
    assert_eq!(registry.snapshot().cohorts[0].started, 0);
}

struct FailCheckpoint;

impl GroupEffects for FailCheckpoint {
    fn commit(
        &mut self,
        connection: &libsql_sys::rusqlite::Connection,
        interrupt: &ReadInterrupt,
    ) -> Result<(), Error> {
        sql::commit_native(connection, interrupt)
    }

    fn rollback(&mut self, connection: &libsql_sys::rusqlite::Connection) -> Result<(), Error> {
        sql::rollback_checked(connection)
    }

    fn checkpoint(&mut self, _: &libsql_sys::rusqlite::Connection) -> Result<(), Error> {
        Err(Error::Sqlite(libsql_sys::rusqlite::Error::SqliteFailure(
            ffi::Error::new(ffi::SQLITE_IOERR),
            None,
        )))
    }
}

#[test]
fn accepted_publication_then_checkpoint_error_is_a_returned_committed_observation() {
    let (_root, mut writer, _) = setup();
    let input = [vec![statement("CREATE TABLE durable(value INTEGER)")]];
    let registry = Arc::new(Registry::new());
    let invocation = registry.start(Cohort::GroupAttempt);
    let mut publications = 0;
    let run = writer.execute_group_with(
        &members(&input),
        group_limits(),
        &mut |_: &[StagedTransaction]| {
            publications += 1;
            GateDecision::Accepted
        },
        uninterrupted(),
        &mut FailCheckpoint,
        &mut scap_sql::encode_result,
    );
    invocation.returned();
    assert_eq!((run.attempted, run.staged, publications), (1, 1, 1));
    assert!(matches!(run.outcome, Err(Error::CommittedButUnavailable)));
    assert!(writer.is_stopped());
    let snapshot = captured(&registry, Cohort::GroupAttempt);
    assert_eq!((snapshot.returned, snapshot.incomplete), (1, 0));
    let checkpoint = phase(&snapshot, Stage::NativeCheckpoint);
    assert_eq!(
        (checkpoint.calls, checkpoint.returned, checkpoint.censored),
        (1, 1, 0)
    );
    assert_eq!(phase(&snapshot, Stage::NativeCommit).returned, 1);
}

#[test]
fn actual_encoder_unwind_censors_the_phase_and_root_without_leaking_to_the_next_call() {
    let (_root, mut writer, plan) = setup();
    let registry = Arc::new(Registry::new());
    let panic = catch_unwind(AssertUnwindSafe(|| {
        let _invocation = registry.start(Cohort::SingleExecute);
        let _ = writer.execute_with_encoder(
            &[statement("CREATE TABLE never_published(value INTEGER)")],
            uninterrupted(),
            &mut |_, _| panic!("original encoder panic"),
        );
    }))
    .unwrap_err();
    assert_eq!(
        panic.downcast_ref::<&str>(),
        Some(&"original encoder panic")
    );
    assert!(writer.is_stopped());
    assert!(plan.borrow().writes.is_empty());
    let snapshot = captured(&registry, Cohort::SingleExecute);
    assert_eq!((snapshot.returned, snapshot.incomplete), (0, 1));
    assert_eq!(phase(&snapshot, Stage::NativeSql).returned, 1);
    let encoded = phase(&snapshot, Stage::ResultEncode);
    assert_eq!(
        (encoded.calls, encoded.returned, encoded.censored),
        (1, 0, 1)
    );
    assert_eq!(encoded.returned_inclusive_ns, 0);
    assert_eq!(phase(&snapshot, Stage::NativeCommit).calls, 0);

    let (_next_root, mut next, _) = setup();
    let next_registry = Arc::new(Registry::new());
    let invocation = next_registry.start(Cohort::SingleExecute);
    next.execute(&[statement("SELECT 41")], uninterrupted())
        .unwrap();
    invocation.returned();
    assert_eq!(registry.snapshot().cohorts[0], snapshot);
    let next_snapshot = captured(&next_registry, Cohort::SingleExecute);
    assert_eq!((next_snapshot.returned, next_snapshot.incomplete), (1, 0));
    assert_eq!(phase(&next_snapshot, Stage::ResultEncode).returned, 1);
}
