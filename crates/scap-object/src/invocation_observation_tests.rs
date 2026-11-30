use super::*;
use crate::tests::{deadline, fixture, scope, sql, test_options, Memory};
use scap_object_store::Stored;
use scap_observe::{Cohort, CohortSnapshot, Registry, Stage, StageSnapshot};
use std::sync::Mutex;

fn closed(registry: &Registry, cohort: Cohort) -> CohortSnapshot {
    let snapshot = registry.snapshot();
    assert!(snapshot.valid, "{snapshot:?}");
    let snapshot = snapshot
        .cohorts
        .into_iter()
        .find(|snapshot| snapshot.cohort == cohort)
        .unwrap();
    assert_eq!(
        (
            snapshot.started,
            snapshot.returned,
            snapshot.incomplete,
            snapshot.active
        ),
        (1, 1, 0, 0)
    );
    assert_eq!(snapshot.buckets.iter().sum::<u64>(), 1);
    assert_eq!(snapshot.observed_ns, snapshot.returned_ns);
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

fn assert_io_calls(snapshot: &CohortSnapshot, objects: &Memory, before: (usize, usize)) {
    let gets = objects.get_count() - before.1;
    let puts = objects.operation_count() - before.0 - gets;
    assert_eq!(
        phase(snapshot, Stage::ObjectRead).calls + phase(snapshot, Stage::ImmutableReadback).calls,
        gets as u64
    );
    assert_eq!(
        phase(snapshot, Stage::ImmutablePut).calls + phase(snapshot, Stage::HeadCas).calls,
        puts as u64
    );
}

#[test]
fn cold_write_observes_every_boundary_and_original_identity_replay_does_not_run_sql() {
    let (objects, database) = fixture();
    let directory = tempfile::tempdir().unwrap();
    let statements = vec![
        sql("CREATE TABLE observed(value BLOB)").remove(0),
        sql("INSERT INTO observed VALUES(randomblob(32)) RETURNING value").remove(0),
    ];
    let identity = request(1, 1, 7, &statements).unwrap();
    let before = (objects.operation_count(), objects.get_count());
    let registry = Arc::new(Registry::new());
    let invocation = registry.start(Cohort::SingleExecute);
    let original = database
        .execute(
            7,
            &identity,
            &statements,
            &directory.path().join("cold"),
            deadline(),
        )
        .unwrap();
    invocation.returned();
    let snapshot = closed(&registry, Cohort::SingleExecute);
    assert_io_calls(&snapshot, &objects, before);
    for stage in Stage::ALL {
        assert_eq!(phase(&snapshot, stage).reached_invocations, 1, "{stage:?}");
    }
    assert_eq!(phase(&snapshot, Stage::NativeSql).calls, 1);
    assert_eq!(phase(&snapshot, Stage::HeadCas).calls, 1);
    assert_eq!(
        phase(&snapshot, Stage::ImmutablePut).calls,
        phase(&snapshot, Stage::ImmutableReadback).calls
    );
    // Ordinary COMMIT includes the authority callback and its remote waits.
    assert!(
        phase(&snapshot, Stage::NativeFrames).inclusive_ns
            >= phase(&snapshot, Stage::HeadCas).inclusive_ns
    );
    assert!(
        phase(&snapshot, Stage::NativeCommit).inclusive_ns
            >= phase(&snapshot, Stage::NativeFrames).inclusive_ns
    );
    assert!(snapshot.stages.iter().all(|stage| stage.censored == 0));

    let repeated = Arc::new(Registry::new());
    let before = (objects.operation_count(), objects.get_count());
    let invocation = repeated.start(Cohort::SingleExecute);
    let replay = database
        .execute(
            7,
            &identity,
            &statements,
            &directory.path().join("unused"),
            deadline(),
        )
        .unwrap();
    invocation.returned();
    assert_eq!(replay, original);
    assert!(!directory.path().join("unused").exists());
    let snapshot = closed(&repeated, Cohort::SingleExecute);
    assert_io_calls(&snapshot, &objects, before);
    assert_eq!(phase(&snapshot, Stage::Admission).calls, 1);
    assert_eq!(phase(&snapshot, Stage::ResultDecode).calls, 1);
    assert_eq!(phase(&snapshot, Stage::NativeSql).calls, 0);
    assert_eq!(phase(&snapshot, Stage::Recovery).calls, 0);
    assert_eq!(phase(&snapshot, Stage::ImmutablePut).calls, 0);
    assert_eq!(phase(&snapshot, Stage::HeadCas).calls, 0);
    assert!(objects.gets_for(&head_key(&scope())) >= 2);
}

#[test]
fn group_observation_has_one_publication_and_one_root_for_original_member_results() {
    let (objects, database) = fixture();
    let directory = tempfile::tempdir().unwrap();
    let mut session = database
        .session(7, &directory.path().join("warm"), deadline())
        .unwrap();
    let statements = [
        sql("CREATE TABLE grouped(value BLOB)"),
        sql("INSERT INTO grouped VALUES(randomblob(32)) RETURNING value"),
        sql("SELECT value FROM grouped"),
    ];
    let identities: Vec<_> = statements
        .iter()
        .enumerate()
        .map(|(index, sql)| request(1, index as u64 + 1, 7, sql).unwrap())
        .collect();
    let requests: Vec<_> = identities
        .iter()
        .zip(&statements)
        .map(|(identity, statements)| GroupRequest {
            identity,
            statements,
        })
        .collect();
    let before_head = database.read_head(deadline()).unwrap().head;
    let before = (objects.operation_count(), objects.get_count());
    let registry = Arc::new(Registry::new());
    let invocation = registry.start(Cohort::GroupAttempt);
    let done = match session
        .execute_group(7, &requests, GroupLimits::default(), deadline())
        .unwrap()
    {
        GroupExecution::Completed(done) => done,
        GroupExecution::Fallback => panic!("fresh group unexpectedly declined"),
    };
    invocation.returned();
    let snapshot = closed(&registry, Cohort::GroupAttempt);
    assert_io_calls(&snapshot, &objects, before);
    assert_eq!(registry.snapshot().cohorts[0].started, 0);
    for stage in [
        Stage::NativeSql,
        Stage::ResultEncode,
        Stage::NativeCommit,
        Stage::DataTree,
        Stage::ResultStore,
        Stage::RequestIndex,
    ] {
        assert_eq!(phase(&snapshot, stage).calls, 3, "{stage:?}");
        assert_eq!(phase(&snapshot, stage).reached_invocations, 1);
    }
    assert_eq!(phase(&snapshot, Stage::NativeFrames).calls, 2);
    assert_eq!(phase(&snapshot, Stage::NativeCheckpoint).calls, 1);
    assert_eq!(phase(&snapshot, Stage::HeadCas).calls, 1);
    assert_eq!(phase(&snapshot, Stage::ResultDecode).calls, 0);
    assert_eq!(
        phase(&snapshot, Stage::ImmutablePut).calls,
        phase(&snapshot, Stage::ImmutableReadback).calls
    );
    let results: Vec<_> = done.results.into_iter().map(Result::unwrap).collect();
    assert_eq!(results.len(), 3);
    let inserted = scap_sql::decode_result(&results[1].bytes, sql_limits()).unwrap();
    let queried = scap_sql::decode_result(&results[2].bytes, sql_limits()).unwrap();
    assert_eq!(inserted.statements[0].rows, queried.statements[0].rows);
    let after_head = database.read_head(deadline()).unwrap().head;
    assert_eq!(after_head.sequence, before_head.sequence + 3);
    assert_eq!(after_head.head_serial, before_head.head_serial + 3);
    for (identity, result) in identities.iter().zip(results) {
        assert_eq!(
            database.lookup(7, identity, deadline()).unwrap(),
            Resolution::Committed {
                receipt: result.receipt,
                bytes: result.bytes
            }
        );
    }
}

#[test]
fn conflict_and_lost_cas_reply_remain_distinct_business_outcomes_with_returned_timings() {
    for lost_reply in [false, true] {
        let (objects, database) = fixture();
        let directory = tempfile::tempdir().unwrap();
        let mut session = database
            .session(7, &directory.path().join("warm"), deadline())
            .unwrap();
        let statements = sql("CREATE TABLE cas_boundary(value INTEGER)");
        let identity = request(1, 1, 7, &statements).unwrap();
        let before = database.read_head(deadline()).unwrap();
        if lost_reply {
            objects.lose_next_cas();
        } else {
            objects.fail(true, head_key(&scope()), StoreError::Conflict);
        }
        let registry = Arc::new(Registry::new());
        let invocation = registry.start(Cohort::SingleExecute);
        let outcome = session.execute(7, &identity, &statements, deadline());
        invocation.returned();
        let snapshot = closed(&registry, Cohort::SingleExecute);
        assert_eq!(phase(&snapshot, Stage::HeadCas).returned, 1);
        assert_eq!(phase(&snapshot, Stage::NativeCheckpoint).calls, 0);
        assert!(snapshot.stages.iter().all(|stage| stage.censored == 0));
        assert!(session.writer.is_stopped());
        let current = database.read_head(deadline()).unwrap();
        if lost_reply {
            assert!(matches!(outcome, Err(Error::Store(StoreError::Unknown))));
            assert_ne!(current.etag, before.etag);
            assert!(matches!(
                database.lookup(7, &identity, deadline()).unwrap(),
                Resolution::Committed { .. }
            ));
        } else {
            assert!(matches!(outcome, Err(Error::Conflict)));
            assert_eq!(current.etag, before.etag);
            assert_eq!(current.head, before.head);
            assert_eq!(
                database.lookup(7, &identity, deadline()).unwrap(),
                Resolution::Unknown
            );
        }
        // Diagnostics never issue a second publication to resolve ambiguity.
        assert_eq!(
            phase(&closed(&registry, Cohort::SingleExecute), Stage::HeadCas).calls,
            1
        );
    }
}

#[derive(Clone, Copy)]
enum Fault {
    CorruptReadback,
    PanicPut,
}

struct FaultObjects {
    inner: Arc<Memory>,
    fault: Mutex<Option<Fault>>,
    readback: Mutex<Option<String>>,
}

impl Objects for FaultObjects {
    fn get(&self, key: &str, limit: usize, deadline: Instant) -> Result<Stored, StoreError> {
        let mut stored = self.inner.get(key, limit, deadline)?;
        let mut readback = self.readback.lock().unwrap();
        if readback.as_deref() == Some(key) {
            *readback = None;
            stored.bytes[0] ^= 1;
        }
        Ok(stored)
    }

    fn put(
        &self,
        key: &str,
        bytes: &[u8],
        condition: Condition<'_>,
        deadline: Instant,
    ) -> Result<String, StoreError> {
        let fault = if matches!(condition, Condition::Absent) {
            self.fault.lock().unwrap().take()
        } else {
            None
        };
        if matches!(fault, Some(Fault::PanicPut)) {
            panic!("original object PUT panic");
        }
        let result = self.inner.put(key, bytes, condition, deadline);
        if matches!(fault, Some(Fault::CorruptReadback)) {
            *self.readback.lock().unwrap() = Some(key.to_owned());
        }
        result
    }
}

#[test]
fn exact_readback_and_caught_store_panics_never_publish_or_contaminate_the_next_invocation() {
    for fault in [Fault::CorruptReadback, Fault::PanicPut] {
        let (memory, authority) = fixture();
        let objects = Arc::new(FaultObjects {
            inner: memory,
            fault: Mutex::new(None),
            readback: Mutex::new(None),
        });
        let database =
            Database::with_options(objects.clone(), scope(), 10, test_options()).unwrap();
        let directory = tempfile::tempdir().unwrap();
        let mut session = database
            .session(7, &directory.path().join("warm"), deadline())
            .unwrap();
        let before = authority.read_head(deadline()).unwrap();
        let statements = sql("CREATE TABLE never_published(value INTEGER)");
        let identity = request(1, 1, 7, &statements).unwrap();
        *objects.fault.lock().unwrap() = Some(fault);
        let registry = Arc::new(Registry::new());
        let invocation = registry.start(Cohort::SingleExecute);
        let outcome = session.execute(7, &identity, &statements, deadline());
        invocation.returned();
        let snapshot = closed(&registry, Cohort::SingleExecute);
        assert_eq!(phase(&snapshot, Stage::ImmutablePut).calls, 1);
        assert_eq!(phase(&snapshot, Stage::HeadCas).calls, 0);
        assert_eq!(phase(&snapshot, Stage::NativeCheckpoint).calls, 0);
        assert_eq!(phase(&snapshot, Stage::NativeCommit).returned, 1);
        match fault {
            Fault::CorruptReadback => {
                assert!(matches!(outcome, Err(Error::Corrupt)));
                assert_eq!(phase(&snapshot, Stage::ImmutableReadback).returned, 1);
                assert_eq!(phase(&snapshot, Stage::ImmutablePut).returned, 1);
                assert!(snapshot.stages.iter().all(|stage| stage.censored == 0));
            }
            Fault::PanicPut => {
                assert!(matches!(
                    outcome,
                    Err(Error::Engine(scap_object_sqlite::Error::OutcomeUnknown))
                ));
                assert_eq!(phase(&snapshot, Stage::ImmutablePut).censored, 1);
                assert_eq!(
                    phase(&snapshot, Stage::ImmutablePut).returned_inclusive_ns,
                    0
                );
                assert_eq!(phase(&snapshot, Stage::DataTree).censored, 1);
                assert_eq!(phase(&snapshot, Stage::ImmutableReadback).calls, 0);
                // The original inner gate catches this panic; xFrames itself returns an error.
                assert_eq!(phase(&snapshot, Stage::NativeFrames).returned, 1);
            }
        }
        assert!(session.writer.is_stopped());
        let current = authority.read_head(deadline()).unwrap();
        assert_eq!(current.head, before.head);
        assert_eq!(current.etag, before.etag);
        assert_eq!(
            authority.lookup(7, &identity, deadline()).unwrap(),
            Resolution::Unknown
        );

        let recovered = Database::with_options(objects, scope(), 10, test_options()).unwrap();
        let statements = sql("SELECT 41");
        let identity = request(1, 2, 7, &statements).unwrap();
        let next = Arc::new(Registry::new());
        let invocation = next.start(Cohort::SingleExecute);
        recovered
            .execute(
                7,
                &identity,
                &statements,
                &directory.path().join("recovered"),
                deadline(),
            )
            .unwrap();
        invocation.returned();
        assert_eq!(registry.snapshot().cohorts[0], snapshot);
        let snapshot = closed(&next, Cohort::SingleExecute);
        assert_eq!(phase(&snapshot, Stage::HeadCas).returned, 1);
        assert!(snapshot.stages.iter().all(|stage| stage.censored == 0));
    }
}
