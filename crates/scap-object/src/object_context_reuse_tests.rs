use super::*;
use crate::tests::{deadline, fixture, scope, sql, test_options, Memory};
use crate::*;
use scap_object_store::Stored;
use scap_observe::{Cohort, Registry, Stage};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::time::Duration;

fn scoped(database: &Database) -> (ReuseScope, Snapshot, ObjectContext) {
    let reuse = ReuseScope::new(true);
    let until = deadline();
    let snapshot = database.read_head_for(until, Some(&reuse)).unwrap();
    let objects = ObjectContext::from_snapshot(database, &snapshot, until)
        .unwrap()
        .with_reuse(&reuse);
    (reuse, snapshot, objects)
}

fn manifest_raw(memory: &Memory, snapshot: &Snapshot) -> Vec<u8> {
    memory
        .entries()
        .into_iter()
        .find(|(key, _)| {
            key == &object_key(
                &snapshot.head.scope,
                snapshot.head.storage.active_generation,
                &snapshot.head.data_root,
            )
        })
        .unwrap()
        .1
        .bytes
}

#[test]
fn first_load_is_real_only_success_is_reused_and_scope_return_restores_real_reads() {
    let (memory, database) = fixture();
    let (reuse, snapshot, objects) = scoped(&database);
    let key = object_key(&scope(), 1, &snapshot.head.data_root);
    let before = memory.gets_for(&key);
    let original = objects.load(&snapshot.head.data_root, deadline()).unwrap();
    let second = objects.load(&snapshot.head.data_root, deadline()).unwrap();
    assert_eq!(second, original);
    assert_eq!(memory.gets_for(&key) - before, 1);
    let weak = objects.reuse.clone();
    drop(reuse);
    assert!(weak.upgrade().is_none());
    assert_eq!(
        objects.load(&snapshot.head.data_root, deadline()).unwrap(),
        original
    );
    assert_eq!(
        objects.load(&snapshot.head.data_root, deadline()).unwrap(),
        original
    );
    assert_eq!(memory.gets_for(&key) - before, 3);
    assert!(ObjectContext::bootstrap(&database)
        .unwrap()
        .reuse
        .upgrade()
        .is_none());
    assert!(
        ObjectContext::from_snapshot(&database, &snapshot, deadline())
            .unwrap()
            .reuse
            .upgrade()
            .is_none()
    );
}

#[test]
fn first_raw_get_must_pass_digest_frame_and_scope_before_any_reuse() {
    for corrupt in 0..3 {
        let (memory, database) = fixture();
        let (_reuse, snapshot, objects) = scoped(&database);
        let (root, bytes) = match corrupt {
            0 => (snapshot.head.data_root.clone(), vec![0]),
            1 => {
                let bytes = b"hash-valid but not an object frame".to_vec();
                (digest(&bytes), bytes)
            }
            _ => {
                let mut envelope_scope = scope();
                envelope_scope.tenant += 1;
                let bytes = encode_object(&Envelope {
                    format: 2,
                    scope: envelope_scope,
                    payload: Payload::Manifest(Manifest {
                        page_count: 0,
                        root: None,
                    }),
                })
                .unwrap();
                (digest(&bytes), bytes)
            }
        };
        let key = object_key(&scope(), 1, &root);
        memory.set(key.clone(), bytes);
        let before = memory.gets_for(&key);
        assert!(matches!(
            objects.load(&root, deadline()),
            Err(Error::Format(_))
        ));
        assert!(matches!(
            objects.load(&root, deadline()),
            Err(Error::Unknown)
        ));
        assert_eq!(memory.gets_for(&key), before + 1);
        assert!(!objects
            .reuse
            .upgrade()
            .unwrap()
            .eligible(database.knowledge.reuse_epoch(), true));
    }
}

#[test]
fn nested_backend_scope_and_physical_generation_cannot_bind_another_context() {
    let (memory, database) = fixture();
    let (reuse, snapshot, objects) = scoped(&database);
    objects.load(&snapshot.head.data_root, deadline()).unwrap();
    let bytes = manifest_raw(&memory, &snapshot);
    for variant in 0..3 {
        let other_store = Arc::new(Memory::default());
        let mut other = snapshot.clone();
        if variant == 1 {
            other.head.scope.tenant += 1;
        }
        if variant == 2 {
            other.head.storage.active_generation += 1;
            other.head.storage.allocated_through += 1;
        }
        let key = object_key(
            &other.head.scope,
            other.head.storage.active_generation,
            &other.head.data_root,
        );
        other_store.set(key.clone(), bytes.clone());
        let other_database =
            Database::new(other_store.clone(), other.head.scope.clone(), 10).unwrap();
        let inner = ObjectContext::from_snapshot(&other_database, &other, deadline())
            .unwrap()
            .with_reuse(&reuse);
        assert!(inner.reuse.upgrade().is_none());
        objects
            .with_raw(&snapshot.head.data_root, deadline(), |_, _| {
                let result = inner.load(&other.head.data_root, deadline());
                if variant == 1 {
                    assert!(matches!(result, Err(Error::Format(_))));
                } else {
                    assert_eq!(
                        result.unwrap(),
                        objects.load(&snapshot.head.data_root, deadline()).unwrap()
                    );
                    inner.load(&other.head.data_root, deadline()).unwrap();
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(other_store.gets_for(&key), if variant == 1 { 1 } else { 2 });
    }
}

#[test]
fn a_long_lived_session_context_keeps_no_arena_capability_after_err_or_unwind() {
    let (memory, database) = fixture();
    let directory = tempfile::tempdir().unwrap();
    let session = database
        .session(7, &directory.path().join("long-lived"), deadline())
        .unwrap();
    for panic in [false, true] {
        let mut weak = Weak::new();
        let result = catch_unwind(AssertUnwindSafe(|| -> Result<(), Error> {
            let reuse = ReuseScope::new(true);
            let statements = sql("SELECT 1");
            let identity = request(1, 1, 7, &statements).unwrap();
            let Admission::Fresh(context) = database
                .admit(7, &identity, &statements, deadline(), &reuse)
                .unwrap()
            else {
                panic!("fresh attempt");
            };
            context
                .objects
                .load(&context.base.head.data_root, deadline())
                .unwrap();
            weak = context.objects.reuse.clone();
            session.state.borrow_mut().context = Some(context);
            if panic {
                panic!("native caller unwinds before normal Session.state cleanup");
            }
            Err(Error::Limit)
        }));
        assert!(if panic {
            result.is_err()
        } else {
            matches!(result, Ok(Err(Error::Limit)))
        });
        assert!(weak.upgrade().is_none());
        let state = session.state.borrow();
        let context = state.context.as_ref().unwrap();
        let key = object_key(&scope(), 1, &context.base.head.data_root);
        let before = memory.gets_for(&key);
        context
            .objects
            .load(&context.base.head.data_root, deadline())
            .unwrap();
        context
            .objects
            .load(&context.base.head.data_root, deadline())
            .unwrap();
        assert_eq!(memory.gets_for(&key) - before, 2);
        drop(state);
        session.state.borrow_mut().context = None;
    }
}

#[test]
fn original_deadline_and_callback_failure_cannot_be_bypassed_by_a_cached_hit() {
    let (memory, database) = fixture();
    let (_reuse, snapshot, objects) = scoped(&database);
    let root = &snapshot.head.data_root;
    objects.load(root, deadline()).unwrap();
    let before = memory.get_count();
    let late = Instant::now() - Duration::from_secs(1);
    assert!(matches!(objects.load(root, late), Err(Error::Unknown)));
    assert!(!objects
        .reuse
        .upgrade()
        .unwrap()
        .eligible(database.knowledge.reuse_epoch(), true));
    // Closing for a shorter call cannot reopen the cache with a later deadline.
    objects.load(root, deadline()).unwrap();
    objects.load(root, deadline()).unwrap();
    assert_eq!(memory.get_count() - before, 2);

    let reuse = ReuseScope::new(true);
    let snapshot = database.read_head_for(deadline(), Some(&reuse)).unwrap();
    let expired = ObjectContext::from_snapshot(&database, &snapshot, late)
        .unwrap()
        .with_reuse(&reuse);
    assert!(matches!(
        expired.load(root, deadline()),
        Err(Error::Unknown)
    ));

    let (_reuse, snapshot, objects) = scoped(&database);
    let root = &snapshot.head.data_root;
    objects.load(root, deadline()).unwrap();
    let before = memory.get_count();
    assert!(matches!(
        objects.with_raw(root, deadline(), |_, _| Err::<(), _>(Error::Limit)),
        Err(Error::Limit)
    ));
    assert!(matches!(
        objects.load(root, deadline()),
        Err(Error::Unknown)
    ));
    assert_eq!(memory.get_count(), before);
    assert!(matches!(objects.healthy(), Err(Error::Unknown)));
}

#[test]
fn put_readback_is_always_exact_and_does_not_fill_the_reuse_arena() {
    let (memory, database) = fixture();
    let (_reuse, snapshot, objects) = scoped(&database);
    let root = &snapshot.head.data_root;
    let bytes = manifest_raw(&memory, &snapshot);
    let key = object_key(&scope(), 1, root);
    let before = (memory.gets_for(&key), memory.puts_for(&key));
    objects.save_raw(root, &bytes, deadline()).unwrap();
    objects.save_raw(root, &bytes, deadline()).unwrap();
    assert_eq!(memory.gets_for(&key) - before.0, 2);
    assert_eq!(memory.puts_for(&key) - before.1, 2);
    objects.load(root, deadline()).unwrap();
    objects.load(root, deadline()).unwrap();
    assert_eq!(memory.gets_for(&key) - before.0, 3);
    memory.fail(false, key.clone(), StoreError::Unknown);
    assert!(matches!(
        objects.save_raw(root, &bytes, deadline()),
        Err(Error::Store(StoreError::Unknown))
    ));
    assert_eq!(memory.gets_for(&key) - before.0, 4);
    assert_eq!(memory.puts_for(&key) - before.1, 3);
    assert!(matches!(
        objects.load(root, deadline()),
        Err(Error::Unknown)
    ));
}

#[test]
fn get_put_semantic_and_known_lineage_failures_close_every_future_hit() {
    for failure in 0..7 {
        let (memory, database) = fixture();
        let (_reuse, snapshot, objects) = scoped(&database);
        let root = &snapshot.head.data_root;
        objects.load(root, deadline()).unwrap();
        let key = object_key(&scope(), 1, root);
        match failure {
            0 => {
                let index = &snapshot.head.windows[0].root;
                memory.fail(false, object_key(&scope(), 1, index), StoreError::Unknown);
                assert!(matches!(
                    objects.load(index, deadline()),
                    Err(Error::Store(StoreError::Unknown))
                ));
            }
            1 => {
                memory.fail(true, key.clone(), StoreError::Unknown);
                assert!(matches!(
                    objects.save_raw(root, &manifest_raw(&memory, &snapshot), deadline()),
                    Err(Error::Store(StoreError::Unknown))
                ));
            }
            2 => {
                objects.observe(Error::Corrupt);
            }
            3 => database.quarantined.store(true, Ordering::Release),
            4 => database.knowledge.incident(1, false),
            5 => database.knowledge.incident(1, true),
            _ => {
                // A visitor which records a local failure but returns Ok still
                // cannot insert its just-read bytes into the now failed prefix.
                objects
                    .with_raw(&snapshot.head.windows[0].root, deadline(), |_, _| {
                        objects.failed.store(true, Ordering::Release);
                        Ok(())
                    })
                    .unwrap();
            }
        }
        let before = memory.gets_for(&key);
        let result = objects.load(root, deadline());
        if (3..=5).contains(&failure) {
            assert!(
                result.is_ok(),
                "the original real-read path remains independent of health checks"
            );
            assert_eq!(memory.gets_for(&key), before + 1);
            assert!(matches!(objects.healthy(), Err(Error::Corrupt)));
        } else {
            assert!(matches!(result, Err(Error::Unknown)));
            assert_eq!(memory.gets_for(&key), before);
        }
        assert!(!objects
            .reuse
            .upgrade()
            .unwrap()
            .eligible(database.knowledge.reuse_epoch(), true));
    }
}

#[test]
fn publication_keeps_the_final_manifest_get_and_disables_later_reads_permanently() {
    for fail in [false, true] {
        let (memory, database) = fixture();
        let (_reuse, snapshot, objects) = scoped(&database);
        let root = &snapshot.head.data_root;
        let key = object_key(&scope(), 1, root);
        objects.load(root, deadline()).unwrap();
        let before = (memory.gets_for(&key), memory.puts_for(&head_key(&scope())));
        if fail {
            memory.fail(false, key.clone(), StoreError::Unknown);
        }
        let candidate = Database::next(&snapshot.head, 9).unwrap();
        let result = database.publish_in(&objects, &snapshot, &candidate, deadline());
        assert_eq!(
            memory.gets_for(&key),
            before.0 + 1,
            "independent final Manifest GET even if cached"
        );
        if fail {
            assert!(matches!(result, Err(Error::Store(StoreError::Unknown))));
            assert_eq!(memory.puts_for(&head_key(&scope())), before.1);
        } else {
            result.unwrap();
            assert_eq!(memory.puts_for(&head_key(&scope())), before.1 + 1);
            objects.load(root, deadline()).unwrap();
            objects.load(root, deadline()).unwrap();
            assert_eq!(memory.gets_for(&key), before.0 + 3);
        }
    }
}

#[test]
fn every_local_head_attempt_publication_outcome_and_epoch_saturation_invalidates() {
    for mode in 0..6 {
        let (memory, database) = fixture();
        let (_reuse, snapshot, objects) = scoped(&database);
        let root = &snapshot.head.data_root;
        let key = object_key(&scope(), 1, root);
        objects.load(root, deadline()).unwrap();
        match mode {
            0 => {
                database.status(7, deadline()).unwrap();
            }
            1 => {
                memory.fail(false, head_key(&scope()), StoreError::Unknown);
                assert!(matches!(
                    database.status(7, deadline()),
                    Err(Error::Store(StoreError::Unknown))
                ));
            }
            2..=4 => {
                if mode > 2 {
                    memory.fail(
                        true,
                        head_key(&scope()),
                        if mode == 3 {
                            StoreError::Conflict
                        } else {
                            StoreError::Unknown
                        },
                    );
                }
                let candidate = Database::next(&snapshot.head, 9).unwrap();
                let result = PreparedHead::new(&database, &snapshot, &candidate, deadline())
                    .unwrap()
                    .publish();
                match mode {
                    2 => result.unwrap(),
                    3 => assert!(matches!(result, Err(Error::Conflict))),
                    _ => assert!(matches!(result, Err(Error::Store(StoreError::Unknown)))),
                }
            }
            _ => {
                database
                    .knowledge
                    .reuse_epoch
                    .store(u64::MAX - 1, Ordering::Release);
                assert_eq!(database.knowledge.invalidate_reuse(), u64::MAX);
                assert_eq!(database.knowledge.invalidate_reuse(), u64::MAX);
            }
        }
        let before = memory.gets_for(&key);
        objects.load(root, deadline()).unwrap();
        objects.load(root, deadline()).unwrap();
        assert_eq!(memory.gets_for(&key), before + 2);
    }
}

struct DuringHead {
    memory: Arc<Memory>,
    knowledge: Mutex<Option<Arc<Knowledge>>>,
    armed: AtomicBool,
}

impl Objects for DuringHead {
    fn get(&self, key: &str, maximum: usize, until: Instant) -> Result<Stored, StoreError> {
        let stored = self.memory.get(key, maximum, until)?;
        if key.ends_with("/head") && self.armed.swap(false, Ordering::AcqRel) {
            self.knowledge
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .invalidate_reuse();
        }
        Ok(stored)
    }
    fn put(
        &self,
        key: &str,
        bytes: &[u8],
        condition: Condition<'_>,
        until: Instant,
    ) -> Result<String, StoreError> {
        self.memory.put(key, bytes, condition, until)
    }
}

#[test]
fn a_head_change_between_original_get_and_binding_cannot_be_stamped_over() {
    let (memory, _) = fixture();
    let backend = Arc::new(DuringHead {
        memory: memory.clone(),
        knowledge: Mutex::new(None),
        armed: AtomicBool::new(true),
    });
    let database = Database::with_options(backend.clone(), scope(), 10, test_options()).unwrap();
    *backend.knowledge.lock().unwrap() = Some(database.knowledge.clone());
    let (_reuse, snapshot, objects) = scoped(&database);
    let root = &snapshot.head.data_root;
    let key = object_key(&scope(), 1, root);
    let before = memory.gets_for(&key);
    objects.load(root, deadline()).unwrap();
    objects.load(root, deadline()).unwrap();
    assert_eq!(memory.gets_for(&key), before + 2);
}

#[derive(Debug, PartialEq)]
struct Outcome {
    receipts: Vec<Receipt>,
    bytes: Vec<Vec<u8>>,
    head: Head,
    puts: usize,
    readbacks: u64,
    head_cas: u64,
}

fn measured(enabled: bool, mode: u8) -> (Outcome, usize, usize) {
    let (memory, mut database) = fixture();
    database.options.invocation_object_read_reuse = enabled;
    let directory = tempfile::tempdir().unwrap();
    let before_session = memory.get_count();
    let mut session = database
        .session(7, &directory.path().join("warm"), deadline())
        .unwrap();
    let session_reads = memory.get_count() - before_session;
    let statements = [sql("SELECT 11"), sql("SELECT 12"), sql("SELECT 13")];
    let identities: Vec<_> = statements
        .iter()
        .enumerate()
        .map(|(index, sql)| request(1, index as u64 + 1, 7, sql).unwrap())
        .collect();
    let registry = Arc::new(Registry::new());
    let cohort = if mode == 2 {
        Cohort::GroupAttempt
    } else {
        Cohort::SingleExecute
    };
    let invocation = registry.start(cohort);
    let before = (memory.operation_count(), memory.get_count());
    let (receipts, bytes) = if mode == 2 {
        let requests: Vec<_> = identities
            .iter()
            .zip(&statements)
            .map(|(identity, statements)| GroupRequest {
                identity,
                statements,
            })
            .collect();
        let GroupExecution::Completed(group) = session
            .execute_group(7, &requests, GroupLimits::default(), deadline())
            .unwrap()
        else {
            panic!("eligible native group");
        };
        let committed: Vec<_> = group.results.into_iter().map(Result::unwrap).collect();
        (
            committed.iter().map(|item| item.receipt.clone()).collect(),
            committed.into_iter().map(|item| item.bytes).collect(),
        )
    } else {
        let (receipt, result) = if mode == 0 {
            database
                .execute(
                    7,
                    &identities[0],
                    &statements[0],
                    &directory.path().join("direct"),
                    deadline(),
                )
                .unwrap()
        } else {
            session
                .execute(7, &identities[0], &statements[0], deadline())
                .unwrap()
        };
        (
            vec![receipt],
            vec![scap_sql::encode_result(&result, sql_limits()).unwrap()],
        )
    };
    invocation.returned();
    let gets = memory.get_count() - before.1;
    let puts = memory.operation_count() - before.0 - gets;
    let observed = registry.snapshot();
    assert!(observed.valid);
    let value = observed
        .cohorts
        .into_iter()
        .find(|value| value.cohort == cohort)
        .unwrap();
    assert_eq!(
        (
            value.started,
            value.returned,
            value.incomplete,
            value.active
        ),
        (1, 1, 0, 0)
    );
    assert_eq!(
        value
            .stages
            .iter()
            .map(|stage| stage.exclusive_ns)
            .sum::<u64>(),
        value.observed_ns
    );
    let calls = |stage| {
        value
            .stages
            .iter()
            .find(|item| item.stage == stage)
            .unwrap()
            .calls
    };
    assert_eq!(
        calls(Stage::ObjectRead) + calls(Stage::ImmutableReadback),
        gets as u64
    );
    assert_eq!(
        calls(Stage::ImmutablePut) + calls(Stage::HeadCas),
        puts as u64
    );
    assert_eq!(calls(Stage::ImmutableReadback), calls(Stage::ImmutablePut));
    assert_eq!(calls(Stage::HeadCas), 1);
    let head = database.read_head(deadline()).unwrap().head;
    for (receipt, original) in receipts.iter().zip(&bytes) {
        assert_eq!(
            database.lookup(7, &receipt.request, deadline()).unwrap(),
            Resolution::Committed {
                receipt: receipt.clone(),
                bytes: original.clone()
            }
        );
        let before = memory.get_count();
        database.lookup(7, &receipt.request, deadline()).unwrap();
        let first = memory.get_count() - before;
        let before = memory.get_count();
        database.lookup(7, &receipt.request, deadline()).unwrap();
        assert_eq!(
            memory.get_count() - before,
            first,
            "lookup never inherits Execute reuse"
        );
    }
    (
        Outcome {
            receipts,
            bytes,
            head,
            puts,
            readbacks: calls(Stage::ImmutableReadback),
            head_cas: calls(Stage::HeadCas),
        },
        gets,
        session_reads,
    )
}

#[test]
fn production_cold_single_warm_single_and_group_paths_reduce_gets_with_identical_commits() {
    for mode in 0..3 {
        let (original, original_gets, cold_original) = measured(false, mode);
        let (candidate, candidate_gets, cold_candidate) = measured(true, mode);
        eprintln!("unit Memory I/O mode={mode} off_GET={original_gets} on_GET={candidate_gets}; identical PUT={}, readback={}, HEAD_CAS={}", original.puts, original.readbacks, original.head_cas);
        assert_eq!(
            candidate, original,
            "receipt, result, HEAD and all writes/readbacks"
        );
        assert!(candidate_gets < original_gets, "mode {mode}: candidate {candidate_gets}, original {original_gets}; scope must have a useful lifetime");
        assert_eq!(
            cold_candidate, cold_original,
            "independent Session restore never receives the capability"
        );
    }
}

#[test]
fn declined_group_and_existing_identity_create_fresh_scopes_without_sql_replay() {
    let (memory, mut database) = fixture();
    database.options.invocation_object_read_reuse = true;
    let directory = tempfile::tempdir().unwrap();
    let mut session = database
        .session(7, &directory.path().join("warm"), deadline())
        .unwrap();
    let statements = sql("SELECT random()");
    let identity = request(1, 1, 7, &statements).unwrap();
    let original = session
        .execute(7, &identity, &statements, deadline())
        .unwrap();
    let other = request(1, 2, 7, &statements).unwrap();
    let registry = Arc::new(Registry::new());
    let group = registry.start(Cohort::GroupAttempt);
    assert!(matches!(
        session
            .execute_group(
                7,
                &[
                    GroupRequest {
                        identity: &identity,
                        statements: &statements
                    },
                    GroupRequest {
                        identity: &other,
                        statements: &statements
                    },
                ],
                GroupLimits::default(),
                deadline()
            )
            .unwrap(),
        GroupExecution::Fallback
    ));
    group.returned();
    let head_gets = memory.gets_for(&head_key(&scope()));
    let puts = memory.operation_count() - memory.get_count();
    let single = registry.start(Cohort::SingleExecute);
    assert_eq!(
        session
            .execute(7, &identity, &statements, deadline())
            .unwrap(),
        original
    );
    single.returned();
    assert_eq!(memory.gets_for(&head_key(&scope())), head_gets + 1);
    assert_eq!(memory.operation_count() - memory.get_count(), puts);
    for cohort in registry.snapshot().cohorts {
        assert_eq!(cohort.started, 1);
        assert_eq!(
            cohort
                .stages
                .iter()
                .find(|stage| stage.stage == Stage::NativeSql)
                .unwrap()
                .calls,
            0
        );
    }
}

#[test]
fn conflict_and_unknown_keep_original_outcomes_without_rebinding_or_sql_replay() {
    for unknown in [false, true] {
        let (memory, mut database) = fixture();
        database.options.invocation_object_read_reuse = true;
        let directory = tempfile::tempdir().unwrap();
        let mut session = database
            .session(7, &directory.path().join("warm"), deadline())
            .unwrap();
        let statements = sql("SELECT random()");
        let identity = request(1, 1, 7, &statements).unwrap();
        let before = database.read_head(deadline()).unwrap();
        let puts = memory.puts_for(&head_key(&scope()));
        if unknown {
            memory.lose_next_cas();
        } else {
            memory.fail(true, head_key(&scope()), StoreError::Conflict);
        }
        let result = session.execute(7, &identity, &statements, deadline());
        if unknown {
            assert!(matches!(result, Err(Error::Store(StoreError::Unknown))));
        } else {
            assert!(matches!(result, Err(Error::Conflict)));
        }
        assert_eq!(memory.puts_for(&head_key(&scope())), puts + 1);
        assert!(session.state.borrow().context.is_none());
        let resolution = database.lookup(7, &identity, deadline()).unwrap();
        let head = database.read_head(deadline()).unwrap();
        if unknown {
            let Resolution::Committed { receipt, bytes } = resolution else {
                panic!("applied unknown must preserve its receipt");
            };
            assert_eq!(head.head.sequence, before.head.sequence + 1);
            let replay = session
                .execute(7, &identity, &statements, deadline())
                .unwrap();
            assert_eq!(replay.0, receipt);
            assert_eq!(
                scap_sql::encode_result(&replay.1, sql_limits()).unwrap(),
                bytes
            );
        } else {
            assert_eq!(resolution, Resolution::Unknown);
            assert_eq!(head.head, before.head);
            assert_eq!(head.etag, before.etag);
            assert!(matches!(
                session.execute(7, &identity, &statements, deadline()),
                Err(Error::StaleSnapshot)
            ));
        }
        assert_eq!(memory.puts_for(&head_key(&scope())), puts + 1);
    }
}
