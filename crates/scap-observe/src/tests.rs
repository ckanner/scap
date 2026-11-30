use super::*;
use std::panic::{catch_unwind, AssertUnwindSafe};

fn time(base: Instant, nanos: u64) -> Instant {
    base + Duration::from_nanos(nanos)
}

fn root(registry: &Arc<Registry>, cohort: Cohort, at: Instant) -> Invocation {
    registry.start_with(cohort, &|| at)
}

fn span(stage: Stage, at: Instant) -> Span {
    Span::start_with(stage, &|| at)
}

fn finish_root(mut invocation: Invocation, at: Instant, returned: bool) {
    invocation.finish_with(returned, &|| at);
}

fn finish_span(mut span: Span, at: Instant, returned: bool) {
    span.finish_with(returned, &|| at);
}

fn conserved(snapshot: Snapshot) {
    assert!(snapshot.valid, "{snapshot:?}");
    for cohort in snapshot.cohorts {
        assert_eq!(
            cohort.started,
            cohort.returned + cohort.incomplete + cohort.active
        );
        assert_eq!(cohort.buckets.iter().sum::<u64>(), cohort.returned);
        assert_eq!(
            cohort.observed_ns,
            cohort
                .stages
                .iter()
                .map(|stage| stage.exclusive_ns)
                .sum::<u64>()
        );
        assert_eq!(
            cohort.stages[Stage::Other as usize].inclusive_ns,
            cohort.observed_ns
        );
        for stage in cohort.stages {
            assert_eq!(stage.calls, stage.returned + stage.censored);
            assert_eq!(stage.buckets.iter().sum::<u64>(), stage.returned);
            assert!(stage.inclusive_ns >= stage.exclusive_ns);
            assert!(stage.inclusive_ns >= stage.returned_inclusive_ns);
            assert!(stage.reached_invocations <= cohort.returned + cohort.incomplete);
        }
    }
}

#[test]
fn fixed_storage_and_names_cover_only_the_two_declared_cohorts() {
    assert!(std::mem::size_of::<Capture>() <= 8192);
    assert!(std::mem::size_of::<Registry>() <= 16384);
    assert!(std::mem::size_of::<Snapshot>() <= 16384);
    assert_eq!(
        Cohort::ALL.map(Cohort::name),
        ["single_execute", "group_attempt"]
    );
    assert_eq!(
        Stage::ALL.map(Stage::name),
        [
            "other",
            "admission",
            "recovery",
            "history_verify",
            "native_sql",
            "result_encode",
            "native_commit",
            "native_frames",
            "native_checkpoint",
            "data_tree",
            "result_store",
            "request_index",
            "object_encode",
            "object_read",
            "immutable_put",
            "immutable_readback",
            "manifest_verify",
            "head_prepare",
            "head_cas",
            "result_decode",
        ]
    );
    conserved(Registry::default().snapshot());
    assert!(format!("{:?}", StageSnapshot::new(Stage::Other)).contains("Other"));
}

#[test]
fn disabled_spans_do_not_call_the_clock_or_change_the_callback() {
    let mut disabled = Span::start_with(Stage::NativeSql, &|| panic!("disabled clock"));
    disabled.finish_with(true, &|| panic!("disabled finish clock"));
    assert_eq!(
        measure(Stage::ObjectRead, || Err::<(), _>("original")),
        Err("original")
    );
    let panic =
        catch_unwind(|| measure(Stage::ObjectRead, || panic!("original panic"))).unwrap_err();
    assert_eq!(panic.downcast_ref::<&str>(), Some(&"original panic"));
}

#[test]
fn nested_spans_partition_wall_time_without_rounding_or_duplicating_children() {
    let registry = Arc::new(Registry::new());
    let base = Instant::now();
    let invocation = root(&registry, Cohort::SingleExecute, base);
    let admission = span(Stage::Admission, time(base, 10));
    let get = span(Stage::ObjectRead, time(base, 20));
    finish_span(get, time(base, 30), true);
    finish_span(admission, time(base, 40), true);
    let result = span(Stage::ResultEncode, time(base, 60));
    finish_span(result, time(base, 70), true);
    let active = registry.snapshot().cohorts[0];
    assert_eq!(
        (active.started, active.active, active.observed_ns),
        (1, 1, 0)
    );
    assert!(active.stages.iter().all(|stage| stage.calls == 0));
    finish_root(invocation, time(base, 100), true);
    let snapshot = registry.snapshot();
    conserved(snapshot);
    let cohort = snapshot.cohorts[0];
    assert_eq!((cohort.observed_ns, cohort.returned_ns), (100, 100));
    let admission = cohort.stages[Stage::Admission as usize];
    assert_eq!((admission.inclusive_ns, admission.exclusive_ns), (30, 20));
    assert_eq!(cohort.stages[Stage::Other as usize].exclusive_ns, 60);
    assert_eq!(cohort.stages[Stage::ObjectRead as usize].exclusive_ns, 10);
    assert_eq!(cohort.stages[Stage::ResultEncode as usize].exclusive_ns, 10);
    assert_eq!(admission.buckets[0], 1);
}

#[test]
fn repeated_and_recursive_stages_count_calls_but_only_one_reached_root() {
    let registry = Arc::new(Registry::new());
    let base = Instant::now();
    let invocation = root(&registry, Cohort::GroupAttempt, base);
    let outer = span(Stage::NativeCommit, time(base, 10));
    let inner = span(Stage::NativeCommit, time(base, 20));
    finish_span(inner, time(base, 40), true);
    finish_span(outer, time(base, 70), true);
    finish_root(invocation, time(base, 100), true);
    let snapshot = registry.snapshot();
    conserved(snapshot);
    let stage = snapshot.cohorts[1].stages[Stage::NativeCommit as usize];
    assert_eq!(
        (stage.calls, stage.returned, stage.reached_invocations),
        (2, 2, 1)
    );
    assert_eq!((stage.inclusive_ns, stage.exclusive_ns), (80, 60));
}

#[test]
fn ordinary_error_is_returned_and_caught_inner_panic_keeps_its_censored_prefix() {
    let registry = Arc::new(Registry::new());
    let invocation = registry.start(Cohort::SingleExecute);
    assert_eq!(
        measure(Stage::ImmutablePut, || Err::<(), _>("unchanged")),
        Err("unchanged")
    );
    let panic = catch_unwind(AssertUnwindSafe(|| {
        measure(Stage::NativeFrames, || panic!("native gate panic"))
    }))
    .unwrap_err();
    assert_eq!(panic.downcast_ref::<&str>(), Some(&"native gate panic"));
    invocation.returned();
    let snapshot = registry.snapshot();
    conserved(snapshot);
    let cohort = snapshot.cohorts[0];
    assert_eq!((cohort.returned, cohort.incomplete), (1, 0));
    assert_eq!(cohort.stages[Stage::ImmutablePut as usize].returned, 1);
    let censored = cohort.stages[Stage::NativeFrames as usize];
    assert_eq!(
        (
            censored.returned,
            censored.censored,
            censored.returned_inclusive_ns
        ),
        (0, 1, 0)
    );
    assert_eq!(censored.buckets.iter().sum::<u64>(), 0);
    // The next request on this same thread has its own fresh capture.
    let next = registry.start(Cohort::GroupAttempt);
    assert_eq!(measure(Stage::HeadCas, || 37), 37);
    next.returned();
    conserved(registry.snapshot());
    assert_eq!(
        registry.snapshot().cohorts[1].stages[Stage::NativeFrames as usize].calls,
        0
    );
}

#[test]
fn uncaught_panic_closes_one_incomplete_root_and_clears_thread_state() {
    let registry = Arc::new(Registry::new());
    let panic = catch_unwind(AssertUnwindSafe(|| {
        let _invocation = registry.start(Cohort::GroupAttempt);
        measure(Stage::DataTree, || panic!("work panic"));
    }))
    .unwrap_err();
    assert_eq!(panic.downcast_ref::<&str>(), Some(&"work panic"));
    let snapshot = registry.snapshot();
    conserved(snapshot);
    let cohort = snapshot.cohorts[1];
    assert_eq!(
        (
            cohort.started,
            cohort.incomplete,
            cohort.active,
            cohort.returned_ns
        ),
        (1, 1, 0, 0)
    );
    assert_eq!(cohort.stages[Stage::Other as usize].censored, 1);
    assert_eq!(cohort.stages[Stage::DataTree as usize].censored, 1);
    let disabled = Span::start_with(Stage::NativeSql, &|| panic!("old capture survived"));
    drop(disabled);
}

#[test]
fn censored_prefixes_are_excluded_from_returned_histogram_denominators() {
    let registry = Arc::new(Registry::new());
    let base = Instant::now();
    for (offset, returned) in [(0, true), (1_000, false)] {
        let invocation = root(&registry, Cohort::SingleExecute, time(base, offset));
        let child = span(Stage::ObjectEncode, time(base, offset + 20));
        finish_span(child, time(base, offset + 80), returned);
        finish_root(invocation, time(base, offset + 100), returned);
    }
    let snapshot = registry.snapshot();
    conserved(snapshot);
    let cohort = snapshot.cohorts[0];
    assert_eq!((cohort.observed_ns, cohort.returned_ns), (200, 100));
    let stage = cohort.stages[Stage::ObjectEncode as usize];
    assert_eq!(
        (
            stage.inclusive_ns,
            stage.returned_inclusive_ns,
            stage.exclusive_ns
        ),
        (120, 60, 120)
    );
    assert_eq!(
        (
            stage.reached_invocations,
            stage.calls,
            stage.returned,
            stage.censored
        ),
        (2, 2, 1, 1)
    );
}

#[test]
fn exact_depth_boundary_and_reserved_other_fail_only_the_diagnostic() {
    let registry = Arc::new(Registry::new());
    let base = Instant::now();
    let mut capture = Capture::new(registry.clone(), 1, base);
    let tokens: Vec<_> = (0..MAX_DEPTH)
        .map(|index| {
            capture
                .enter(Stage::NativeCommit, time(base, index as u64 + 1))
                .unwrap()
        })
        .collect();
    for (index, token) in tokens.into_iter().rev().enumerate() {
        capture.leave(token, time(base, MAX_DEPTH as u64 + index as u64 + 1), true);
    }
    assert!(capture.close(time(base, 100), true).valid);
    let invocation = registry.start(Cohort::SingleExecute);
    let mut held = Vec::new();
    for _ in 0..MAX_DEPTH {
        held.push(Span::start(Stage::NativeCommit));
    }
    assert_eq!(
        measure(Stage::ObjectRead, || "limit result"),
        "limit result"
    );
    while let Some(child) = held.pop() {
        child.returned();
    }
    invocation.returned();
    assert!(!registry.snapshot().valid);
    let other_registry = Arc::new(Registry::new());
    let invocation = other_registry.start(Cohort::GroupAttempt);
    assert_eq!(
        measure(Stage::Other, || "reserved result"),
        "reserved result"
    );
    invocation.returned();
    assert!(!other_registry.snapshot().valid);
    assert_eq!(other_registry.snapshot().cohorts[1].stages[0].calls, 1);
}

#[test]
fn a_nested_root_does_not_replace_the_original_capture() {
    let original = Arc::new(Registry::new());
    let unrelated = Arc::new(Registry::new());
    let invocation = original.start(Cohort::SingleExecute);
    unrelated
        .start_with(Cohort::GroupAttempt, &|| panic!("nested clock"))
        .returned();
    assert_eq!(measure(Stage::HeadCas, || 41), 41);
    invocation.returned();
    assert!(!original.snapshot().valid);
    assert!(!unrelated.snapshot().valid);
    assert_eq!(unrelated.snapshot().cohorts[1].started, 0);
    assert_eq!(
        original.snapshot().cohorts[0].stages[Stage::HeadCas as usize].returned,
        1
    );
}

#[test]
fn wrong_order_and_missing_child_guards_are_detected_without_panicking() {
    let registry = Arc::new(Registry::new());
    let base = Instant::now();
    let invocation = root(&registry, Cohort::SingleExecute, base);
    let outer = span(Stage::NativeCommit, time(base, 10));
    let inner = span(Stage::NativeFrames, time(base, 20));
    finish_span(outer, time(base, 30), true);
    finish_span(inner, time(base, 40), true);
    finish_root(invocation, time(base, 100), true);
    let snapshot = registry.snapshot();
    assert!(!snapshot.valid);
    assert_eq!(
        snapshot.cohorts[0].stages[Stage::NativeCommit as usize].censored,
        1
    );
    let next = Arc::new(Registry::new());
    let invocation = next.start(Cohort::GroupAttempt);
    let late = Span::start(Stage::ObjectRead);
    invocation.returned();
    assert!(!next.snapshot().valid);
    late.returned();
    assert_eq!(next.snapshot().cohorts[1].active, 0);
}

#[test]
fn a_stale_span_cannot_mutate_a_later_capture_even_with_a_different_registry() {
    let old = Arc::new(Registry::new());
    let invocation = old.start(Cohort::SingleExecute);
    let late = Span::start(Stage::ObjectRead);
    invocation.returned();
    let new = Arc::new(Registry::new());
    let current = new.start(Cohort::GroupAttempt);
    late.returned();
    current.returned();
    assert!(!old.snapshot().valid);
    conserved(new.snapshot());
    assert_eq!(
        new.snapshot().cohorts[1].stages[Stage::ObjectRead as usize].calls,
        0
    );
}

#[test]
fn root_and_span_borrow_conflicts_leave_invalid_without_new_clock_or_work_failures() {
    let registry = Arc::new(Registry::new());
    CURRENT.with(|local| {
        let _borrow = local.capture.borrow_mut();
        registry
            .start_with(Cohort::SingleExecute, &|| panic!("borrowed root clock"))
            .returned();
        Span::start_with(Stage::NativeSql, &|| panic!("borrowed span clock")).returned();
    });
    assert!(!registry.snapshot().valid);
    let active_registry = Arc::new(Registry::new());
    let invocation = active_registry.start(Cohort::SingleExecute);
    let mut child = Span::start(Stage::NativeSql);
    CURRENT.with(|local| {
        let _borrow = local.capture.borrow_mut();
        child.finish_with(true, &|| panic!("borrowed end clock"));
    });
    invocation.returned();
    assert!(!active_registry.snapshot().valid);
    assert_eq!(
        active_registry.snapshot().cohorts[0].stages[Stage::NativeSql as usize].censored,
        1
    );
}

#[test]
fn abandoned_root_is_cleared_before_any_later_hook_or_root_can_inherit_it() {
    let registry = Arc::new(Registry::new());
    let mut invocation = registry.start(Cohort::SingleExecute);
    CURRENT.with(|local| {
        let _borrow = local.capture.borrow_mut();
        invocation.finish_with(true, &|| panic!("abandoned end clock"));
    });
    assert!(!registry.snapshot().valid);
    assert_eq!(registry.snapshot().cohorts[0].active, 0);
    Span::start_with(Stage::ObjectRead, &|| panic!("abandoned capture survived")).returned();
    let next = Arc::new(Registry::new());
    next.start(Cohort::GroupAttempt).returned();
    conserved(next.snapshot());
    let local = Local::new();
    local.abandoned.set(Some(7));
    let mut other = Some(Capture::new(next, 8, Instant::now()));
    local.discard_abandoned(&mut other);
    assert_eq!(other.unwrap().generation, 8);
}

#[test]
fn counter_bucket_and_nanosecond_overflow_never_wrap_into_valid_measurements() {
    let mut count = u64::MAX;
    assert!(!add(&mut count, 1));
    assert_eq!(count, u64::MAX);
    assert!(release(&mut count));
    let mut zero = 0;
    assert!(!release(&mut zero));
    assert_eq!(nanos(Duration::from_nanos(u64::MAX)), Some(u64::MAX));
    assert_eq!(nanos(Duration::from_secs(u64::MAX)), None);
    let mut buckets = [0; 19];
    for (index, upper) in HISTOGRAM_UPPER_BOUNDS_NS.into_iter().enumerate() {
        assert!(bucket(&mut buckets, upper));
        assert_eq!(buckets[index], 1);
    }
    buckets[0] = u64::MAX;
    assert!(!bucket(&mut buckets, 0));
    let registry = Arc::new(Registry::new());
    registry.state.lock().unwrap().cohorts[0].started = u64::MAX;
    registry.start(Cohort::SingleExecute).returned();
    assert!(!registry.snapshot().valid);
    let registry = Arc::new(Registry::new());
    let invocation = registry.start(Cohort::GroupAttempt);
    registry.state.lock().unwrap().cohorts[1].active = 0;
    invocation.returned();
    assert!(!registry.snapshot().valid);
}

#[test]
fn local_arithmetic_and_timestamp_errors_invalidate_the_closed_sample() {
    let registry = Arc::new(Registry::new());
    let base = Instant::now();
    let mut capture = Capture::new(registry.clone(), 1, base);
    capture.next_span = u64::MAX;
    assert!(capture.enter(Stage::NativeSql, base).is_none());
    assert!(!capture.close(base, true).valid);
    let mut capture = Capture::new(registry.clone(), 1, base);
    capture.tick(base - Duration::from_nanos(1));
    assert!(!capture.close(base, true).valid);
    let mut capture = Capture::new(registry.clone(), 1, base);
    capture.stages[0].exclusive_ns = u64::MAX;
    capture.tick(time(base, 1));
    assert!(!capture.close(time(base, 2), true).valid);
    let mut capture = Capture::new(registry.clone(), 1, base);
    capture.depth = MAX_DEPTH + 1;
    capture.tick(base);
    assert!(capture.enter(Stage::NativeSql, base).is_none());
    assert!(!capture.close(base, true).valid);
    let mut capture = Capture::new(registry.clone(), 1, base);
    capture.leave(1, base, true);
    assert!(!capture.close(base, true).valid);
    let mut capture = Capture::new(registry, 1, base);
    capture.stages[Stage::NativeSql as usize].exclusive_ns = u64::MAX;
    capture.stages[Stage::NativeSql as usize].inclusive_ns = u64::MAX;
    capture.stages[Stage::NativeFrames as usize].exclusive_ns = 1;
    capture.stages[Stage::NativeFrames as usize].inclusive_ns = 1;
    assert!(!capture.close(base, true).valid);
}

#[test]
fn generation_exhaustion_and_lost_root_are_sticky_but_do_not_stop_the_work() {
    let registry = Arc::new(Registry::new());
    CURRENT.with(|local| {
        let before = local.generation.replace(u64::MAX);
        registry
            .start_with(Cohort::SingleExecute, &|| panic!("exhausted clock"))
            .returned();
        local.generation.set(before);
    });
    assert!(!registry.snapshot().valid);
    let missing = Arc::new(Registry::new());
    let invocation = missing.start(Cohort::SingleExecute);
    CURRENT.with(|local| {
        local.capture.borrow_mut().take();
    });
    invocation.returned();
    assert!(!missing.snapshot().valid);
    assert_eq!(
        (
            missing.snapshot().cohorts[0].active,
            missing.snapshot().cohorts[0].incomplete
        ),
        (0, 1)
    );
}

#[test]
fn aggregate_overflow_and_poison_remain_visible_on_every_later_snapshot() {
    let registry = Arc::new(Registry::new());
    let invocation = registry.start(Cohort::SingleExecute);
    {
        let mut state = registry.state.lock().unwrap();
        state.cohorts[0].returned_ns = u64::MAX;
        state.cohorts[0].stages[0].calls = u64::MAX;
        state.cohorts[0].stages[0].buckets[0] = u64::MAX;
    }
    invocation.returned();
    assert!(!registry.snapshot().valid);
    let poisoned = Arc::new(Registry::new());
    let _ = catch_unwind(AssertUnwindSafe(|| {
        let _state = poisoned.state.lock().unwrap();
        panic!("aggregate poison");
    }));
    let invocation = poisoned.start(Cohort::GroupAttempt);
    assert_eq!(
        measure(Stage::HeadCas, || "business result"),
        "business result"
    );
    invocation.returned();
    assert!(!poisoned.snapshot().valid);
    assert!(!poisoned.snapshot().valid);
}

#[test]
fn parallel_threads_share_only_fixed_aggregate_state() {
    let registry = Arc::new(Registry::new());
    let threads: Vec<_> = (0..8)
        .map(|_| {
            let registry = registry.clone();
            std::thread::spawn(move || {
                for _ in 0..12 {
                    let invocation = registry.start(Cohort::SingleExecute);
                    measure(Stage::ImmutableReadback, std::thread::yield_now);
                    invocation.returned();
                }
            })
        })
        .collect();
    for thread in threads {
        thread.join().unwrap();
    }
    let snapshot = registry.snapshot();
    conserved(snapshot);
    assert_eq!(
        (snapshot.cohorts[0].started, snapshot.cohorts[0].returned),
        (96, 96)
    );
    assert_eq!(
        snapshot.cohorts[0].stages[Stage::ImmutableReadback as usize].returned,
        96
    );
}

#[test]
fn thread_local_teardown_cannot_panic_or_leave_an_active_root() {
    thread_local! {
        static HELD: RefCell<Option<(Invocation, Span)>> = const { RefCell::new(None) };
    }
    let registry = Arc::new(Registry::new());
    let owned = registry.clone();
    std::thread::spawn(move || {
        HELD.with(|held| {
            assert!(held.borrow().is_none());
        });
        let invocation = owned.start(Cohort::SingleExecute);
        let child = Span::start(Stage::NativeSql);
        HELD.with(|held| {
            *held.borrow_mut() = Some((invocation, child));
        });
    })
    .join()
    .unwrap();
    assert!(!registry.snapshot().valid);
    assert_eq!(
        (
            registry.snapshot().cohorts[0].active,
            registry.snapshot().cohorts[0].incomplete
        ),
        (0, 1)
    );
}

#[test]
fn starting_after_thread_local_destruction_preserves_the_callback() {
    struct AfterLocal(Arc<Registry>, Arc<std::sync::atomic::AtomicUsize>);
    impl Drop for AfterLocal {
        fn drop(&mut self) {
            self.0.start(Cohort::GroupAttempt).returned();
            measure(Stage::NativeSql, || {
                self.1.fetch_add(1, Ordering::Relaxed);
            });
        }
    }
    thread_local! {
        static AFTER: RefCell<Option<AfterLocal>> = const { RefCell::new(None) };
    }
    let registry = Arc::new(Registry::new());
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let owned = registry.clone();
    let counted = calls.clone();
    std::thread::spawn(move || {
        AFTER.with(|after| {
            *after.borrow_mut() = Some(AfterLocal(owned.clone(), counted));
        });
        owned.start(Cohort::GroupAttempt).returned();
    })
    .join()
    .unwrap();
    assert!(!registry.snapshot().valid);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(registry.snapshot().cohorts[1].started, 1);
}
