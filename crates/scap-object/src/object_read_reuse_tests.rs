use super::*;
use std::alloc::Layout;
use std::panic::{catch_unwind, AssertUnwindSafe};

fn active() -> (ReuseScope, Arc<ReadReuse>) {
    let scope = ReuseScope::new(true);
    scope.head_attempt(7);
    let state = scope.bind().upgrade().unwrap();
    assert!(state.eligible(7, true));
    (scope, state)
}

fn hash(number: usize) -> String {
    format!("{number:064x}")
}

fn bytes(state: &ReadReuse, hash: &str) -> Option<Vec<u8>> {
    state.cached(hash).map(|value| value.as_slice().to_vec())
}

#[test]
fn default_off_unobserved_head_and_second_context_never_receive_a_capability() {
    let off = ReuseScope::new(false);
    off.head_attempt(1);
    assert!(off.bind().upgrade().is_none());
    let scope = ReuseScope::new(true);
    assert!(scope.bind().upgrade().is_none());
    scope.head_attempt(2);
    let first = scope.bind();
    assert!(first.upgrade().unwrap().eligible(2, true));
    assert!(scope.bind().upgrade().is_none());
    drop(scope);
    assert!(first.upgrade().is_none());
}

#[test]
fn original_epoch_failure_saturation_thread_and_repeat_head_permanently_close() {
    for (epoch, healthy) in [(8, true), (u64::MAX, true), (7, false)] {
        let (_scope, state) = active();
        state.remember(&hash(1), &[3]);
        assert!(!state.eligible(epoch, healthy));
        assert!(!state.eligible(7, true));
        assert_eq!(state.memo.lock().unwrap().bytes.capacity(), 0);
    }
    let (scope, state) = active();
    scope.head_attempt(7);
    assert!(!state.eligible(7, true));
    assert!(scope.bind().upgrade().is_none());
    let (_scope, state) = active();
    state.remember(&hash(1), &[3]);
    let foreign = state.clone();
    std::thread::spawn(move || assert!(!foreign.eligible(7, true)))
        .join()
        .unwrap();
    assert!(!state.eligible(7, true));
}

#[test]
fn a_miss_preserves_original_loading_and_hits_borrow_the_exact_bytes() {
    let (_scope, state) = active();
    assert!(state.cached(&hash(1)).is_none());
    state.remember(&hash(1), &[2, 3, 4]);
    assert_eq!(bytes(&state, &hash(1)), Some(vec![2, 3, 4]));
    state.remember(&hash(1), &[9]);
    assert_eq!(bytes(&state, &hash(1)), Some(vec![2, 3, 4]));
    assert_eq!(state.memo.lock().unwrap().count, 1);
}

#[test]
fn entry_limit_is_fill_first_without_eviction_or_unbounded_key_allocations() {
    let (_scope, state) = active();
    state.remember("not-a-hash", &[1]);
    assert_eq!(state.memo.lock().unwrap().bytes.capacity(), 0);
    for number in 0..MAX_ENTRIES {
        state.remember(&hash(number), &[number as u8]);
    }
    state.remember(&hash(MAX_ENTRIES), &[255]);
    assert!(bytes(&state, &hash(MAX_ENTRIES)).is_none());
    for number in 0..MAX_ENTRIES {
        assert_eq!(bytes(&state, &hash(number)), Some(vec![number as u8]));
    }
    let memo = state.memo.lock().unwrap();
    assert_eq!(memo.count, MAX_ENTRIES);
    assert_eq!(memo.bytes.len(), MAX_ENTRIES);
    assert_eq!(memo.bytes.capacity(), ARENA_BYTES);
}

#[test]
fn capacity_includes_the_control_block_and_never_grows_past_the_one_arena() {
    let (_scope, state) = active();
    state.remember(&hash(1), &vec![5; ARENA_BYTES + 1]);
    assert_eq!(state.memo.lock().unwrap().bytes.capacity(), 0);
    state.remember(&hash(2), &vec![6; ARENA_BYTES]);
    state.remember(&hash(3), &[7]);
    assert_eq!(bytes(&state, &hash(2)), Some(vec![6; ARENA_BYTES]));
    assert!(bytes(&state, &hash(3)).is_none());
    let memo = state.memo.lock().unwrap();
    assert_eq!(memo.count, 1);
    assert_eq!(memo.bytes.capacity(), ARENA_BYTES);
    let arc_layout = Layout::new::<[AtomicUsize; 2]>()
        .extend(Layout::new::<ReadReuse>())
        .unwrap()
        .0
        .pad_to_align();
    assert!(arc_layout.size() < FIXED_BYTES);
    assert!(memo.bytes.capacity() + FIXED_BYTES <= MAX_BYTES);
    assert_eq!(size_of::<Arc<ReadReuse>>(), size_of::<usize>());
    assert_eq!(size_of::<Weak<ReadReuse>>(), size_of::<usize>());
}

#[test]
fn a_failed_fixed_reservation_leaves_the_original_success_unmodified() {
    let (_scope, state) = active();
    let mut memo = state.memo.lock().unwrap();
    memo.remember(&hash(1), &[1], |_| allocate_arena(usize::MAX));
    assert_eq!(memo.count, 0);
    assert_eq!(memo.bytes.capacity(), 0);
    memo.remember(&hash(2), &[2], allocate_arena);
    assert_eq!(memo.count, 1);
    assert_eq!(memo.bytes, [2]);
    assert_eq!(allocate_arena(0).unwrap().capacity(), 0);
}

#[test]
fn unexpected_actual_capacity_or_prior_bytes_are_bypassed_before_retention() {
    let (_scope, state) = active();
    let mut memo = state.memo.lock().unwrap();
    for allocate in [
        (|size| allocate_arena(size + 1))
            as fn(usize) -> Result<Vec<u8>, std::collections::TryReserveError>,
        |size| allocate_arena(size - 1),
        |size| {
            let mut arena = allocate_arena(size)?;
            arena.push(1);
            Ok(arena)
        },
    ] {
        memo.remember(&hash(1), &[3], allocate);
        assert_eq!(memo.bytes.capacity(), 0);
        assert_eq!(memo.count, 0);
    }
    memo.remember(&hash(1), &[3], allocate_arena);
    assert_eq!(memo.bytes.capacity(), ARENA_BYTES);
    assert_eq!(memo.bytes, [3]);
}

#[test]
fn nested_borrows_bypass_without_waiting_and_close_releases_when_the_reader_returns() {
    let (_scope, state) = active();
    state.remember(&hash(1), &[8, 9]);
    let value = {
        let value = state.cached(&hash(1)).unwrap();
        assert!(state.cached(&hash(1)).is_none());
        state.remember(&hash(2), &[3]);
        state.close();
        assert!(!state.eligible(7, true));
        value.as_slice().to_vec()
    };
    assert_eq!(value, vec![8, 9]);
    assert_eq!(state.memo.lock().unwrap().bytes.capacity(), 0);
    assert!(bytes(&state, &hash(1)).is_none());
    state.remember(&hash(3), &[4]);
    assert_eq!(state.memo.lock().unwrap().bytes.capacity(), 0);
}

#[test]
fn poison_is_only_a_closed_optimization_and_cannot_reopen_the_original_scope() {
    for operation in 0..3 {
        let (_scope, state) = active();
        state.remember(&hash(1), &[3]);
        assert!(catch_unwind(AssertUnwindSafe(|| {
            let _reader = state.cached(&hash(1)).unwrap();
            panic!("reader unwind");
        }))
        .is_err());
        assert!(!state.open.load(Ordering::Acquire));
        assert_eq!(
            state
                .memo
                .lock()
                .err()
                .unwrap()
                .into_inner()
                .bytes
                .capacity(),
            0
        );
        match operation {
            0 => assert!(state.cached(&hash(1)).is_none()),
            1 => state.remember(&hash(2), &[4]),
            _ => state.close(),
        }
        assert!(!state.eligible(7, true));
        let memo = state.memo.lock().err().unwrap().into_inner();
        assert_eq!(memo.bytes.capacity(), 0);
        assert_eq!(memo.count, 0);
    }
}

#[test]
fn guard_unwind_invalidates_a_long_lived_weak_and_temporary_upgrades_do_not_copy_bytes() {
    let mut weak = Weak::new();
    assert!(catch_unwind(AssertUnwindSafe(|| {
        let (scope, state) = active();
        state.remember(&hash(1), &[1]);
        weak = Arc::downgrade(&state);
        assert_eq!(Arc::strong_count(&state), 2);
        drop(state);
        assert_eq!(weak.strong_count(), 1);
        let _guard = scope;
        panic!("original invocation unwinds before its caller clears Session.state");
    }))
    .is_err());
    assert_eq!(weak.strong_count(), 0);
    assert!(weak.upgrade().is_none());

    let (scope, temporary) = active();
    temporary.remember(&hash(1), &[1]);
    let weak = Arc::downgrade(&temporary);
    drop(scope);
    assert_eq!(
        weak.strong_count(),
        1,
        "a borrowed access can still hold a temporary Arc"
    );
    assert!(!temporary.eligible(7, true));
    assert_eq!(temporary.memo.lock().unwrap().bytes.capacity(), 0);
    drop(temporary);
    assert!(weak.upgrade().is_none());
}
