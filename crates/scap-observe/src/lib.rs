//! Bounded wall-time attribution for synchronous, thread-confined invocations.
//!
//! Inclusive intervals overlap. Only exclusive nanoseconds partition a closed
//! invocation's observed prefix. A returned error is a complete observation;
//! unwinding records a censored prefix without catching or changing the panic.

use std::cell::{Cell, RefCell};
use std::marker::PhantomData;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

pub const MAX_DEPTH: usize = 16;
pub const HISTOGRAM_UPPER_BOUNDS_NS: [u64; 19] = [
    100_000,
    500_000,
    1_000_000,
    5_000_000,
    10_000_000,
    50_000_000,
    100_000_000,
    500_000_000,
    1_000_000_000,
    2_500_000_000,
    5_000_000_000,
    10_000_000_000,
    30_000_000_000,
    60_000_000_000,
    300_000_000_000,
    1_800_000_000_000,
    86_400_000_000_000,
    604_800_000_000_000,
    u64::MAX,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cohort {
    SingleExecute,
    GroupAttempt,
}

impl Cohort {
    pub const ALL: [Self; 2] = [Self::SingleExecute, Self::GroupAttempt];

    pub fn name(self) -> &'static str {
        match self {
            Self::SingleExecute => "single_execute",
            Self::GroupAttempt => "group_attempt",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stage {
    Other,
    Admission,
    Recovery,
    HistoryVerify,
    NativeSql,
    ResultEncode,
    NativeCommit,
    NativeFrames,
    NativeCheckpoint,
    DataTree,
    ResultStore,
    RequestIndex,
    ObjectEncode,
    ObjectRead,
    ImmutablePut,
    ImmutableReadback,
    ManifestVerify,
    HeadPrepare,
    HeadCas,
    ResultDecode,
}

impl Stage {
    pub const ALL: [Self; 20] = [
        Self::Other,
        Self::Admission,
        Self::Recovery,
        Self::HistoryVerify,
        Self::NativeSql,
        Self::ResultEncode,
        Self::NativeCommit,
        Self::NativeFrames,
        Self::NativeCheckpoint,
        Self::DataTree,
        Self::ResultStore,
        Self::RequestIndex,
        Self::ObjectEncode,
        Self::ObjectRead,
        Self::ImmutablePut,
        Self::ImmutableReadback,
        Self::ManifestVerify,
        Self::HeadPrepare,
        Self::HeadCas,
        Self::ResultDecode,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::Other => "other",
            Self::Admission => "admission",
            Self::Recovery => "recovery",
            Self::HistoryVerify => "history_verify",
            Self::NativeSql => "native_sql",
            Self::ResultEncode => "result_encode",
            Self::NativeCommit => "native_commit",
            Self::NativeFrames => "native_frames",
            Self::NativeCheckpoint => "native_checkpoint",
            Self::DataTree => "data_tree",
            Self::ResultStore => "result_store",
            Self::RequestIndex => "request_index",
            Self::ObjectEncode => "object_encode",
            Self::ObjectRead => "object_read",
            Self::ImmutablePut => "immutable_put",
            Self::ImmutableReadback => "immutable_readback",
            Self::ManifestVerify => "manifest_verify",
            Self::HeadPrepare => "head_prepare",
            Self::HeadCas => "head_cas",
            Self::ResultDecode => "result_decode",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StageSnapshot {
    pub stage: Stage,
    pub calls: u64,
    pub returned: u64,
    pub censored: u64,
    pub reached_invocations: u64,
    /// Observed inclusive prefixes, including censored spans.
    pub inclusive_ns: u64,
    /// Complete returned samples only; this is the histogram's sum.
    pub returned_inclusive_ns: u64,
    /// Time while this stage was the topmost observed span.
    pub exclusive_ns: u64,
    pub buckets: [u64; 19],
}

impl StageSnapshot {
    fn new(stage: Stage) -> Self {
        Self {
            stage,
            calls: 0,
            returned: 0,
            censored: 0,
            reached_invocations: 0,
            inclusive_ns: 0,
            returned_inclusive_ns: 0,
            exclusive_ns: 0,
            buckets: [0; 19],
        }
    }

    fn finish(&mut self, elapsed: u64, returned: bool) -> bool {
        let mut valid = add(&mut self.inclusive_ns, elapsed);
        if returned {
            valid &= add(&mut self.returned, 1);
            valid &= add(&mut self.returned_inclusive_ns, elapsed);
            valid &= bucket(&mut self.buckets, elapsed);
        } else {
            valid &= add(&mut self.censored, 1);
        }
        valid
    }

    fn merge(&mut self, sample: Self) -> bool {
        let mut valid = true;
        for (total, amount) in [
            (&mut self.calls, sample.calls),
            (&mut self.returned, sample.returned),
            (&mut self.censored, sample.censored),
            (&mut self.reached_invocations, sample.reached_invocations),
            (&mut self.inclusive_ns, sample.inclusive_ns),
            (
                &mut self.returned_inclusive_ns,
                sample.returned_inclusive_ns,
            ),
            (&mut self.exclusive_ns, sample.exclusive_ns),
        ] {
            valid &= add(total, amount);
        }
        for (total, amount) in self.buckets.iter_mut().zip(sample.buckets) {
            valid &= add(total, amount);
        }
        valid
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CohortSnapshot {
    pub cohort: Cohort,
    pub started: u64,
    pub returned: u64,
    pub incomplete: u64,
    pub active: u64,
    /// All closed roots' observed prefixes, including incomplete roots.
    pub observed_ns: u64,
    pub returned_ns: u64,
    pub buckets: [u64; 19],
    pub stages: [StageSnapshot; 20],
}

impl CohortSnapshot {
    fn new(cohort: Cohort) -> Self {
        Self {
            cohort,
            started: 0,
            returned: 0,
            incomplete: 0,
            active: 0,
            observed_ns: 0,
            returned_ns: 0,
            buckets: [0; 19],
            stages: Stage::ALL.map(StageSnapshot::new),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Snapshot {
    pub valid: bool,
    pub cohorts: [CohortSnapshot; 2],
}

pub struct Registry {
    state: Mutex<Snapshot>,
    invalid: AtomicBool,
}

impl Default for Registry {
    fn default() -> Self {
        Self::new()
    }
}

impl Registry {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(Snapshot {
                valid: true,
                cohorts: Cohort::ALL.map(CohortSnapshot::new),
            }),
            invalid: AtomicBool::new(false),
        }
    }

    fn invalidate(&self) {
        self.invalid.store(true, Ordering::Release);
    }

    fn lock(&self) -> MutexGuard<'_, Snapshot> {
        match self.state.lock() {
            Ok(state) => state,
            Err(poison) => {
                let mut state = poison.into_inner();
                state.valid = false;
                state
            }
        }
    }

    /// Active captures contribute only root counts. Their partial stage data
    /// is never mixed into the closed-root distributions.
    pub fn snapshot(&self) -> Snapshot {
        let mut snapshot = *self.lock();
        snapshot.valid &= !self.invalid.load(Ordering::Acquire);
        snapshot
    }

    pub fn start(self: &Arc<Self>, cohort: Cohort) -> Invocation {
        self.start_with(cohort, &Instant::now)
    }

    fn start_with(self: &Arc<Self>, cohort: Cohort, now: &dyn Fn() -> Instant) -> Invocation {
        let installed = CURRENT.try_with(|local| {
            let Ok(mut current) = local.capture.try_borrow_mut() else {
                local.invalid.set(true);
                self.invalidate();
                return None;
            };
            local.discard_abandoned(&mut current);
            if current.is_some() {
                local.invalid.set(true);
                self.invalidate();
                return None;
            }
            let Some(generation) = local.generation.get().checked_add(1) else {
                self.invalidate();
                return None;
            };
            local.generation.set(generation);
            local.invalid.set(false);
            *current = Some(Capture::new(self.clone(), generation, now()));
            Some(generation)
        });
        let key = match installed {
            Ok(Some(generation)) => {
                let mut state = self.lock();
                let counts = &mut state.cohorts[cohort as usize];
                let mut valid = add(&mut counts.started, 1);
                valid &= add(&mut counts.active, 1);
                state.valid &= valid;
                Some(RootKey {
                    registry: self.clone(),
                    generation,
                    cohort,
                })
            }
            Ok(None) => None,
            Err(_) => {
                self.invalidate();
                None
            }
        };
        Invocation {
            key,
            thread: PhantomData,
        }
    }

    fn finish(&self, cohort: Cohort, sample: Option<Closed>, returned: bool) {
        let mut state = self.lock();
        let counts = &mut state.cohorts[cohort as usize];
        let mut valid = release(&mut counts.active);
        match sample {
            Some(sample) => {
                valid &= sample.valid;
                valid &= add(&mut counts.observed_ns, sample.elapsed);
                if returned {
                    valid &= add(&mut counts.returned, 1);
                    valid &= add(&mut counts.returned_ns, sample.elapsed);
                    valid &= bucket(&mut counts.buckets, sample.elapsed);
                } else {
                    valid &= add(&mut counts.incomplete, 1);
                }
                for (total, stage) in counts.stages.iter_mut().zip(sample.stages) {
                    valid &= total.merge(stage);
                }
            }
            None => {
                let _ = add(&mut counts.incomplete, 1);
                valid = false;
            }
        }
        state.valid &= valid;
    }
}

fn add(target: &mut u64, amount: u64) -> bool {
    match target.checked_add(amount) {
        Some(next) => {
            *target = next;
            true
        }
        None => false,
    }
}

fn release(target: &mut u64) -> bool {
    match target.checked_sub(1) {
        Some(next) => {
            *target = next;
            true
        }
        None => false,
    }
}

fn bucket(buckets: &mut [u64; 19], elapsed: u64) -> bool {
    let index = HISTOGRAM_UPPER_BOUNDS_NS.partition_point(|upper| *upper < elapsed);
    add(&mut buckets[index], 1)
}

fn nanos(elapsed: Duration) -> Option<u64> {
    u64::try_from(elapsed.as_nanos()).ok()
}

#[derive(Clone, Copy)]
struct Frame {
    stage: Stage,
    started: Instant,
    token: u64,
}

struct Capture {
    registry: Arc<Registry>,
    generation: u64,
    started: Instant,
    last: Instant,
    valid: bool,
    frames: [Option<Frame>; MAX_DEPTH],
    depth: usize,
    next_span: u64,
    stages: [StageSnapshot; 20],
}

struct Closed {
    valid: bool,
    elapsed: u64,
    stages: [StageSnapshot; 20],
}

impl Capture {
    fn new(registry: Arc<Registry>, generation: u64, started: Instant) -> Self {
        let mut stages = Stage::ALL.map(StageSnapshot::new);
        stages[Stage::Other as usize].calls = 1;
        Self {
            registry,
            generation,
            started,
            last: started,
            valid: true,
            frames: [None; MAX_DEPTH],
            depth: 0,
            next_span: 0,
            stages,
        }
    }

    fn elapsed(&mut self, from: Instant, to: Instant) -> u64 {
        match to.checked_duration_since(from).and_then(nanos) {
            Some(elapsed) => elapsed,
            None => {
                self.valid = false;
                0
            }
        }
    }

    fn tick(&mut self, at: Instant) {
        let elapsed = self.elapsed(self.last, at);
        self.last = at;
        let stage = if self.depth == 0 {
            Stage::Other
        } else {
            match self.frames.get(self.depth - 1).and_then(Option::as_ref) {
                Some(frame) => frame.stage,
                None => {
                    self.valid = false;
                    return;
                }
            }
        };
        self.valid &= add(&mut self.stages[stage as usize].exclusive_ns, elapsed);
    }

    fn enter(&mut self, stage: Stage, at: Instant) -> Option<u64> {
        if stage == Stage::Other || self.depth >= MAX_DEPTH {
            self.valid = false;
            return None;
        }
        let Some(token) = self.next_span.checked_add(1) else {
            self.valid = false;
            return None;
        };
        self.next_span = token;
        self.tick(at);
        self.frames[self.depth] = Some(Frame {
            stage,
            started: at,
            token,
        });
        self.depth += 1;
        self.valid &= add(&mut self.stages[stage as usize].calls, 1);
        Some(token)
    }

    fn leave(&mut self, token: u64, at: Instant, returned: bool) {
        let frame = self
            .depth
            .checked_sub(1)
            .and_then(|index| self.frames.get(index))
            .and_then(|frame| *frame);
        let Some(frame) = frame else {
            self.valid = false;
            return;
        };
        if frame.token != token {
            self.valid = false;
            return;
        }
        self.tick(at);
        self.depth -= 1;
        self.frames[self.depth] = None;
        let elapsed = self.elapsed(frame.started, at);
        self.valid &= self.stages[frame.stage as usize].finish(elapsed, returned);
    }

    fn close(mut self, at: Instant, returned: bool) -> Closed {
        self.tick(at);
        // A correct unwind drops child guards before its root. An outstanding
        // child here is a diagnostic misuse, never a reason to alter work.
        if self.depth != 0 {
            self.valid = false;
            while self.depth != 0 {
                match self.frames.get(self.depth - 1).and_then(|frame| *frame) {
                    Some(frame) => self.leave(frame.token, at, false),
                    None => self.depth -= 1,
                }
            }
        }
        let elapsed = self.elapsed(self.started, at);
        self.valid &= self.stages[Stage::Other as usize].finish(elapsed, returned);
        let mut exclusive = Some(0u64);
        for stage in &mut self.stages {
            stage.reached_invocations = u64::from(stage.calls != 0);
            self.valid &= stage.returned.checked_add(stage.censored) == Some(stage.calls);
            self.valid &= stage.inclusive_ns >= stage.exclusive_ns;
            exclusive = exclusive.and_then(|total| total.checked_add(stage.exclusive_ns));
        }
        self.valid &= exclusive == Some(elapsed);
        Closed {
            valid: self.valid,
            elapsed,
            stages: self.stages,
        }
    }
}

struct Local {
    generation: Cell<u64>,
    invalid: Cell<bool>,
    abandoned: Cell<Option<u64>>,
    capture: RefCell<Option<Capture>>,
}

impl Local {
    const fn new() -> Self {
        Self {
            generation: Cell::new(0),
            invalid: Cell::new(false),
            abandoned: Cell::new(None),
            capture: RefCell::new(None),
        }
    }

    fn discard_abandoned(&self, capture: &mut Option<Capture>) {
        if let Some(generation) = self.abandoned.take() {
            if capture.as_ref().map(|capture| capture.generation) == Some(generation) {
                *capture = None;
            }
        }
    }
}

thread_local! {
    static CURRENT: Local = const { Local::new() };
}

struct RootKey {
    registry: Arc<Registry>,
    generation: u64,
    cohort: Cohort,
}

/// The guard is !Send. Callers must keep captures synchronous, without await.
pub struct Invocation {
    key: Option<RootKey>,
    thread: PhantomData<Rc<()>>,
}

impl Invocation {
    pub fn returned(mut self) {
        self.finish_with(true, &Instant::now);
    }

    fn finish_with(&mut self, returned: bool, now: &dyn Fn() -> Instant) {
        let Some(key) = self.key.take() else {
            return;
        };
        let captured = CURRENT.try_with(|local| {
            let Ok(mut current) = local.capture.try_borrow_mut() else {
                local.invalid.set(true);
                local.abandoned.set(Some(key.generation));
                return None;
            };
            local.discard_abandoned(&mut current);
            if current.as_ref().map(|capture| capture.generation) != Some(key.generation) {
                return None;
            }
            current.take().map(|mut capture| {
                capture.valid &= !local.invalid.replace(false);
                capture
            })
        });
        // The old TLS capture is gone before either the clock/closure merge
        // or the process-wide aggregate lock is entered.
        let sample = match captured {
            Ok(Some(capture)) => Some(capture.close(now(), returned)),
            Ok(None) | Err(_) => None,
        };
        key.registry.finish(key.cohort, sample, returned);
    }
}

impl Drop for Invocation {
    fn drop(&mut self) {
        self.finish_with(false, &Instant::now);
    }
}

struct SpanKey {
    registry: Arc<Registry>,
    generation: u64,
    token: u64,
}

pub struct Span {
    key: Option<SpanKey>,
    thread: PhantomData<Rc<()>>,
}

impl Span {
    pub fn start(stage: Stage) -> Self {
        Self::start_with(stage, &Instant::now)
    }

    fn start_with(stage: Stage, now: &dyn Fn() -> Instant) -> Self {
        let key = CURRENT
            .try_with(|local| {
                let Ok(mut current) = local.capture.try_borrow_mut() else {
                    local.invalid.set(true);
                    return None;
                };
                local.discard_abandoned(&mut current);
                let capture = current.as_mut()?;
                let token = capture.enter(stage, now())?;
                Some(SpanKey {
                    registry: capture.registry.clone(),
                    generation: capture.generation,
                    token,
                })
            })
            .ok()
            .flatten();
        Self {
            key,
            thread: PhantomData,
        }
    }

    pub fn returned(mut self) {
        self.finish_with(true, &Instant::now);
    }

    fn finish_with(&mut self, returned: bool, now: &dyn Fn() -> Instant) {
        let Some(key) = self.key.take() else {
            return;
        };
        let finished = CURRENT.try_with(|local| {
            let Ok(mut current) = local.capture.try_borrow_mut() else {
                local.invalid.set(true);
                return false;
            };
            local.discard_abandoned(&mut current);
            let Some(capture) = current.as_mut() else {
                return false;
            };
            if capture.generation != key.generation {
                return false;
            }
            capture.leave(key.token, now(), returned);
            true
        });
        if !matches!(finished, Ok(true)) {
            key.registry.invalidate();
        }
    }
}

impl Drop for Span {
    fn drop(&mut self) {
        self.finish_with(false, &Instant::now);
    }
}

/// Returning Err is still a trusted end boundary. Unwinding is left entirely
/// to the caller and its original catch boundary; the guard records a prefix.
pub fn measure<T>(stage: Stage, work: impl FnOnce() -> T) -> T {
    let span = Span::start(stage);
    let result = work();
    span.returned();
    result
}

#[cfg(test)]
mod tests;
