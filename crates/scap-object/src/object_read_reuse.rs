//! Optional, one-invocation reuse of already verified immutable object bytes.
//! This capability owns no authority and never crosses a publication boundary.

use std::mem::{align_of, size_of};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, TryLockError, Weak};
use std::thread::{self, ThreadId};

pub(super) const MAX_ENTRIES: usize = 32;
pub(super) const MAX_BYTES: usize = 256 * 1024;
const METADATA_BYTES: usize = 4 * 1024;
pub(super) const ARENA_BYTES: usize = MAX_BYTES - METADATA_BYTES;

/// Only the three synchronous Execute entry points construct this guard.
pub(super) struct ReuseScope {
    state: Option<Arc<ReadReuse>>,
}

pub(super) struct ReadReuse {
    open: AtomicBool,
    bound: AtomicBool,
    head_seen: AtomicBool,
    epoch: AtomicU64,
    thread: ThreadId,
    memo: Mutex<Memo>,
}

struct Memo {
    entries: [Entry; MAX_ENTRIES],
    count: usize,
    bytes: Vec<u8>,
}

/// A hit borrows the single arena until the original consumer returns/unwinds.
pub(super) struct CachedBytes<'a> {
    reuse: &'a ReadReuse,
    memo: MutexGuard<'a, Memo>,
    offset: usize,
    length: usize,
}

impl CachedBytes<'_> {
    pub(super) fn as_slice(&self) -> &[u8] {
        &self.memo.bytes[self.offset..self.offset + self.length]
    }
}

impl Drop for CachedBytes<'_> {
    fn drop(&mut self) {
        if thread::panicking() {
            self.reuse.open.store(false, Ordering::Release);
        }
        if !self.reuse.open.load(Ordering::Acquire) {
            self.memo.clear();
        }
    }
}

#[derive(Clone, Copy)]
struct Entry {
    hash: [u8; 64],
    offset: usize,
    length: usize,
}

impl Entry {
    const EMPTY: Self = Self {
        hash: [0; 64],
        offset: 0,
        length: 0,
    };
}

// Rust 1.90 ArcInner is repr(C): two AtomicUsize counts followed by the value.
// Reserve both alignment gaps, the guard, Weak, temporary Arc/lock handles,
// and the lineage epoch. Allocator bookkeeping/RSS is not a requested Layout.
const FIXED_BYTES: usize = size_of::<ReadReuse>()
    + 2 * size_of::<AtomicUsize>()
    + 2 * align_of::<ReadReuse>()
    + size_of::<ReuseScope>()
    + size_of::<Weak<ReadReuse>>()
    + 4 * size_of::<Arc<ReadReuse>>()
    + size_of::<CachedBytes<'static>>()
    + size_of::<AtomicU64>();
const _: () = assert!(FIXED_BYTES <= METADATA_BYTES);

impl ReuseScope {
    pub(super) fn new(enabled: bool) -> Self {
        Self {
            state: enabled.then(|| {
                Arc::new(ReadReuse {
                    open: AtomicBool::new(true),
                    bound: AtomicBool::new(false),
                    head_seen: AtomicBool::new(false),
                    epoch: AtomicU64::new(u64::MAX),
                    thread: thread::current().id(),
                    memo: Mutex::new(Memo {
                        entries: [Entry::EMPTY; MAX_ENTRIES],
                        count: 0,
                        bytes: Vec::new(),
                    }),
                })
            }),
        }
    }

    /// Record the stamp returned BEFORE the original fresh HEAD GET starts.
    pub(super) fn head_attempt(&self, epoch: u64) {
        if let Some(state) = &self.state {
            if state.head_seen.swap(true, Ordering::AcqRel) {
                state.close();
            } else {
                state.epoch.store(epoch, Ordering::Release);
            }
        }
    }

    /// One context only; a nested/other namespace cannot inherit the scope.
    pub(super) fn bind(&self) -> Weak<ReadReuse> {
        if let Some(state) = &self.state {
            if state.open.load(Ordering::Acquire)
                && state.head_seen.load(Ordering::Acquire)
                && !state.bound.swap(true, Ordering::AcqRel)
            {
                return Arc::downgrade(state);
            }
        }
        Weak::new()
    }
}

impl Drop for ReuseScope {
    fn drop(&mut self) {
        if let Some(state) = &self.state {
            state.close();
        }
    }
}

impl ReadReuse {
    pub(super) fn eligible(&self, epoch: u64, healthy: bool) -> bool {
        if self.open.load(Ordering::Acquire)
            && healthy
            && epoch != u64::MAX
            && self.epoch.load(Ordering::Acquire) == epoch
            && self.thread == thread::current().id()
        {
            true
        } else {
            self.close();
            false
        }
    }

    /// A miss leaves original loading/consumption entirely to the caller.
    pub(super) fn cached(&self, hash: &str) -> Option<CachedBytes<'_>> {
        let mut memo = match self.memo.try_lock() {
            Ok(memo) => memo,
            Err(TryLockError::WouldBlock) => return None,
            Err(TryLockError::Poisoned(error)) => {
                self.open.store(false, Ordering::Release);
                error.into_inner().clear();
                return None;
            }
        };
        if !self.open.load(Ordering::Acquire) {
            memo.clear();
            return None;
        }
        let entry = *memo.entries[..memo.count]
            .iter()
            .find(|entry| entry.hash.as_slice() == hash.as_bytes())?;
        Some(CachedBytes {
            reuse: self,
            memo,
            offset: entry.offset,
            length: entry.length,
        })
    }

    pub(super) fn remember(&self, hash: &str, bytes: &[u8]) {
        match self.memo.try_lock() {
            Ok(mut memo) => {
                if self.open.load(Ordering::Acquire) {
                    memo.remember(hash, bytes, allocate_arena);
                } else {
                    memo.clear();
                }
            }
            Err(TryLockError::WouldBlock) => {}
            Err(TryLockError::Poisoned(error)) => {
                self.open.store(false, Ordering::Release);
                error.into_inner().clear();
            }
        }
    }

    pub(super) fn close(&self) {
        self.open.store(false, Ordering::Release);
        match self.memo.try_lock() {
            Ok(mut memo) => memo.clear(),
            Err(TryLockError::Poisoned(error)) => error.into_inner().clear(),
            Err(TryLockError::WouldBlock) => {}
        }
    }
}

impl Memo {
    fn remember(
        &mut self,
        hash: &str,
        bytes: &[u8],
        allocate: fn(usize) -> Result<Vec<u8>, std::collections::TryReserveError>,
    ) {
        let Ok(hash) = <[u8; 64]>::try_from(hash.as_bytes()) else {
            return;
        };
        if self.count == MAX_ENTRIES
            || bytes.len() > ARENA_BYTES - self.bytes.len()
            || self.entries[..self.count]
                .iter()
                .any(|entry| entry.hash == hash)
        {
            return;
        }
        if self.bytes.capacity() == 0 {
            let Ok(arena) = allocate(ARENA_BYTES) else {
                return;
            };
            // The fixed toolchain requests this exact Layout. Still reject a
            // changed allocation port rather than retaining excess capacity,
            // accepting a short allocation which would grow, or prior bytes.
            if arena.capacity() != ARENA_BYTES || !arena.is_empty() {
                return;
            }
            self.bytes = arena;
        }
        let offset = self.bytes.len();
        self.bytes.extend_from_slice(bytes);
        self.entries[self.count] = Entry {
            hash,
            offset,
            length: bytes.len(),
        };
        self.count += 1;
    }

    fn clear(&mut self) {
        self.bytes = Vec::new();
        self.count = 0;
    }
}

fn allocate_arena(bytes: usize) -> Result<Vec<u8>, std::collections::TryReserveError> {
    let mut arena = Vec::new();
    arena.try_reserve_exact(bytes)?;
    Ok(arena)
}

#[cfg(test)]
#[path = "object_read_reuse_tests.rs"]
mod tests;
