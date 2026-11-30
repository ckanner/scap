//! One immutable namespace and one non-resumable operation prefix.
//! Diagnostics use the same backend/meter, Scope and original deadline.

use crate::data_tree::DataObjects;
use crate::format::{
    decode_head, digest, encode_object, head_key, object_key, CopyPlan, Envelope, Head, Payload,
    Scope, ValidatedFrame, INITIAL_STORAGE_GENERATION, MAX_HEAD_BYTES, MAX_OBJECT_BYTES,
};
use crate::object_read_reuse::{ReadReuse, ReuseScope};
use crate::{Database, Error, Snapshot};
use scap_object_store::{Condition, Objects, StoreError};
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Instant;

const MAX_CONTEXTS: usize = 64;

#[derive(Default)]
pub(super) struct Knowledge {
    slots: Mutex<Vec<Slot>>,
    reuse_epoch: AtomicU64,
}
struct Slot {
    generation: u64,
    references: usize,
    incident: bool,
    retired: bool,
}

struct AuthorityBasis {
    serial: u64,
    active: u64,
    allocated: u64,
    etag: String,
    fingerprint: [u8; 32],
}
fn head_fingerprint(head: &Head) -> [u8; 32] {
    Sha256::digest(serde_json::to_vec(head).expect("HEAD values serialize")).into()
}

impl Knowledge {
    pub(super) fn invalidate_reuse(&self) -> u64 {
        self.reuse_epoch
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |epoch| {
                Some(epoch.saturating_add(1))
            })
            .expect("epoch update always accepts")
            .saturating_add(1)
    }

    pub(super) fn reuse_epoch(&self) -> u64 {
        self.reuse_epoch.load(Ordering::Acquire)
    }

    fn acquire(&self, generation: u64) -> bool {
        let mut slots = self.slots.lock().expect("private lineage knowledge");
        if slots.iter().map(|slot| slot.references).sum::<usize>() >= MAX_CONTEXTS {
            return false;
        }
        if let Some(slot) = slots.iter_mut().find(|slot| slot.generation == generation) {
            slot.references += 1;
        } else {
            if slots.len() == MAX_CONTEXTS {
                return false;
            }
            slots.push(Slot {
                generation,
                references: 1,
                incident: false,
                retired: false,
            });
        }
        true
    }

    fn release(&self, generation: u64) {
        let mut slots = self.slots.lock().expect("private lineage knowledge");
        let slot = slots
            .iter_mut()
            .find(|slot| slot.generation == generation)
            .expect("owned lineage slot");
        slot.references -= 1;
        slots.retain(|slot| slot.references != 0 || (slot.incident && !slot.retired));
    }

    fn incident(&self, generation: u64, retired: bool) {
        let mut slots = self.slots.lock().expect("private lineage knowledge");
        let slot = slots
            .iter_mut()
            .find(|slot| slot.generation == generation)
            .expect("owned lineage slot");
        slot.incident = true;
        slot.retired |= retired;
    }

    pub(super) fn blocked(&self, generation: Option<u64>) -> bool {
        self.slots
            .lock()
            .expect("private lineage knowledge")
            .iter()
            .any(|slot| slot.incident && generation.is_none_or(|g| g == slot.generation))
    }
}

pub(super) struct ObjectContext {
    objects: Arc<dyn Objects>,
    scope: Scope,
    storage_generation: u64,
    basis: Option<AuthorityBasis>,
    quarantined: Arc<AtomicBool>,
    knowledge: Arc<Knowledge>,
    failed: AtomicBool,
    deadline: OnceLock<Instant>,
    reuse: Weak<ReadReuse>,
}

impl ObjectContext {
    pub(super) fn from_snapshot(
        database: &Database,
        snapshot: &Snapshot,
        deadline: Instant,
    ) -> Result<Self, Error> {
        Self::bound(
            database,
            snapshot,
            snapshot.head.storage.active_generation,
            deadline,
        )
    }

    fn bound(
        database: &Database,
        snapshot: &Snapshot,
        generation: u64,
        deadline: Instant,
    ) -> Result<Self, Error> {
        if snapshot.head.storage.terminal.is_some() {
            return Err(Error::Lifecycle);
        }
        let context = Self::new(
            database,
            &snapshot.head.scope,
            generation,
            Some(AuthorityBasis {
                serial: snapshot.head.head_serial,
                active: snapshot.head.storage.active_generation,
                allocated: snapshot.head.storage.allocated_through,
                etag: snapshot.etag.clone(),
                fingerprint: head_fingerprint(&snapshot.head),
            }),
        )?;
        context
            .deadline
            .set(deadline)
            .expect("new context deadline");
        Ok(context)
    }

    #[cfg(test)]
    pub(super) fn capture(database: &Database, head: &Head) -> Result<Self, Error> {
        if head.storage.terminal.is_some() {
            return Err(Error::Lifecycle);
        }
        Self::new(database, &head.scope, head.storage.active_generation, None)
    }

    pub(super) fn target(
        database: &Database,
        snapshot: &Snapshot,
        plan: &CopyPlan,
        deadline: Instant,
    ) -> Result<Self, Error> {
        if snapshot.head.storage.plan.as_ref() != Some(plan) || !plan.basis.matches(&snapshot.head)
        {
            return Err(Error::Conflict);
        }
        Self::bound(database, snapshot, plan.target, deadline)
    }

    pub(super) fn bootstrap(database: &Database) -> Result<Self, Error> {
        Self::new(database, &database.scope, INITIAL_STORAGE_GENERATION, None)
    }

    pub(super) fn bootstrap_at(database: &Database, deadline: Instant) -> Result<Self, Error> {
        let context = Self::bootstrap(database)?;
        context
            .deadline
            .set(deadline)
            .expect("new bootstrap deadline");
        Ok(context)
    }

    fn new(
        database: &Database,
        scope: &Scope,
        storage_generation: u64,
        basis: Option<AuthorityBasis>,
    ) -> Result<Self, Error> {
        if !database.knowledge.acquire(storage_generation) {
            return Err(Error::Store(StoreError::Budget));
        }
        Ok(Self {
            objects: database.objects.clone(),
            scope: scope.clone(),
            storage_generation,
            basis,
            quarantined: database.quarantined.clone(),
            knowledge: database.knowledge.clone(),
            failed: AtomicBool::new(false),
            deadline: OnceLock::new(),
            reuse: Weak::new(),
        })
    }

    pub(super) fn with_reuse(mut self, scope: &ReuseScope) -> Self {
        self.reuse = scope.bind();
        self
    }

    pub(super) fn close_reuse(&self) {
        if let Some(reuse) = self.reuse.upgrade() {
            reuse.close();
        }
    }

    fn reuse(&self) -> Option<Arc<ReadReuse>> {
        let reuse = self.reuse.upgrade()?;
        let healthy = !self.failed.load(Ordering::Acquire)
            && !self.quarantined.load(Ordering::Acquire)
            && !self.knowledge.blocked(Some(self.storage_generation));
        reuse
            .eligible(self.knowledge.reuse_epoch(), healthy)
            .then_some(reuse)
    }

    pub(super) fn matches(&self, head: &Head) -> bool {
        head.storage.terminal.is_none()
            && self.scope == head.scope
            && self.storage_generation == head.storage.active_generation
    }

    fn check(&self, deadline: Instant) -> Result<Instant, Error> {
        let deadline = deadline.min(*self.deadline.get_or_init(|| deadline));
        if self.failed.load(Ordering::Acquire) || Instant::now() >= deadline {
            self.close_reuse();
            return Err(Error::Unknown);
        }
        Ok(deadline)
    }

    pub(super) fn healthy(&self) -> Result<(), Error> {
        if self.failed.load(Ordering::Acquire) {
            self.close_reuse();
            return Err(Error::Unknown);
        }
        if self.quarantined.load(Ordering::Acquire)
            || self.knowledge.blocked(Some(self.storage_generation))
        {
            self.close_reuse();
            return Err(Error::Corrupt);
        }
        Ok(())
    }

    pub(super) fn observe(&self, error: Error) -> Error {
        self.close_reuse();
        if self.failed.swap(true, Ordering::AcqRel) {
            error
        } else {
            observe(&self.quarantined, error)
        }
    }

    fn physical(&self, error: Error, deadline: Instant) -> Error {
        self.close_reuse();
        if self.failed.swap(true, Ordering::AcqRel) {
            return error;
        }
        self.knowledge.incident(self.storage_generation, false);
        if Instant::now() >= deadline {
            return error;
        }
        // No recursive failure classification, fresh authorization or Snapshot output.
        self.knowledge.invalidate_reuse();
        let Ok(stored) = scap_observe::measure(scap_observe::Stage::ObjectRead, || {
            self.objects
                .get(&head_key(&self.scope), MAX_HEAD_BYTES, deadline)
        }) else {
            return error;
        };
        let head = match decode_head(&stored.bytes, &self.scope) {
            Ok(head) if !stored.etag.is_empty() => head,
            _ => {
                self.quarantined.store(true, Ordering::Release);
                return error;
            }
        };
        if let Some(basis) = &self.basis {
            if head.head_serial < basis.serial
                || head.storage.active_generation < basis.active
                || head.storage.allocated_through < basis.allocated
                || (head.head_serial == basis.serial
                    && (stored.etag != basis.etag || head_fingerprint(&head) != basis.fingerprint))
                || (head.head_serial > basis.serial && stored.etag == basis.etag)
                || head
                    .storage
                    .terminal
                    .as_ref()
                    .is_some_and(|terminal| terminal.serial <= basis.serial)
            {
                self.quarantined.store(true, Ordering::Release);
                return error;
            }
            // The original active/copy generation was protected. Same-serial
            // body equality above therefore cannot prove retirement; a valid
            // retirement observation necessarily has a strictly newer serial.
        }
        if head.storage.retired(self.storage_generation) {
            self.knowledge.incident(self.storage_generation, true);
            Error::SnapshotExpired
        } else {
            error
        }
    }

    fn source_error(&self, error: StoreError, deadline: Instant) -> Error {
        self.close_reuse();
        if matches!(
            error,
            StoreError::Missing | StoreError::Corrupt | StoreError::Limit
        ) {
            self.physical(Error::Store(error), deadline)
        } else {
            self.failed.store(true, Ordering::Release);
            Error::Store(error)
        }
    }

    /// A visitor's target/local failure closes the prefix without poisoning source.
    pub(super) fn with_raw<T>(
        &self,
        hash: &str,
        deadline: Instant,
        callback: impl FnOnce(&str, ValidatedFrame<'_>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let deadline = self.check(deadline)?;
        let key = object_key(&self.scope, self.storage_generation, hash);
        if let Some(reuse) = self.reuse() {
            if let Some(bytes) = reuse.cached(hash) {
                return self.consume(&key, bytes.as_slice(), hash, callback);
            }
        }
        let stored = scap_observe::measure(scap_observe::Stage::ObjectRead, || {
            self.objects.get(&key, MAX_OBJECT_BYTES, deadline)
        })
        .map_err(|error| self.source_error(error, deadline))?;
        if stored.bytes.len() > MAX_OBJECT_BYTES || digest(&stored.bytes) != hash {
            return Err(self.physical(Error::Format(crate::format::FormatError::Corrupt), deadline));
        }
        let result = self.consume(&key, &stored.bytes, hash, callback);
        if result.is_ok() {
            if let Some(reuse) = self.reuse() {
                reuse.remember(hash, &stored.bytes);
            }
        }
        result
    }

    fn consume<T>(
        &self,
        key: &str,
        bytes: &[u8],
        hash: &str,
        callback: impl FnOnce(&str, ValidatedFrame<'_>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        // Both real reads and hits retain the original frame/decode boundary.
        let frame = ValidatedFrame::parse(bytes, &self.scope, hash)
            .map_err(|error| self.observe(Error::Format(error)))?;
        callback(key, frame).inspect_err(|_| {
            self.failed.store(true, Ordering::Release);
            self.close_reuse();
        })
    }

    pub(super) fn save_raw(
        &self,
        hash: &str,
        bytes: &[u8],
        deadline: Instant,
    ) -> Result<(), Error> {
        let deadline = self.check(deadline)?;
        let key = object_key(&self.scope, self.storage_generation, hash);
        match scap_observe::measure(scap_observe::Stage::ImmutablePut, || {
            self.objects.put(&key, bytes, Condition::Absent, deadline)
        }) {
            Ok(_) | Err(StoreError::Conflict) => {}
            Err(error) => {
                self.failed.store(true, Ordering::Release);
                self.close_reuse();
                return Err(Error::Store(error));
            }
        }
        let stored = scap_observe::measure(scap_observe::Stage::ImmutableReadback, || {
            self.objects.get(&key, MAX_OBJECT_BYTES, deadline)
        })
        .map_err(|error| self.source_error(error, deadline))?;
        if stored.bytes != bytes {
            if digest(&stored.bytes) != hash {
                return Err(self.physical(Error::Corrupt, deadline));
            }
            return Err(self.observe(Error::Corrupt));
        }
        Ok(())
    }
}

impl Drop for ObjectContext {
    fn drop(&mut self) {
        // Every constructed context owns one successful admission; failed
        // admission returned Budget without producing a usable capability.
        self.knowledge.release(self.storage_generation);
    }
}

/// Authority/content semantics only. Captured contexts own physical failures.
pub(super) fn observe(quarantined: &AtomicBool, error: Error) -> Error {
    if matches!(
        error,
        Error::Corrupt | Error::Format(_) | Error::Engine(scap_object_sqlite::Error::InvalidImage)
    ) {
        quarantined.store(true, Ordering::Release);
    }
    error
}

impl DataObjects for ObjectContext {
    fn load(&self, root: &str, deadline: Instant) -> Result<Payload, Error> {
        self.with_raw(root, deadline, |_, frame| Ok(frame.into_envelope().payload))
    }

    fn save(&self, payload: Payload, deadline: Instant) -> Result<String, Error> {
        let (bytes, root) = scap_observe::measure(scap_observe::Stage::ObjectEncode, || {
            let envelope = Envelope {
                format: 2,
                scope: self.scope.clone(),
                payload,
            };
            let bytes = encode_object(&envelope).map_err(Error::Format)?;
            let root = digest(&bytes);
            Ok::<_, Error>((bytes, root))
        })?;
        self.save_raw(&root, &bytes, deadline)?;
        Ok(root)
    }
}

#[cfg(test)]
#[path = "head_fingerprint_tests.rs"]
mod fingerprint_tests;

#[cfg(test)]
#[path = "object_context_reuse_tests.rs"]
mod reuse_tests;
