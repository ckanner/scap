//! Bounded history format foundations. These values are not authority or pins.
//! No HEAD11 admission or history mutation API is enabled by this module.

use serde::{Deserialize, Deserializer, Serialize};

use crate::format::{digest, hash_valid, FormatError, Head, Scope, MAX_PAGES, PAGE_SIZE};

pub const MAX_HISTORY_BYTES: usize = 4096;
pub const MAX_TIME_SOURCE_BYTES: usize = 256;
pub const MAX_ENTRY_BYTES: usize = 1536;
pub const MAX_LEAF_BYTES: usize = 64 * 1024;
pub const MAX_BRANCH_BYTES: usize = 32 * 1024;
pub const MAX_ROOT_BYTES: usize = 32 * 1024;
pub const MAX_HISTORY_BUFFER_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_HISTORY_MEMBERS: usize = 64;

pub(crate) fn present_history<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Option<History>>, D::Error> {
    Option::<History>::deserialize(deserializer).map(Some)
}

/// HEAD11's first integration slice preserves an explicit null. Non-null history
/// stays closed until the complete COPY/GC cursor and append consumers exist.
pub(crate) fn validate_head(head: &Head) -> Result<(), FormatError> {
    if head.format == 11 {
        valid(head.history == Some(None))
    } else {
        valid(head.history.is_none())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Layout {
    pub capacity: u32,
    pub leaves: u32,
    pub branches: u32,
    pub nodes: u32,
    pub reserved_index_bytes: u64,
}

pub fn layout(capacity: u32) -> Result<Layout, FormatError> {
    valid((64..=65536).contains(&capacity) && capacity.is_power_of_two())?;
    let leaves = capacity / 32;
    let branches = leaves.div_ceil(32);
    Ok(Layout {
        capacity,
        leaves,
        branches,
        nodes: leaves + branches + 1,
        reserved_index_bytes: leaves as u64 * MAX_LEAF_BYTES as u64
            + (branches as u64 + 1) * MAX_BRANCH_BYTES as u64,
    })
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    pub capacity: u32,
    pub reserved_index_bytes: u64,
    pub max_gross_logical_bytes: u64,
}

impl Limits {
    pub fn validate(&self) -> Result<Layout, FormatError> {
        let geometry = layout(self.capacity)?;
        valid(self.reserved_index_bytes == geometry.reserved_index_bytes)?;
        valid(
            self.max_gross_logical_bytes != 0
                && self
                    .max_gross_logical_bytes
                    .is_multiple_of(PAGE_SIZE as u64)
                && self.max_gross_logical_bytes
                    <= self.capacity as u64 * MAX_PAGES as u64 * PAGE_SIZE as u64,
        )?;
        Ok(geometry)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimeSource {
    pub source_digest: String,
    pub epoch: u64,
    pub profile_digest: String,
}

impl TimeSource {
    pub fn validate(&self) -> Result<(), FormatError> {
        valid(
            self.epoch != 0 && hash_valid(&self.source_digest) && hash_valid(&self.profile_digest),
        )?;
        bounded(self, MAX_TIME_SOURCE_BYTES)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimeSample {
    pub source_digest: String,
    pub epoch: u64,
    pub token: String,
    pub lower_ns: u64,
    pub upper_ns: u64,
}

impl TimeSample {
    pub fn validate(&self) -> Result<(), FormatError> {
        valid(
            self.epoch != 0
                && hash_valid(&self.source_digest)
                && hash_valid(&self.token)
                && self.lower_ns <= self.upper_ns,
        )
    }

    pub fn matches(&self, source: &TimeSource) -> bool {
        self.source_digest == source.source_digest && self.epoch == source.epoch
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Publication {
    pub first_sequence: u64,
    pub last_sequence: u64,
    pub head_serial: u64,
    pub members_digest: String,
}

impl Publication {
    pub fn validate(&self) -> Result<(), FormatError> {
        valid(
            self.first_sequence <= self.last_sequence
                && self.last_sequence - self.first_sequence < MAX_HISTORY_MEMBERS as u64
                && self.last_sequence < self.head_serial
                && hash_valid(&self.members_digest),
        )
    }

    pub fn digest(&self, scope: &Scope, epoch: u64) -> Result<String, FormatError> {
        scope.validate()?;
        valid(epoch != 0)?;
        self.validate()?;
        tagged(b"SCAPHISTORYPUBLICATION1\0", &(scope, epoch, self))
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Provenance {
    Anchor {
        head_serial: u64,
        head_hash: String,
    },
    Commit {
        request_digest: String,
        receipt_digest: String,
    },
}

impl Provenance {
    fn validate(&self) -> Result<(), FormatError> {
        match self {
            Self::Anchor {
                head_serial,
                head_hash,
            } => valid(*head_serial != 0 && hash_valid(head_hash)),
            Self::Commit {
                request_digest,
                receipt_digest,
            } => valid(hash_valid(request_digest) && hash_valid(receipt_digest)),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AcceptedPublication {
    pub head_serial: u64,
    pub head_hash: String,
    pub etag_digest: String,
    pub index_root: String,
    pub publication_digest: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TimeEvidence {
    Member {},
    Unavailable {},
    Open {
        before: TimeSample,
    },
    Sealed {
        before: TimeSample,
        after: TimeSample,
        accepted: AcceptedPublication,
    },
}

impl TimeEvidence {
    fn validate(
        &self,
        scope: &Scope,
        epoch: u64,
        publication: &Publication,
        tail: bool,
    ) -> Result<(), FormatError> {
        valid(tail != matches!(self, Self::Member {}))?;
        match self {
            Self::Member {} | Self::Unavailable {} => Ok(()),
            Self::Open { before } => before.validate(),
            Self::Sealed {
                before,
                after,
                accepted,
            } => {
                before.validate()?;
                after.validate()?;
                valid(
                    before.source_digest == after.source_digest
                        && before.epoch == after.epoch
                        && before.lower_ns <= after.upper_ns,
                )?;
                valid(
                    accepted.head_serial >= publication.head_serial
                        && hash_valid(&accepted.head_hash)
                        && hash_valid(&accepted.etag_digest)
                        && hash_valid(&accepted.index_root)
                        && accepted.publication_digest == publication.digest(scope, epoch)?,
                )
            }
        }
    }

    pub fn source_matches(&self, source: Option<&TimeSource>) -> bool {
        match self {
            Self::Open { before } | Self::Sealed { before, .. } => {
                source.is_some_and(|source| before.matches(source))
            }
            Self::Member {} | Self::Unavailable {} => true,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryEntry {
    pub sequence: u64,
    pub data_root: String,
    pub page_count: u32,
    pub source_revision: u64,
    pub provenance: Provenance,
    pub publication: Publication,
    pub time: TimeEvidence,
}

impl HistoryEntry {
    fn member_valid(&self) -> Result<(), FormatError> {
        valid(
            self.sequence < self.source_revision
                && hash_valid(&self.data_root)
                && self.page_count <= MAX_PAGES,
        )?;
        self.provenance.validate()
    }

    pub fn validate(&self, scope: &Scope, epoch: u64) -> Result<(), FormatError> {
        scope.validate()?;
        valid(epoch != 0)?;
        self.member_valid()?;
        self.publication.validate()?;
        let p = &self.publication;
        valid(p.first_sequence <= self.sequence && self.sequence <= p.last_sequence)?;
        valid(
            self.source_revision
                .checked_add(p.last_sequence - self.sequence)
                .is_some_and(|last| last <= p.head_serial),
        )?;
        if let Provenance::Anchor { head_serial, .. } = &self.provenance {
            valid(
                p.first_sequence == self.sequence
                    && p.last_sequence == self.sequence
                    && head_serial.checked_add(1) == Some(p.head_serial)
                    && self.source_revision <= *head_serial
                    && p.head_serial == epoch,
            )?;
        } else {
            valid(self.sequence != 0 && p.head_serial > epoch)?;
        }
        self.time
            .validate(scope, epoch, p, self.sequence == p.last_sequence)?;
        bounded(self, MAX_ENTRY_BYTES)
    }
}

/// Does not include the publication hash or time evidence: no circular digest.
pub fn members_digest(entries: &[HistoryEntry]) -> Result<String, FormatError> {
    valid(!entries.is_empty() && entries.len() <= MAX_HISTORY_MEMBERS)?;
    let mut previous: Option<&HistoryEntry> = None;
    let mut members = Vec::with_capacity(entries.len());
    for entry in entries {
        entry.member_valid()?;
        if let Some(last) = previous {
            valid(
                last.sequence.checked_add(1) == Some(entry.sequence)
                    && last.source_revision.checked_add(1) == Some(entry.source_revision),
            )?;
        }
        if matches!(entry.provenance, Provenance::Anchor { .. }) {
            valid(entries.len() == 1)?;
        }
        members.push((
            entry.sequence,
            &entry.data_root,
            entry.page_count,
            entry.source_revision,
            &entry.provenance,
        ));
        previous = Some(entry);
    }
    tagged(b"SCAPHISTORYMEMBERS1\0", &members)
}

pub fn policy_digest(
    scope: &Scope,
    limits: &Limits,
    source: Option<&TimeSource>,
) -> Result<String, FormatError> {
    scope.validate()?;
    limits.validate()?;
    if let Some(source) = source {
        source.validate()?;
    }
    tagged(b"SCAPHISTORYPOLICY1\0", &(scope, limits, source))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HistoryPhase {
    Active,
    Sealed,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimeCoverage {
    pub open_publications: u32,
    pub sealed_publications: u32,
    pub unavailable_publications: u32,
}

impl TimeCoverage {
    pub fn publications(&self) -> Result<u32, FormatError> {
        self.open_publications
            .checked_add(self.sealed_publications)
            .and_then(|count| count.checked_add(self.unavailable_publications))
            .ok_or(FormatError::Invalid)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct History {
    pub version: u32,
    pub epoch: u64,
    pub policy_digest: String,
    pub limits: Limits,
    pub first_sequence: u64,
    pub last_sequence: u64,
    pub first_publication: Publication,
    pub last_publication: Publication,
    pub index_root: String,
    pub entries: u32,
    pub encoded_bytes: u64,
    pub gross_logical_bytes: u64,
    #[serde(deserialize_with = "required_option")]
    pub time_source: Option<TimeSource>,
    pub time_coverage: TimeCoverage,
    pub phase: HistoryPhase,
}

impl History {
    pub fn validate(&self, scope: &Scope, serial: u64, sequence: u64) -> Result<(), FormatError> {
        valid(self.version == 1 && self.epoch != 0 && self.epoch <= serial)?;
        self.limits.validate()?;
        valid(
            self.policy_digest == policy_digest(scope, &self.limits, self.time_source.as_ref())?,
        )?;
        self.first_publication.validate()?;
        self.last_publication.validate()?;
        valid(self.first_sequence <= self.last_sequence && self.last_sequence <= sequence)?;
        valid(
            self.entries != 0
                && self.entries <= self.limits.capacity
                && self.last_sequence - self.first_sequence == self.entries as u64 - 1,
        )?;
        let first = &self.first_publication;
        let last = &self.last_publication;
        valid(
            first.first_sequence == self.first_sequence
                && last.last_sequence == self.last_sequence
                && first.last_sequence <= self.last_sequence
                && last.first_sequence >= self.first_sequence
                && self.epoch <= first.head_serial
                && first.head_serial <= last.head_serial
                && last.head_serial <= serial,
        )?;
        if first.head_serial == last.head_serial {
            valid(first == last)?;
        } else {
            valid(first.last_sequence < last.first_sequence)?;
        }
        valid(
            hash_valid(&self.index_root)
                && self.encoded_bytes != 0
                && self.encoded_bytes <= self.limits.reserved_index_bytes
                && self.gross_logical_bytes <= self.limits.max_gross_logical_bytes
                && self.gross_logical_bytes.is_multiple_of(PAGE_SIZE as u64),
        )?;
        let publications = self.time_coverage.publications()?;
        valid(
            publications != 0
                && publications <= self.entries
                && self.entries as u64 <= publications as u64 * MAX_HISTORY_MEMBERS as u64,
        )?;
        if self.time_source.is_none() {
            valid(
                self.time_coverage.open_publications == 0
                    && self.time_coverage.sealed_publications == 0,
            )?;
        }
        if self.phase == HistoryPhase::Active {
            valid(self.last_sequence == sequence)?;
        }
        bounded(self, MAX_HISTORY_BYTES)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Summary {
    pub count: u32,
    pub min_sequence: u64,
    pub max_sequence: u64,
    pub gross_bytes: u64,
    pub encoded_bytes: u64,
    pub nodes: u32,
    pub publications: u32,
    pub open_publications: u32,
    pub unavailable_publications: u32,
    #[serde(deserialize_with = "required_option")]
    pub minimum_upper_ns: Option<u64>,
    #[serde(deserialize_with = "required_option")]
    pub maximum_lower_ns: Option<u64>,
}

impl Summary {
    pub fn validate(
        &self,
        capacity: u32,
        maximum_count: u32,
        maximum_nodes: u32,
        maximum_bytes: u64,
    ) -> Result<(), FormatError> {
        layout(capacity)?;
        valid(
            self.count != 0
                && self.count <= maximum_count
                && maximum_count <= capacity
                && self.min_sequence <= self.max_sequence
                && self.max_sequence - self.min_sequence < capacity as u64,
        )?;
        valid(self.count as u64 <= self.max_sequence - self.min_sequence + 1)?;
        valid(
            self.nodes != 0
                && self.nodes <= maximum_nodes
                && self.encoded_bytes != 0
                && self.encoded_bytes <= maximum_bytes
                && self.gross_bytes <= self.count as u64 * MAX_PAGES as u64 * PAGE_SIZE as u64
                && self.gross_bytes.is_multiple_of(PAGE_SIZE as u64),
        )?;
        valid(self.publications <= self.count && self.open_publications <= self.publications)?;
        valid(self.unavailable_publications <= self.publications - self.open_publications)?;
        let sealed = self.publications - self.open_publications - self.unavailable_publications;
        valid(
            (sealed != 0) == self.minimum_upper_ns.is_some()
                && (sealed != 0 || self.open_publications != 0) == self.maximum_lower_ns.is_some(),
        )
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Child {
    pub coordinate: u32,
    pub hash: String,
    pub summary: Summary,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "node", rename_all = "snake_case", deny_unknown_fields)]
pub enum HistoryIndex {
    Leaf {
        version: u32,
        epoch: u64,
        capacity: u32,
        coordinate: u32,
        entries: Vec<HistoryEntry>,
    },
    Branch {
        version: u32,
        epoch: u64,
        capacity: u32,
        coordinate: u32,
        children: Vec<Child>,
    },
    Root {
        version: u32,
        epoch: u64,
        capacity: u32,
        coordinate: u32,
        children: Vec<Child>,
    },
}

impl HistoryIndex {
    pub(crate) fn maximum_frame_bytes(&self) -> usize {
        match self {
            Self::Leaf { .. } => MAX_LEAF_BYTES,
            Self::Branch { .. } => MAX_BRANCH_BYTES,
            Self::Root { .. } => MAX_ROOT_BYTES,
        }
    }

    pub fn identity(&self) -> (u32, u64, u32, u32, u8) {
        match self {
            Self::Leaf {
                version,
                epoch,
                capacity,
                coordinate,
                ..
            } => (*version, *epoch, *capacity, *coordinate, 0),
            Self::Branch {
                version,
                epoch,
                capacity,
                coordinate,
                ..
            } => (*version, *epoch, *capacity, *coordinate, 1),
            Self::Root {
                version,
                epoch,
                capacity,
                coordinate,
                ..
            } => (*version, *epoch, *capacity, *coordinate, 2),
        }
    }

    /// Includes the existing SCAPOBJ2 frame and full envelope, not just entries.
    pub fn frame_bytes(&self, scope: &Scope) -> Result<usize, FormatError> {
        #[derive(Serialize)]
        struct Payload<'a> {
            kind: &'static str,
            value: &'a HistoryIndex,
        }
        #[derive(Serialize)]
        struct Envelope<'a> {
            format: u32,
            scope: &'a Scope,
            payload: Payload<'a>,
        }
        let raw = serde_json::to_vec(&Envelope {
            format: 2,
            scope,
            payload: Payload {
                kind: "history_index",
                value: self,
            },
        })
        .map_err(|_| FormatError::Invalid)?;
        raw.len().checked_add(20).ok_or(FormatError::Limit)
    }

    pub fn validate(&self, scope: &Scope) -> Result<(), FormatError> {
        scope.validate()?;
        let (version, epoch, capacity, coordinate, level) = self.identity();
        let geometry = layout(capacity)?;
        valid(version == 1 && epoch != 0)?;
        let limit = self.maximum_frame_bytes();
        valid(self.frame_bytes(scope)? <= limit)?;
        match self {
            Self::Leaf { entries, .. } => {
                valid(coordinate < geometry.leaves && !entries.is_empty() && entries.len() <= 32)?;
                let mut previous = None;
                for entry in entries {
                    entry.validate(scope, epoch)?;
                    let slot = (entry.sequence & (capacity as u64 - 1)) as u32;
                    valid(slot >> 5 == coordinate && previous.is_none_or(|old| old < (slot & 31)))?;
                    previous = Some(slot & 31);
                }
            }
            Self::Branch { children, .. } | Self::Root { children, .. } => {
                let root = level == 2;
                valid(if root {
                    coordinate == 0
                } else {
                    coordinate < geometry.branches
                })?;
                let child_count = if root { geometry.branches } else { 32 };
                valid(!children.is_empty() && children.len() <= child_count as usize)?;
                let mut previous = None;
                for child in children {
                    valid(
                        hash_valid(&child.hash)
                            && previous.is_none_or(|old| old < child.coordinate),
                    )?;
                    if root {
                        valid(child.coordinate < geometry.branches)?;
                        let leaves = geometry.leaves.min(32);
                        child.summary.validate(
                            capacity,
                            capacity.min(1024),
                            leaves + 1,
                            leaves as u64 * MAX_LEAF_BYTES as u64 + MAX_BRANCH_BYTES as u64,
                        )?;
                        valid(
                            child.summary.nodes >= 2
                                && child.summary.nodes <= child.summary.count + 1,
                        )?;
                        valid(
                            ((child.summary.min_sequence & (capacity as u64 - 1)) >> 10)
                                == child.coordinate as u64
                                && ((child.summary.max_sequence & (capacity as u64 - 1)) >> 10)
                                    == child.coordinate as u64,
                        )?;
                    } else {
                        valid(
                            child.coordinate < geometry.leaves
                                && child.coordinate >> 5 == coordinate,
                        )?;
                        child
                            .summary
                            .validate(capacity, 32, 1, MAX_LEAF_BYTES as u64)?;
                        valid(
                            ((child.summary.min_sequence & (capacity as u64 - 1)) >> 5)
                                == child.coordinate as u64
                                && ((child.summary.max_sequence & (capacity as u64 - 1)) >> 5)
                                    == child.coordinate as u64,
                        )?;
                    }
                    previous = Some(child.coordinate);
                }
            }
        }
        Ok(())
    }
}

fn required_option<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    Option::<T>::deserialize(deserializer)
}

fn valid(ok: bool) -> Result<(), FormatError> {
    if ok {
        Ok(())
    } else {
        Err(FormatError::Invalid)
    }
}

fn bounded<T: Serialize>(value: &T, maximum: usize) -> Result<(), FormatError> {
    let bytes = serde_json::to_vec(value).map_err(|_| FormatError::Invalid)?;
    if bytes.len() <= maximum {
        Ok(())
    } else {
        Err(FormatError::Limit)
    }
}

fn tagged<T: Serialize>(domain: &[u8], value: &T) -> Result<String, FormatError> {
    let mut bytes = domain.to_vec();
    bytes.extend(serde_json::to_vec(value).map_err(|_| FormatError::Invalid)?);
    Ok(digest(&bytes))
}

#[cfg(test)]
#[path = "history_tests.rs"]
mod tests;
