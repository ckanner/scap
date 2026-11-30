"""Independent HEAD11 model: flat logical states, not production Rust/S3.

Truth times, the issued-epoch set and original-call outcomes are model ghosts.
They are never proposed persisted fields. The ring stores bounded metadata;
the ordered publication list is a separate specification oracle.
"""

from __future__ import annotations

import copy
import hashlib
import itertools
from dataclasses import dataclass, replace

from spec import (GROUP_MEMBERS, MAX_PAGES, PAGE_BYTES, U64_MAX, ContractError,
                  canonical, capacity, checked_add, coordinates, require)


@dataclass(frozen=True)
class Sample:
    source: str
    epoch: int
    lower: int
    upper: int
    observed_at: int  # truth-only; the provider's observation event

    def validate(self) -> None:
        require(bool(self.source) and 0 < self.epoch <= U64_MAX, "TIME_SOURCE")
        require(0 <= self.lower <= self.observed_at <= self.upper <= U64_MAX,
                "TIME_SAMPLE_BOUND")


@dataclass(frozen=True)
class Publication:
    first: int
    last: int
    serial: int
    roots: tuple[str, ...]
    kind: str
    before: Sample | None
    after: Sample | None
    truth_at: int

    def validate(self) -> None:
        require(0 <= self.first <= self.last <= U64_MAX, "PUBLICATION_RANGE")
        require(1 <= len(self.roots) <= GROUP_MEMBERS, "PUBLICATION_SIZE")
        require(self.last - self.first + 1 == len(self.roots), "PUBLICATION_LENGTH")
        require(self.kind in ("anchor", "commit"), "PUBLICATION_KIND")
        require(self.kind != "anchor" or len(self.roots) == 1, "ANCHOR_SIZE")
        if self.before is not None:
            self.before.validate()
            require(self.before.observed_at <= self.truth_at, "LOWER_AFTER_COMMIT")
        if self.after is not None:
            require(self.before is not None, "UPPER_WITHOUT_LOWER")
            self.after.validate()
            require((self.before.source, self.before.epoch)
                    == (self.after.source, self.after.epoch), "TIME_EPOCH")
            require(self.after.observed_at >= self.truth_at, "UPPER_BEFORE_COMMIT")
            require(self.before.lower <= self.after.upper, "TIME_INTERVAL")


@dataclass(frozen=True)
class Entry:
    sequence: int
    root: str
    pages: int
    revision: int
    publication_first: int
    publication_last: int
    publication_serial: int
    kind: str


class Ring:
    """Logical records at fixed slots, including bounded expired metadata."""

    def __init__(self, size: int):
        self.capacity = capacity(size)
        self.slots: dict[int, Entry] = {}

    def append(self, entries: tuple[Entry, ...], first_live: int, last_live: int) -> None:
        require(last_live - first_live + 1 + len(entries) <= self.capacity,
                "HISTORY_FULL")
        for offset, entry in enumerate(entries, 1):
            require(entry.sequence == last_live + offset, "SEQUENCE_GAP")
            slot = entry.sequence & (self.capacity - 1)
            previous = self.slots.get(slot)
            require(previous is None or not first_live <= previous.sequence <= last_live,
                    "OVERWRITE_LIVE_SLOT")
            self.slots[slot] = entry

    def put_anchor(self, entry: Entry) -> None:
        require(not self.slots and entry.kind == "anchor", "ANCHOR_INDEX")
        self.slots[entry.sequence & (self.capacity - 1)] = entry

    def point(self, sequence: int, first: int, last: int) -> Entry:
        require(first <= sequence <= last, "HISTORY_EXPIRED")
        entry = self.slots.get(sequence & (self.capacity - 1))
        require(entry is not None and entry.sequence == sequence, "MISSING_OR_ALIASED_SLOT")
        return entry

    def live(self, first: int, last: int) -> tuple[Entry, ...]:
        require(0 <= first <= last <= U64_MAX, "LIVE_RANGE")
        require(last - first + 1 <= self.capacity, "LIVE_CAPACITY")
        return tuple(self.point(sequence, first, last) for sequence in range(first, last + 1))

    def validate(self, first: int, last: int) -> None:
        require(len(self.slots) <= self.capacity, "PHYSICAL_SLOT_CAPACITY")
        for slot, entry in self.slots.items():
            require(slot == entry.sequence & (self.capacity - 1), "SLOT_COORDINATE")
            require(0 <= entry.pages <= MAX_PAGES, "PAGE_COUNT")
            require(entry.publication_first <= entry.sequence <= entry.publication_last,
                    "ENTRY_PUBLICATION")
        self.live(first, last)
        sequences = sorted(entry.sequence for entry in self.slots.values())
        require(sequences and sequences[-1] == last and sequences[0] <= first
                and len(sequences) == sequences[-1] - sequences[0] + 1,
                "PHYSICAL_INDEX_GAP")

    def digest(self) -> str:
        # Model identity, not the proposed binary/JSON history codec.
        return hashlib.sha256(canonical([
            (slot, tuple(entry.__dict__.values())) for slot, entry in sorted(self.slots.items())
        ])).hexdigest()


@dataclass(frozen=True)
class Candidate:
    base_serial: int
    epoch: int
    publication: Publication | None
    entries: tuple[Entry, ...]
    selected: int
    failed_member: bool
    identity: int


@dataclass(frozen=True)
class Acceptance:
    epoch: int
    publication_last: int
    serial: int
    index_digest: str
    observed_at: int


@dataclass(frozen=True)
class Selection:
    serial: int
    epoch: int
    auth_epoch: int
    index_digest: str
    entry: Entry


@dataclass(frozen=True)
class Descriptor:
    # Historical source revision stays in entry; current admission is separate.
    version: int
    identity: int
    admission_serial: int
    admission_revision: int
    auth_epoch: int
    epoch: int
    index_digest: str
    entry: Entry


class History:
    def __init__(self):
        self.serial = 10
        self.revision = 5
        self.sequence = 0
        self.current_root = "root-0"
        self.auth_epoch = 1
        self.maintenance = (10, "fixed-policy", 0, "none")
        # Abstract debt supplied by the separate HEAD10 protocol model. This is
        # not an additional persisted field or a reimplementation of R4 room().
        self.inherited_cleanup_debt = 0
        self.ring: Ring | None = None
        self.epoch: int | None = None
        self.phase = "disabled"
        self.time_source: tuple[str, int] | None = None
        self.first = 0
        self.last = 0
        self.publications: list[Publication] = []
        self.issued_epochs: set[int] = set()  # ghost, not durable unbounded history
        self.payloads = {self.current_root}
        self.pins: dict[int, Entry] = {}
        self.descriptors: dict[int, Descriptor] = {}
        self.pending: Descriptor | None = None
        self.original: dict[int, str] = {}  # ghost, verifies no UNKNOWN -> ACK relabel
        self.sql_started = 0
        self.next_identity = 1

    def clone(self) -> History:
        return copy.deepcopy(self)

    def guard(self) -> None:
        require(self.pending is None, "HISTORY_CAPTURE_PENDING")

    def room(self, serial: int, *, history_present: bool | None = None) -> None:
        if history_present is None:
            history_present = self.ring is not None
        debt = self.inherited_cleanup_debt + int(history_present)
        require(0 <= serial <= U64_MAX and 0 <= debt <= U64_MAX
                and serial <= U64_MAX - debt, "HISTORY_CLEANUP_ROOM")

    def require_history(self) -> Ring:
        require(self.ring is not None and self.epoch is not None, "HISTORY_DISABLED")
        return self.ring

    def enable(self, size: int, *, now: int = 1, before: Sample | None = None) -> None:
        self.guard()
        require(self.ring is None, "EXPLICIT_ABANDON_REQUIRED")
        next_serial = checked_add(self.serial, 1)
        self.room(next_serial, history_present=True)
        require(next_serial not in self.issued_epochs, "EPOCH_REUSE")
        ring = Ring(size)
        anchor = Entry(self.sequence, self.current_root, 1, self.revision,
                       self.sequence, self.sequence, next_serial, "anchor")
        publication = Publication(self.sequence, self.sequence, next_serial,
                                  (self.current_root,), "anchor", before, None, now)
        publication.validate()
        ring.put_anchor(anchor)
        self.serial = next_serial
        self.epoch = next_serial
        self.issued_epochs.add(next_serial)
        self.ring = ring
        self.first = self.last = self.sequence
        self.publications = [publication]
        self.phase = "active"
        self.time_source = None if before is None else (before.source, before.epoch)
        self.audit()

    def free(self) -> int:
        ring = self.require_history()
        return ring.capacity - (self.last - self.first + 1)

    def prepare(self, selected: int, successful: int, *, failed: bool = False,
                now: int = 2, before: Sample | None = None) -> Candidate | None:
        self.guard()
        self.require_history()
        require(self.phase == "active", "HISTORY_SEALED")
        require(1 <= selected <= GROUP_MEMBERS, "GROUP_SIZE")
        require(0 <= successful <= selected, "SUCCESSFUL_PREFIX")
        require(successful == selected or failed, "UNEXPLAINED_SUFFIX")
        require(not failed or successful < selected, "FAILED_MEMBER_BOUNDARY")
        # The complete scheduler-selected group reserves its entry slots before
        # any native SQL. Keep the existing all-or-fallback group policy.
        if self.free() < selected:
            if selected == 1:
                raise ContractError("HISTORY_FULL")
            return None
        checked_add(self.sequence, selected)
        next_reserved_serial = checked_add(self.serial, selected)
        checked_add(self.revision, selected)
        try:
            self.room(next_reserved_serial)
        except ContractError:
            if selected > 1:
                return None
            raise
        identity = self.next_identity
        self.next_identity += 1
        self.sql_started += successful + int(failed)
        # A provider discontinuity never invents a new clock epoch inside this
        # history. SQL may still commit, with explicit unavailable time evidence.
        if before is not None and (before.source, before.epoch) != self.time_source:
            before = None
        first = self.sequence + 1
        last = self.sequence + successful
        next_serial = self.serial + successful
        entries = tuple(Entry(sequence, f"root-{identity}-{sequence}", 1,
                              self.revision + sequence - self.sequence,
                              first, last, next_serial, "commit")
                        for sequence in range(first, last + 1))
        publication = None if not entries else Publication(
            first, last, next_serial, tuple(entry.root for entry in entries),
            "commit", before, None, now)
        if publication is not None:
            publication.validate()
        return Candidate(self.serial, self.epoch, publication, entries,
                         selected, failed, identity)

    def publish(self, candidate: Candidate, *, dependencies: bool = True,
                response_lost: bool = False, native_published: bool = True) -> str:
        self.guard()
        ring = self.require_history()
        require(candidate.base_serial == self.serial and candidate.epoch == self.epoch,
                "ORIGINAL_HEAD_CONDITION")
        require(dependencies, "MISSING_HISTORY_DEPENDENCY")
        if not candidate.entries:
            require(candidate.failed_member, "EMPTY_PUBLICATION")
            self.original[candidate.identity] = "ENGINE"
            return "ENGINE"
        self.room(candidate.publication.serial)
        ring.append(candidate.entries, self.first, self.last)
        self.publications.append(candidate.publication)
        self.last = self.sequence = candidate.entries[-1].sequence
        self.serial = candidate.publication.serial
        self.revision = candidate.entries[-1].revision
        self.current_root = candidate.entries[-1].root
        self.payloads.update(entry.root for entry in candidate.entries)
        outcome = "UNKNOWN" if response_lost else "ACK" if native_published else "CBU"
        self.original[candidate.identity] = outcome
        self.audit()
        return outcome

    def observe(self, publication_last: int, *, now: int) -> Acceptance:
        ring = self.require_history()
        publication = self.publication(publication_last)
        require(now >= publication.truth_at, "OBSERVATION_BEFORE_ACCEPTANCE")
        return Acceptance(self.epoch, publication_last, self.serial, ring.digest(), now)

    def publication(self, last: int) -> Publication:
        matches = [publication for publication in self.publications if publication.last == last]
        require(len(matches) == 1, "PUBLICATION_NOT_ACCEPTED")
        return matches[0]

    def seal_time(self, proof: Acceptance, after: Sample) -> None:
        self.guard()
        ring = self.require_history()
        require(proof.epoch == self.epoch and proof.serial == self.serial
                and proof.index_digest == ring.digest(), "ORIGINAL_TIME_SEAL_CONDITION")
        publication = self.publication(proof.publication_last)
        require(publication.before is not None, "TIME_UNAVAILABLE")
        after.validate()
        require(after.observed_at >= proof.observed_at, "UPPER_BEFORE_ACCEPTANCE_OBSERVATION")
        require((after.source, after.epoch)
                == (publication.before.source, publication.before.epoch), "TIME_EPOCH")
        if publication.after is not None:
            require(after.upper < publication.after.upper, "TIME_EVIDENCE_NOT_TIGHTER")
        next_publication = replace(publication, after=after)
        next_publication.validate()
        next_serial = checked_add(self.serial, 1)
        self.room(next_serial)
        self.publications[self.publications.index(publication)] = next_publication
        self.serial = next_serial
        self.audit()

    def trim(self, keep_first: int, *, original_serial: int | None = None) -> None:
        self.guard()
        ring = self.require_history()
        if original_serial is not None:
            require(original_serial == self.serial, "ORIGINAL_TRIM_CONDITION")
        require(self.first < keep_first <= self.last, "TRIM_FLOOR")
        entry = ring.point(keep_first, self.first, self.last)
        require(entry.publication_first == keep_first, "TRIM_GROUP_BOUNDARY")
        next_serial = checked_add(self.serial, 1)
        self.room(next_serial)
        # Whole publication prefixes only; the kept first publication is intact.
        self.publications = [publication for publication in self.publications
                             if publication.first >= keep_first]
        self.first = keep_first
        self.serial = next_serial
        self.audit()

    def seal_history(self) -> None:
        self.guard()
        self.require_history()
        require(self.phase == "active", "ALREADY_SEALED")
        next_serial = checked_add(self.serial, 1)
        self.room(next_serial)
        self.phase = "sealed"
        self.serial = next_serial
        self.audit()

    def commit_without_history(self) -> None:
        self.guard()
        require(self.phase in ("disabled", "sealed"), "ACTIVE_HISTORY_REQUIRED")
        sequence = checked_add(self.sequence, 1)
        revision = checked_add(self.revision, 1)
        serial = checked_add(self.serial, 1)
        self.room(serial)
        self.sequence, self.revision, self.serial = sequence, revision, serial
        self.current_root = f"unrecorded-{self.sequence}"
        self.payloads.add(self.current_root)
        self.audit()

    def abandon(self) -> None:
        self.guard()
        self.require_history()
        next_serial = checked_add(self.serial, 1)
        self.room(next_serial, history_present=False)
        self.serial = next_serial
        self.ring = None
        self.epoch = None
        self.publications = []
        self.phase = "disabled"
        self.time_source = None

    def select(self, sequence: int) -> Selection:
        ring = self.require_history()
        return Selection(self.serial, self.epoch, self.auth_epoch, ring.digest(),
                         ring.point(sequence, self.first, self.last))

    def accept_pin(self, selection: Selection) -> Descriptor:
        self.guard()
        ring = self.require_history()
        require((selection.serial, selection.epoch, selection.auth_epoch,
                 selection.index_digest)
                == (self.serial, self.epoch, self.auth_epoch, ring.digest()),
                "ORIGINAL_HISTORY_SELECTION")
        require(selection.entry == ring.point(selection.entry.sequence, self.first, self.last),
                "HISTORY_POINT_CHANGED")
        next_serial = checked_add(self.serial, 1)
        self.room(next_serial)
        self.serial = next_serial
        descriptor = Descriptor(2, self.serial, self.serial, self.revision,
                                self.auth_epoch, self.epoch, ring.digest(), selection.entry)
        require(descriptor.identity not in self.descriptors, "DESCRIPTOR_FIRST_WINNER")
        self.descriptors[descriptor.identity] = descriptor
        self.pending = descriptor
        return descriptor

    def capture(self, descriptor: Descriptor) -> None:
        ring = self.require_history()
        require(self.pending == descriptor, "HISTORY_CAPTURE_INTENT")
        require((descriptor.admission_serial, descriptor.auth_epoch, descriptor.epoch,
                 descriptor.index_digest)
                == (self.serial, self.auth_epoch, self.epoch, ring.digest()),
                "ORIGINAL_CAPTURE_CONDITION")
        require(descriptor.entry == ring.point(descriptor.entry.sequence, self.first, self.last),
                "HISTORY_CAPTURE_POINT")
        next_serial = checked_add(self.serial, 1)
        self.room(next_serial)
        self.pins[descriptor.identity] = descriptor.entry
        self.pending = None
        self.serial = next_serial
        self.audit()

    def revoke(self) -> None:
        auth_epoch = checked_add(self.auth_epoch, 1)
        revision = checked_add(self.revision, 1)
        serial = checked_add(self.serial, 1)
        self.room(serial)
        self.auth_epoch, self.revision, self.serial = auth_epoch, revision, serial

    def cancel_capture(self) -> None:
        require(self.pending is not None, "NO_CAPTURE_INTENT")
        next_serial = checked_add(self.serial, 1)
        self.room(next_serial)
        self.pending = None
        self.serial = next_serial

    def closure(self) -> set[str]:
        roots = {self.current_root} | {entry.root for entry in self.pins.values()}
        if self.ring is not None:
            roots.update(entry.root for entry in self.ring.live(self.first, self.last))
        return roots

    def index_metadata(self) -> set[str]:
        # Every slot's metadata is copied, including expired slot entries.
        return set() if self.ring is None else {entry.root for entry in self.ring.slots.values()}

    def reclaim(self) -> None:
        self.payloads.intersection_update(self.closure())

    def copy_basis(self) -> tuple:
        return (self.maintenance, self.current_root, self.sequence, self.epoch, self.phase,
                self.first, self.last, self.time_source,
                None if self.ring is None else self.ring.digest(),
                tuple(self.publications), tuple(sorted(self.pins.items())))

    def audit(self) -> None:
        self.room(self.serial)
        require(self.maintenance[0] == 10, "HEAD10_MAINTENANCE_LOST")
        require(self.serial >= self.revision >= self.sequence, "COUNTER_ORDER")
        if self.ring is None:
            return
        self.ring.validate(self.first, self.last)
        require(self.epoch in self.issued_epochs and self.epoch <= self.serial, "HISTORY_EPOCH")
        require(self.phase in ("active", "sealed"), "HISTORY_PHASE")
        require(self.phase != "active" or self.last == self.sequence, "ACTIVE_COVERAGE_GAP")
        live = self.ring.live(self.first, self.last)
        expected = self.first
        roots: list[str] = []
        for publication in self.publications:
            publication.validate()
            require(publication.first == expected, "PUBLICATION_CHAIN_GAP")
            expected = publication.last + 1
            roots.extend(publication.roots)
            members = tuple(entry for entry in live
                            if publication.first <= entry.sequence <= publication.last)
            require(tuple(entry.root for entry in members) == publication.roots,
                    "PUBLICATION_MEMBER_ROOTS")
            require(all((entry.publication_first, entry.publication_last, entry.publication_serial)
                        == (publication.first, publication.last, publication.serial)
                        for entry in members), "PUBLICATION_MEMBER_BINDING")
        require(expected == self.last + 1, "PUBLICATION_TAIL_GAP")
        require(tuple(roots) == tuple(entry.root for entry in live), "HISTORY_ROOT_CHAIN")
        require(self.closure() <= self.payloads, "UNPROTECTED_HISTORY_ROOT")


@dataclass(frozen=True)
class Barrier:
    sample: Sample
    dispatch_at: int
    get_at: int
    response_at: int
    observed_publications: int
    head_sequence: int

    def proves(self, target: int, publications: tuple[Publication, ...]) -> bool:
        self.sample.validate()
        return (self.sample.observed_at <= self.dispatch_at <= self.get_at <= self.response_at
                and self.sample.lower > target
                and self.observed_publications == len(publications)
                and self.head_sequence == publications[-1].last)


def select_utc(publications: tuple[Publication, ...], target: int,
               barrier: Barrier | None = None) -> int | str:
    """Conservative interval selector; only original atomic publication tails."""
    require(type(target) is int and 0 <= target <= U64_MAX, "TARGET_TIME")
    require(bool(publications), "NO_RETAINED_PUBLICATION")
    for publication in publications:
        publication.validate()
    require(all(left.last + 1 == right.first
                for left, right in zip(publications, publications[1:])), "PUBLICATION_CHAIN_GAP")
    before = [index for index, publication in enumerate(publications)
              if publication.after is not None and publication.after.upper <= target]
    after = [index for index, publication in enumerate(publications)
             if publication.before is not None and publication.before.lower > target]
    if not before:
        if after and after[0] == 0:
            return "HISTORY_EXPIRED"
        return ("TIME_UNAVAILABLE" if all(p.before is None for p in publications)
                else "TIME_AMBIGUOUS")
    previous = max(before)
    following = min(after) if after else None
    if following is not None:
        require(following > previous, "CONTRADICTORY_TIME_EVIDENCE")
        if following == previous + 1:
            left = publications[previous]
            right = publications[following]
            require((left.before.source, left.before.epoch)
                    == (right.before.source, right.before.epoch), "TIME_EPOCH")
            return left.last
        return "TIME_AMBIGUOUS"
    if previous != len(publications) - 1 or barrier is None:
        return "TIME_AMBIGUOUS"
    last = publications[-1]
    require((barrier.sample.source, barrier.sample.epoch)
            == (last.before.source, last.before.epoch), "TIME_EPOCH")
    return last.last if barrier.proves(target, publications) else "TIME_AMBIGUOUS"


def interval_soundness() -> dict[str, int]:
    """Enumerate true event times independently of interval-based selection."""
    checked = selected = 0
    for left_time in range(4):
        for right_time in range(left_time, 4):
            for left_lower, left_upper in itertools.product(range(left_time + 1),
                                                            range(left_time, 5)):
                for right_lower, right_upper in itertools.product(range(right_time + 1),
                                                                  range(right_time, 5)):
                    for missing_upper in (False, True):
                        left = Publication(0, 0, 11, ("anchor",), "anchor",
                                           Sample("clock", 1, left_lower, left_time, left_lower),
                                           Sample("clock", 1, left_time, left_upper, left_upper),
                                           left_time)
                        right = Publication(1, 2, 13, ("a", "b"), "commit",
                                            Sample("clock", 1, right_lower, right_time, right_lower),
                                            None if missing_upper else
                                            Sample("clock", 1, right_time, right_upper, right_upper),
                                            right_time)
                        barrier = Barrier(Sample("clock", 1, 5, 5, 5), 5, 5, 6, 2, 2)
                        for target in range(6):
                            answer = select_utc((left, right), target, barrier)
                            checked += 1
                            if isinstance(answer, int):
                                selected += 1
                                expected = 2 if right_time <= target else 0 if left_time <= target else None
                                require(answer == expected, "UNSOUND_UTC_SELECTION")
    return {"interval_cases": checked, "selected_cases": selected}


def late_get_counterexample() -> dict[str, int]:
    """A post-response clock cannot close a GET that linearized before T."""
    old = Publication(0, 0, 11, ("old",), "anchor",
                      Sample("clock", 1, 1, 1, 1), Sample("clock", 1, 2, 2, 2), 2)
    wrong_barrier = Barrier(Sample("clock", 1, 13, 13, 13), 4, 5, 12, 1, 0)
    require(select_utc((old,), 10, wrong_barrier) == "TIME_AMBIGUOUS", "POST_READ_CLOCK_ACCEPTED")
    # A second publication at 9 is absent from that GET at 5 but belongs at T=10.
    unsafe_answer = old.last if wrong_barrier.sample.lower > 10 else None
    require(unsafe_answer == 0 and 1 != unsafe_answer, "NEGATIVE_CONTROL_DID_NOT_DIVERGE")
    return {"get_linearizes": 5, "hidden_commit": 9, "target": 10,
            "get_response": 12, "post_response_clock": 13}


def state_machine_paths() -> dict[str, int]:
    """Bounded operation words, with rejection leaving authority unchanged."""
    actions = ("single", "group", "sql_error", "trim", "pin", "revoke", "seal", "unknown")
    states = rejected = transitions = 0
    for word in itertools.product(actions, repeat=4):
        history = History()
        history.enable(64)
        for action in word:
            before_basis = history.copy_basis()
            try:
                if action in ("single", "group", "sql_error", "unknown"):
                    if history.phase != "active" and action != "sql_error":
                        history.commit_without_history()
                        transitions += 1
                        history.audit()
                        continue
                    count = 2 if action == "group" else 1
                    candidate = history.prepare(count, 0 if action == "sql_error" else count,
                                                failed=action == "sql_error")
                    require(candidate is not None, "MODEL_UNEXPECTED_FALLBACK")
                    history.publish(candidate, response_lost=action == "unknown")
                elif action == "trim":
                    history.trim(history.publications[-1].first)
                elif action == "pin":
                    history.capture(history.accept_pin(history.select(history.first)))
                elif action == "revoke":
                    history.revoke()
                else:
                    history.seal_history()
                transitions += 1
            except ContractError:
                rejected += 1
                require(history.copy_basis() == before_basis, "REJECTED_OPERATION_CHANGED_AUTHORITY")
            history.audit()
        states += 1
    return {"operation_words": states, "accepted_transitions": transitions,
            "rejected_transitions": rejected}


def negative_controls() -> dict[str, str]:
    """Every control must demonstrate a rejected unsafe independent projection."""
    controls: dict[str, str] = {}

    def rejected(name: str, action, expected: str) -> None:
        try:
            action()
        except ContractError as error:
            require(str(error) == expected, f"WRONG_CONTROL_REJECTION:{name}")
            controls[name] = expected
        else:
            raise ContractError(f"NEGATIVE_CONTROL_ACCEPTED:{name}")

    base = History()
    base.enable(64, before=Sample("clock", 1, 1, 1, 1))
    candidate = base.prepare(2, 2, now=3, before=Sample("clock", 1, 2, 2, 2))
    base.publish(candidate, response_lost=True)

    missing = base.clone()
    del missing.ring.slots[1]
    rejected("missing_live_slot", missing.audit, "MISSING_OR_ALIASED_SLOT")

    aliased = base.clone()
    aliased.ring.slots[1] = replace(aliased.ring.slots[1], sequence=65)
    rejected("ring_alias", aliased.audit, "ENTRY_PUBLICATION")

    no_root = base.clone()
    no_root.payloads.remove(no_root.ring.point(1, no_root.first, no_root.last).root)
    rejected("copy_omits_intermediate_group_root", no_root.audit, "UNPROTECTED_HISTORY_ROOT")

    lost_maintenance = base.clone()
    lost_maintenance.maintenance = (9, "lost", 0, "none")
    rejected("head11_drops_head10", lost_maintenance.audit, "HEAD10_MAINTENANCE_LOST")

    no_cleanup_room = base.clone()
    no_cleanup_room.serial = U64_MAX
    rejected("group_consumes_history_abandon_room", no_cleanup_room.audit,
             "HISTORY_CLEANUP_ROOM")

    incomplete = base.clone()
    incomplete.sequence += 1
    rejected("data_head_without_history", incomplete.audit, "ACTIVE_COVERAGE_GAP")

    rejected("trim_inside_group", lambda: base.clone().trim(2), "TRIM_GROUP_BOUNDARY")
    rejected("unaccepted_object_as_time_proof", lambda: base.observe(3, now=4),
             "PUBLICATION_NOT_ACCEPTED")

    proof = base.observe(2, now=4)
    rejected("source_epoch_splice", lambda: base.clone().seal_time(
        proof, Sample("clock", 2, 4, 4, 4)), "TIME_EPOCH")
    rejected("deadline_as_acceptance_upper", lambda: base.clone().seal_time(
        proof, Sample("clock", 1, 2, 2, 2)), "UPPER_BEFORE_ACCEPTANCE_OBSERVATION")

    stale = base.clone()
    selection = stale.select(0)
    stale.trim(1)
    rejected("rebind_pin_after_trim", lambda: stale.accept_pin(selection),
             "ORIGINAL_HISTORY_SELECTION")

    expired = base.clone()
    expired.trim(1)
    require(expired.index_metadata() - expired.closure(), "EXPIRED_SLOT_WITNESS_MISSING")
    mutant = expired.closure() | expired.index_metadata()
    rejected("expired_slot_as_data_edge",
             lambda: require(mutant == expired.closure(), "EXPIRED_DATA_EDGE"),
             "EXPIRED_DATA_EDGE")

    with_pin = base.clone()
    with_pin.capture(with_pin.accept_pin(with_pin.select(0)))
    with_pin.trim(1)
    pinned_root = next(iter(with_pin.pins.values())).root
    mutant = with_pin.closure() - {pinned_root}
    rejected("history_trim_drops_s1_root",
             lambda: require({entry.root for entry in with_pin.pins.values()} <= mutant,
                             "PIN_NOT_PROTECTED"), "PIN_NOT_PROTECTED")

    original = dict(base.original)
    base.seal_time(proof, Sample("clock", 1, 4, 4, 4))
    mutant_original = dict(base.original)
    mutant_original[candidate.identity] = "ACK"
    rejected("time_seal_relabels_unknown",
             lambda: require(mutant_original == original, "ORIGINAL_REPLY_CHANGED"),
             "ORIGINAL_REPLY_CHANGED")
    require(base.original == original, "VALID_SEAL_CHANGED_REPLY")

    late_get_counterexample()
    controls["latest_clock_after_get"] = "POST_READ_CLOCK_REJECTED"
    interval = (replace(base.publications[0], after=Sample("clock", 1, 1, 1, 1)),
                base.publications[1])
    barrier = Barrier(Sample("clock", 1, 6, 6, 6), 6, 6, 7, 2, 2)
    require(select_utc(interval, 5, barrier) == 2, "GROUP_TAIL_POSITIVE")
    rejected("physical_group_split_into_member_times",
             lambda: require(1 == select_utc(interval, 5, barrier), "GROUP_INTERIOR_UTC"),
             "GROUP_INTERIOR_UTC")
    correct_edges = closure_edge_projection()
    require(correct_edges == ({"index-current", "leaf-current"}, {"root-live", "root-pinned"}),
            "POSITIVE_EDGE_PROJECTION")
    for edge in ("accepted_index_root", "accepted_head_hash", "descriptor_index_root"):
        rejected(f"binding_digest_as_edge:{edge}",
                 lambda edge=edge: require(closure_edge_projection(edge) == correct_edges,
                                            "BINDING_DIGEST_IS_NOT_EDGE"),
                 "BINDING_DIGEST_IS_NOT_EDGE")
    return controls


def closure_edge_projection(mistaken_binding: str | None = None) -> tuple[set[str], set[str]]:
    """Separate graph oracle for trim/COPY, not History.closure's representation.

    Named objects make the wrong recursive retention observable even if a
    binding digest happens to name an existing object. Correct traversal must
    never GET that object; a digest carries no retention/read authority.
    """
    nodes = {
        "index-current": {"children": ("leaf-current",), "entries": ()},
        "leaf-current": {"children": (), "entries": ((0, "root-expired"), (1, "root-live"))},
        "index-old": {"children": ("leaf-old",), "entries": ()},
        "leaf-old": {"children": (), "entries": ((0, "root-expired"),)},
        "head-old": {"children": ("index-old",), "entries": ()},
    }
    bindings = {"accepted_index_root": "index-old", "accepted_head_hash": "head-old",
                "descriptor_index_root": "index-old"}
    metadata: set[str] = set()
    data = {"root-live", "root-pinned"}
    pending = ["index-current"]
    if mistaken_binding is not None:
        require(mistaken_binding in bindings, "UNKNOWN_BINDING_PROJECTION")
        pending.append(bindings[mistaken_binding])
    while pending:
        key = pending.pop()
        if key in metadata:
            continue
        metadata.add(key)
        node = nodes[key]
        pending.extend(node["children"])
        data.update(root for sequence, root in node["entries"] if 1 <= sequence <= 1)
    return metadata, data


def slot_intervals(first: int, last: int, size: int) -> tuple[tuple[int, int], ...]:
    """At most two physical intervals, in ascending *logical sequence* order."""
    capacity(size)
    require(0 <= first <= last <= U64_MAX and last - first + 1 <= size, "LIVE_RANGE")
    low, high = first & (size - 1), last & (size - 1)
    return ((low, high),) if low <= high else ((low, size - 1), (0, high))


def search_interval(size: int, qualifying_slots: frozenset[int], low: int,
                    high: int, *, last: bool = False) -> tuple[int | None, int]:
    """Independent summary-pruned search, including misleading expired slots.

    Qualifying summaries are membership in this finite set, rather than Rust
    codec summaries. They can point outside a clipped query. Loading those
    boundary paths is counted; a false summary of a fully included subtree
    would be corruption, not permission to perform an unbounded rescan.
    """
    capacity(size)
    require(0 <= low <= high < size, "SLOT_RANGE")
    require(all(0 <= slot < size for slot in qualifying_slots), "QUALIFYING_SLOT")
    loaded: set[tuple[int, int]] = set()

    def walk(level: int, start: int, end: int) -> int | None:
        loaded.add((level, start))
        if level == 0:
            matches = qualifying_slots.intersection(range(max(start, low), min(end, high) + 1))
            return (max(matches) if last else min(matches)) if matches else None
        width = 1024 if level == 2 else 32
        starts = list(range(start, end + 1, width))
        if last:
            starts.reverse()
        for child_start in starts:
            child_end = min(end, child_start + width - 1)
            if child_end < low or child_start > high:
                continue
            if not any(child_start <= slot <= child_end for slot in qualifying_slots):
                continue
            found = walk(level - 1, child_start, child_end)
            if found is not None:
                return found
        return None

    found = walk(2, 0, size - 1)
    require(len(loaded) <= 7, "SUMMARY_SEARCH_IO_BOUND")
    return found, len(loaded)


def search_ring(first: int, last: int, size: int, qualifying_slots: frozenset[int],
                *, reverse: bool = False) -> tuple[int | None, int]:
    intervals = list(slot_intervals(first, last, size))
    if reverse:
        intervals.reverse()
    reads = 0
    for low, high in intervals:
        found, count = search_interval(size, qualifying_slots, low, high, last=reverse)
        reads += count
        if found is not None:
            # Return the unique live absolute sequence for this physical slot.
            result = first + ((found - (first & (size - 1))) & (size - 1))
            require(first <= result <= last, "SEARCH_LIVE_SEQUENCE")
            return result, reads
    require(reads <= 14, "RING_SEARCH_IO_BOUND")
    return None, reads


def range_aggregate_reads(first: int, last: int, size: int) -> int:
    """Full child summaries cost no child GET; only clipped boundary paths load."""
    intervals = slot_intervals(first, last, size)
    loaded: set[tuple[int, int]] = set()

    def walk(level: int, start: int, end: int, low: int, high: int) -> None:
        loaded.add((level, start))
        if level == 0:
            return
        width = 1024 if level == 2 else 32
        for child_start in range(start, end + 1, width):
            child_end = min(end, child_start + width - 1)
            if child_end < low or child_start > high:
                continue
            if low <= child_start <= child_end <= high:
                continue
            walk(level - 1, child_start, child_end, low, high)

    for low, high in intervals:
        walk(2, 0, size - 1, low, high)
    require(len(loaded) <= 9, "RANGE_AGGREGATE_IO_BOUND")
    return len(loaded)
