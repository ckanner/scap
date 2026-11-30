"""Small independent transition model, deliberately not a runtime implementation.

Authority models one CloseFull intent and its fences. Collector models opaque
roots/keys and conditional DELETE, not object codecs or Merkle traversal. Root
names and integers are finite symbols. The production invariants remain in Rust.
"""
from dataclasses import dataclass, replace


class Violation(AssertionError):
    def __init__(self, rule):
        self.rule = rule
        super().__init__(rule)


def require(value, rule):
    if not value:
        raise Violation(rule)


@dataclass(frozen=True)
class Command:
    expected_serial: int
    policy_epoch: int
    request_epoch: int
    decision: str = 'automatic'

    @property
    def identity(self):
        return self.expected_serial + 1


@dataclass(frozen=True)
class Intent:
    identity: int
    policy_epoch: int
    original_epoch: int
    decision: str

    def matches(self, original):
        return (self.identity, self.policy_epoch, self.original_epoch, self.decision) == (
            original.identity, original.policy_epoch, original.request_epoch, original.decision)


@dataclass(frozen=True)
class Receipt:
    identity: int
    outcome: str
    decision: str
    policy_epoch: int
    original_epoch: int

    def matches(self, original):
        return (self.identity, self.policy_epoch, self.original_epoch, self.decision) == (
            original.identity, original.policy_epoch, original.request_epoch, original.decision)


@dataclass(frozen=True)
class Authority:
    serial: int = 1
    revision: int = 1
    policy_epoch: int = 1
    request_epoch: int = 1
    issued_through: int = 0
    pending: Intent | None = None
    last: Receipt | None = None
    # The following tuples belong to the independent oracle, not to HEAD.
    accepted: tuple[int, ...] = ()
    effects: tuple[int, ...] = ()
    cancelled: tuple[int, ...] = ()

    def command(self):
        return Command(self.serial, self.policy_epoch, self.request_epoch)

    def check(self):
        require(0 <= self.issued_through <= self.serial, 'issued-watermark-regressed')
        require(len(set(self.accepted)) == len(self.accepted), 'intent-identity-reused')
        require(len(set(self.effects)) == len(self.effects), 'effect-replayed')
        require(set(self.effects) <= set(self.accepted), 'effect-without-accepted-intent')
        require(not set(self.effects) & set(self.cancelled), 'cancelled-intent-published')
        require(self.revision == self.request_epoch == 1 + len(self.effects), 'effect-epoch-mismatch')
        identifiers = (*self.accepted, *self.cancelled)
        require(all(identifier <= self.issued_through <= self.serial for identifier in identifiers),
                'issued-watermark-regressed')
        if self.pending is not None:
            require(self.pending.identity in self.accepted and self.pending.identity not in self.effects
                    and self.pending.identity not in self.cancelled, 'pending-not-original')
            require(self.pending.policy_epoch == self.policy_epoch, 'accepted-policy-reinterpreted')


@dataclass(frozen=True)
class Candidate:
    original_etag: int
    next: Authority


def dispatch(head, command):
    """A delayed first request must pass its original S and policy guard."""
    if (head.serial, head.policy_epoch, head.request_epoch, head.pending) != (
            command.expected_serial, command.policy_epoch, command.request_epoch, None):
        return None
    identity = command.identity
    require(identity > head.issued_through, 'intent-identity-reused')
    candidate = replace(head, serial=identity, issued_through=identity,
                        pending=Intent(identity, command.policy_epoch, command.request_epoch, command.decision),
                        last=None, accepted=(*head.accepted, identity))
    return Candidate(head.serial, candidate)


def deliver(head, candidate):
    """Invoked candidates keep their exact original condition across a crash."""
    if candidate is None or candidate.original_etag != head.serial:
        return head, False
    candidate.next.check()
    return candidate.next, True


def resume(head, original=None):
    """A fresh same-intent phase, never a fresh identity for an old RPC."""
    intent = head.pending
    if intent is None:
        return None
    if original is not None and not intent.matches(original):
        return None
    require(intent.original_epoch == head.request_epoch, 'original-input-changed')
    candidate = replace(head, serial=head.serial + 1, revision=head.revision + 1,
                        request_epoch=head.request_epoch + 1, pending=None,
                        last=Receipt(intent.identity, 'completed', intent.decision, intent.policy_epoch,
                                     intent.original_epoch), effects=(*head.effects, intent.identity))
    return Candidate(head.serial, candidate)


def cancel(head, original):
    if head.pending is not None:
        if not head.pending.matches(original):
            return None
        identity = head.pending.identity
        return Candidate(head.serial, replace(head, serial=head.serial + 1, pending=None,
                         last=Receipt(identity, 'cancelled_past_unknown', head.pending.decision,
                                      head.pending.policy_epoch, head.pending.original_epoch),
                         cancelled=(*head.cancelled, identity)))
    # Fence an as-yet-unobserved admission in the exact original ordering domain.
    if (head.serial, head.policy_epoch, head.request_epoch) != (
            original.expected_serial, original.policy_epoch, original.request_epoch):
        return None
    identity = original.identity
    return Candidate(head.serial, replace(head, serial=head.serial + 1, issued_through=identity,
                     last=Receipt(identity, 'cancelled_admission', original.decision, original.policy_epoch,
                                  original.request_epoch), cancelled=(*head.cancelled, identity)))


def configure(head):
    if head.pending is not None:
        return None
    return Candidate(head.serial, replace(head, serial=head.serial + 1, policy_epoch=head.policy_epoch + 1))


def observe(head, original):
    """Observation names deliberately make no claim about the original reply."""
    if head.pending is not None and head.pending.identity == original.identity:
        return 'CURRENT_PENDING' if head.pending.matches(original) else 'OTHER_FIRST_WINNER'
    if head.last is not None and head.last.identity == original.identity:
        return 'CURRENT_TERMINAL' if head.last.matches(original) else 'OTHER_FIRST_WINNER'
    if head.serial > original.expected_serial:
        return 'FENCED_PAST_UNKNOWN'
    return 'ADMISSION_UNRESOLVED'


def legacy_close(head, expected_revision, *, enforce_guard=True):
    if enforce_guard or expected_revision != head.revision:
        return head
    # This deliberately broken control is not a possible new-protocol operation.
    return replace(head, serial=head.serial + 1, revision=head.revision + 1,
                   request_epoch=head.request_epoch + 1, effects=(*head.effects, 0))


@dataclass(frozen=True)
class Cursor:
    round: int = 1
    through: int = 3
    generation: int = 1
    after: str | None = None

    def next(self, allocated, frontier, exhausted):
        if not exhausted:
            require(frontier is not None and (self.after is None or frontier > self.after), 'frontier-not-monotonic')
            return replace(self, after=frontier)
        if self.generation < self.through:
            return replace(self, generation=self.generation + 1, after=None)
        return Cursor(round=self.round + 1, through=allocated)


@dataclass(frozen=True)
class Delete:
    generation: int
    key: str
    original_etag: str


@dataclass
class Batch:
    cursor: Cursor
    next_after: str | None
    exhausted: bool
    originals: dict[str, str]
    dispositions: dict[str, str]


class Collector:
    """At most three symbolic generations and two keys per page."""
    def __init__(self):
        self.active, self.allocated, self.target = 2, 3, None
        self.required = {'live', 'retained-a', 'retained-b'}
        self.objects = {(2, key): 'protected-' + key for key in self.required}
        self.cursor, self.batch = Cursor(), None
        self.visits, self.sent, self.completed = [], [], []

    def retired(self, generation):
        return 1 <= generation <= self.allocated and generation not in (self.active, self.target)

    def check(self):
        require(all((self.active, key) in self.objects for key in self.required), 'protected-root-missing')
        require(all(self.retired(call.generation) for call in self.sent), 'delete-protected-generation')
        if self.batch is not None:
            require(self.cursor == self.batch.cursor, 'cursor-ahead-of-pending-batch')

    def page(self, limit=2, *, disappear_after_list=False):
        require(self.batch is None, 'batch-overwritten')
        g = self.cursor.generation
        self.visits.append((self.cursor.round, g, self.cursor.after))
        if not self.retired(g):
            self.cursor = self.cursor.next(self.allocated, None, True)
            self.check()
            return
        available = sorted(key for generation, key in self.objects if generation == g
                           and (self.cursor.after is None or key > self.cursor.after))
        listed = available[:limit]
        exhausted = len(available) <= limit
        frontier = None if exhausted else listed[-1]
        if disappear_after_list:
            for key in listed:
                del self.objects[g, key]
        originals = {key: self.objects[g, key] for key in listed if (g, key) in self.objects}
        if not originals:
            # Empty and all-Missing pages still publish the cursor transition.
            self.completed.append(self.cursor)
            self.cursor = self.cursor.next(self.allocated, frontier, exhausted)
        else:
            self.batch = Batch(self.cursor, frontier, exhausted, originals,
                               {key: 'pending' for key in originals})
        self.check()

    def invoke(self, key):
        require(self.batch is not None and key in self.batch.originals, 'delete-without-checkpoint')
        call = Delete(self.batch.cursor.generation, key, self.batch.originals[key])
        self.sent.append(call)
        self.check()
        return call

    def deliver_delete(self, call):
        require(self.retired(call.generation), 'delete-protected-generation')
        slot = call.generation, call.key
        actual = self.objects.get(slot)
        if actual is None:
            return 'observed_absent'
        if actual != call.original_etag:
            return 'condition_mismatch'
        del self.objects[slot]
        return 'applied'

    def settle(self):
        require(self.batch is not None, 'missing-batch')
        for key, disposition in self.batch.dispositions.items():
            if disposition != 'pending':
                continue
            slot = self.batch.cursor.generation, key
            if slot not in self.objects:
                self.batch.dispositions[key] = 'observed_absent'
            else:
                # The fresh inspect does not replace the persisted old ETag.
                self.batch.dispositions[key] = self.deliver_delete(self.invoke(key))
        self.check()

    def finish(self):
        require(self.batch is not None and 'pending' not in self.batch.dispositions.values(),
                'unsettled-batch-completed')
        old = self.batch
        next_cursor = self.cursor.next(self.allocated, old.next_after, old.exhausted)
        # These are one modeled authority transition, with no crash cut inside.
        self.batch, self.cursor = None, next_cursor
        self.completed.append(old.cursor)
        self.check()

    def step(self):
        if self.batch is None:
            self.page()
        else:
            self.settle()
            self.finish()

    def cancel(self):
        require(self.batch is not None, 'missing-batch')
        # No disposition is rewritten and no cursor position is skipped.
        self.batch = None
        self.check()


def promote(copied, required, *, verify=True):
    if verify and not required <= copied:
        return False
    require(required <= copied, 'copy-omitted-retained-root')
    return True


@dataclass(frozen=True)
class CaptureBoundary:
    """A capture's fixed admission, not a later controller's current window."""
    epoch: int
    full: bool

    @property
    def trigger_epoch(self):
        return self.epoch if self.full else None

    def complete(self, captured_through):
        # Half-window capture is useful, but supplies no full-window boundary.
        return captured_through if self.trigger_epoch is None else self.trigger_epoch


def capture_due(epoch, full, captured_through, interval=1):
    return full and epoch - captured_through >= interval


@dataclass(frozen=True)
class OwnerAuthority:
    serial: int = 1
    owner_reference: str = 'current-claimed-owner'
    maintenance_pending: str | None = None
    active: bool = False
    need_activation: bool = True
    # Independent evidence, not a production HEAD field.
    active_publications: int = 0

    def check(self):
        require(self.need_activation or (self.active and self.active_publications == 1),
                'activation-flag-cleared-without-publication')


def owner_active(head, reference):
    if head.maintenance_pending is not None or head.active or reference != head.owner_reference:
        return None
    return Candidate(head.serial, replace(head, serial=head.serial + 1, active=True,
                     need_activation=False, active_publications=1))


@dataclass(frozen=True)
class RetirementDecision:
    expected_serial: int = 1
    mode: str = 'explicit'
    source: str = 'original-deletion-identity'


@dataclass(frozen=True)
class RetirementAuthority:
    serial: int = 1
    source: str = 'original-deletion-identity'
    gc_enabled: bool = True
    pending: RetirementDecision | None = None

    def check(self):
        if self.pending is not None:
            require(self.pending.mode == 'explicit', 'gc-policy-expanded-to-final-seal')
            require(self.pending.source == self.source, 'retirement-source-retargeted')
            require(self.pending.expected_serial + 1 == self.serial, 'retirement-admission-retargeted')


def retirement_admit(head, original):
    if original.mode != 'explicit' or original.source != head.source or original.expected_serial != head.serial or head.pending is not None:
        return None
    return Candidate(head.serial, replace(head, serial=head.serial + 1, pending=original))
