/** Strict HEAD10 slot observation. Server metadata is not an extra authority proof. */
import { isDeepStrictEqual } from 'node:util';
import { record, requireValue, decimal, ownerPending } from './wire.js';
import { reference as snapshotReference } from './snapshot_wire.js';
import * as protocol from './maintenance_protocol.js';

const U64 = (1n << 64n) - 1n;
const equal = (left, right, message) => requireValue(isDeepStrictEqual(left, right), message);

function progress(value) {
  const counters = ['closed_through_epoch', 'captured_through_epoch', 'compacted_through_epoch',
    'snapshot_attempts', 'activation_attempts'];
  record(value, [...counters, 'need_activation', 'gc']);
  return Object.freeze({ ...Object.fromEntries(counters.map((key) => [key, decimal(value[key], true)])),
    need_activation: protocol.boolean(value.need_activation), gc: protocol.cursor(value.gc) });
}

function receipt(value, slot, head) {
  record(value, ['reference', 'terminal_serial', 'outcome']);
  const reference = protocol.reference(value.reference), terminal = decimal(value.terminal_serial);
  requireValue(['completed', 'cancelled_past_unknown', 'cancelled_admission'].includes(value.outcome),
    'Unknown maintenance terminal outcome');
  requireValue(BigInt(reference.policy_epoch) <= BigInt(slot.policy_epoch) &&
    BigInt(reference.intent_serial) <= BigInt(slot.issued_through) && BigInt(terminal) <= BigInt(head.head_serial),
  'Maintenance receipt refers to future authority');
  requireValue(value.outcome === 'cancelled_admission' ? terminal === reference.intent_serial :
    BigInt(terminal) > BigInt(reference.intent_serial), 'Maintenance terminal counter contradicts its outcome');
  return Object.freeze({ reference, terminal_serial: terminal, outcome: value.outcome });
}

function noStorage(head) {
  requireValue(head.storage.plan === null && head.storage.sweep === null,
    'Maintenance work conflicts with an unrelated storage operation');
}

function intent(value, slot, observation) {
  record(value, ['reference', 'original', 'work']);
  const fixed = Object.freeze({ reference: protocol.reference(value.reference),
    original: protocol.original(value.original), work: protocol.work(value.work) });
  const head = observation.status, ref = fixed.reference, original = fixed.original;
  const payload = original.payload, admission = original.admission;
  requireValue(ref.policy_epoch === slot.policy_epoch && ref.intent_serial === slot.issued_through &&
    admission.policy_epoch === ref.policy_epoch &&
    BigInt(admission.expected_head_serial) + 1n === BigInt(ref.intent_serial) &&
    BigInt(original.accepted_revision) <= BigInt(head.revision) &&
    BigInt(original.accepted_revision) <= BigInt(ref.intent_serial), 'Maintenance original admission changed its base');
  requireValue(ref.intent_hash === protocol.intentDigest(head.scope, ref.policy_epoch, ref.intent_serial,
    slot.policy_digest, original), 'Maintenance intent hash does not bind the complete original');
  const derived = payload.kind === 'release' ? { kind: 'release', reference: payload.reference } :
    payload.kind === 'retire_storage' ? { kind: 'retire_storage', source: payload.source } : { kind: payload.kind };
  equal(admission.action, derived, 'Maintenance original payload changed its admitted action');
  requireValue(fixed.work.kind === payload.kind, 'Maintenance work changed its original kind');
  if (payload.kind === 'close_full') {
    requireValue(head.lifecycle === 'ready' && payload.request_epoch === head.request_epoch &&
      payload.window.epoch === observation.current_window.epoch &&
      payload.window.count === observation.current_window.count &&
      payload.window.result_bytes === observation.current_window.result_bytes && observation.current_window.full &&
      payload.retention.max_entries === head.retention.max_entries &&
      payload.retention.max_result_bytes === head.retention.max_result_bytes && payload.nonce === ref.intent_serial,
    'CloseFull no longer names the complete original full window');
    noStorage(head);
  } else if (payload.kind === 'capture') {
    const input = payload.input;
    requireValue(head.lifecycle === 'ready' && input.creator === slot.policy.creator && input.operation === ref.intent_serial &&
      input.expected_revision === original.accepted_revision && input.expected_head_serial === ref.intent_serial &&
      payload.point.source_revision === original.accepted_revision && payload.point.sequence === head.sequence &&
      input.label === `maintenance:${ref.policy_epoch}:${ref.intent_serial}` && slot.progress.snapshot_attempts !== '0',
    'Capture changed its fixed identity or original logical point');
    equal(payload.limits, observation.snapshots.limits, 'Capture changed its fixed snapshot limits');
    requireValue(observation.snapshots.count < payload.limits.max_points &&
      BigInt(observation.snapshots.gross_logical_bytes) + BigInt(payload.point.page_count) * 4096n <=
        BigInt(payload.limits.max_logical_bytes), 'Capture no longer has its reserved count and gross-byte capacity');
    requireValue(payload.trigger_epoch === (observation.current_window.full ? head.request_epoch : null),
      'A partial-window capture cannot claim full-window progress');
    noStorage(head);
  } else if (payload.kind === 'release') {
    requireValue(observation.snapshots.count > 0 && BigInt(payload.reference.capture_serial) <= BigInt(head.head_serial),
      'Release names an impossible retained point');
    if (admission.mode === 'automatic') requireValue(slot.managed_snapshots.some((item) =>
      isDeepStrictEqual(item, payload.reference)), 'Automatic release names an unmanaged point');
    noStorage(head);
  } else if (payload.kind === 'compact') {
    const plan = head.storage.plan;
    requireValue(plan !== null && plan.serial === payload.plan_serial && plan.source === payload.source &&
      plan.target === payload.target && BigInt(payload.trigger_epoch) <= BigInt(slot.progress.closed_through_epoch),
    'Maintenance COPY changed its frozen plan or trigger');
    requireValue(payload.adoption === null ? payload.plan_serial === ref.intent_serial :
      BigInt(payload.plan_serial) < BigInt(ref.intent_serial), 'COPY adoption changed the original plan serial');
  } else if (payload.kind === 'gc_page') {
    equal(payload.cursor, slot.progress.gc, 'Sweep work changed its persisted original cursor');
    requireValue(!payload.cursor.at_round_end && head.storage.plan === null, 'Sweep work cannot run beyond its round');
    if (fixed.work.phase.kind === 'discover') requireValue(head.storage.sweep === null, 'Discovery already has a batch');
    else requireValue(head.storage.sweep !== null && head.storage.sweep.serial === fixed.work.phase.batch_serial &&
      head.storage.sweep.generation === payload.cursor.generation, 'Sweep phase changed its original batch');
  } else if (payload.kind === 'owner_activate') {
    const input = payload.input, serial = BigInt(ref.intent_serial);
    requireValue(head.lifecycle === 'ready' && !head.active && input.mode === 'activate' &&
      input.creator === slot.policy.creator && input.operation === ref.intent_serial &&
      input.expected_revision === original.accepted_revision && input.expected_head_serial === ref.intent_serial &&
      input.target_worker === head.owner_instance && payload.owner_policy_digest === slot.policy.owner_policy_digest &&
      slot.progress.activation_attempts !== '0', 'Maintenance activation changed its fixed inactive owner');
    requireValue(['claim', 'cancel', 'activate', 'abort'].every((key, offset) =>
      BigInt(input.nonces[key]) === serial + BigInt(offset)), 'Maintenance owner nonces changed their serial derivation');
    noStorage(head);
    if (head.owner_plan !== null && ownerPending(head.owner_plan)) {
      const marker = head.owner_plan;
      requireValue(marker.reference.creator === input.creator && marker.reference.operation === input.operation &&
        BigInt(marker.admission.revision) === BigInt(input.expected_revision) + 1n &&
        BigInt(marker.admission.head_serial) === BigInt(input.expected_head_serial) + 1n &&
        marker.phase.owner_instance === input.target_worker &&
        marker.phase.nonce === input.nonces[marker.phase.kind === 'claimed' ? 'claim' : 'cancel'],
      'Maintenance activation conflicts with its original owner admission');
    }
  } else {
    requireValue(head.lifecycle === 'deleted' && head.storage.terminal === null,
      'RetireStorage requires an unsealed Deleted authority');
    noStorage(head);
  }
  if (payload.kind !== 'owner_activate') requireValue(head.owner_plan === null || !ownerPending(head.owner_plan),
    'Maintenance work conflicts with a pending owner intent');
  return fixed;
}

function cleanupRoom(slot, observation) {
  const head = observation.status, work = slot.pending?.work;
  const owner = head.owner_plan !== null && ownerPending(head.owner_plan);
  let serials = 0n, revisions = 0n;
  if (work !== undefined) {
    if (work.kind === 'close_full') {
      requireValue(BigInt(head.request_epoch) < U64, 'CloseFull lacks a next request epoch');
      serials = 1n; revisions = 1n;
    } else if (work.kind === 'compact') serials = head.storage.plan.phase === 'copying' ? 2n : 1n;
    else if (work.kind === 'gc_page') serials = work.phase.kind === 'discover' ? 3n :
      head.storage.sweep.pending > 0 ? 2n : 1n;
    else if (work.kind === 'owner_activate') { serials = owner ? 1n : 2n; revisions = serials; }
    else serials = 1n;
  }
  const futurePoints = BigInt(observation.snapshots.count) + BigInt(work?.kind === 'capture');
  const independentOwner = BigInt(owner && work?.kind !== 'owner_activate');
  const deletion = BigInt(head.lifecycle !== 'deleted');
  serials += 2n * futurePoints + independentOwner + deletion + 2n * BigInt(head.storage.terminal === null);
  revisions += independentOwner + deletion;
  requireValue(BigInt(head.head_serial) + serials <= U64 && BigInt(head.revision) + revisions <= U64,
    'Maintenance authority consumed its bounded terminal cleanup reserve');
}

export function slot(value, observation) {
  record(value, ['version', 'policy_epoch', 'policy', 'policy_digest', 'enabled', 'issued_through',
    'pending', 'last', 'progress', 'managed_snapshots']);
  requireValue(value.version === 1, 'Unsupported maintenance slot version');
  const head = observation.status, fixedPolicy = protocol.policy(value.policy);
  const fixed = { version: 1, policy_epoch: decimal(value.policy_epoch), policy: fixedPolicy,
    policy_digest: protocol.hash(value.policy_digest), enabled: protocol.boolean(value.enabled),
    issued_through: decimal(value.issued_through, true), pending: null, last: null,
    progress: progress(value.progress), managed_snapshots: null };
  requireValue(fixed.policy_digest === protocol.policyDigest(fixedPolicy), 'Maintenance policy digest changed');
  requireValue(BigInt(fixed.policy_epoch) <= BigInt(head.head_serial) && BigInt(fixed.issued_through) <= BigInt(head.head_serial),
    'Maintenance slot refers to future authority');
  const p = fixed.progress;
  requireValue(BigInt(p.closed_through_epoch) === BigInt(head.request_epoch) - 1n &&
    BigInt(p.captured_through_epoch) <= BigInt(head.request_epoch) &&
    BigInt(p.compacted_through_epoch) <= BigInt(p.closed_through_epoch) &&
    BigInt(p.snapshot_attempts) <= BigInt(fixedPolicy.max_snapshot_attempts) &&
    BigInt(p.activation_attempts) <= BigInt(fixedPolicy.max_activation_attempts) &&
    BigInt(head.storage.allocated_through) <= BigInt(fixedPolicy.max_allocated_generations) &&
    BigInt(p.gc.round) <= BigInt(head.head_serial) &&
    BigInt(p.gc.through_generation) <= BigInt(head.storage.allocated_through),
  'Maintenance progress contradicts its HEAD or original policy budget');
  requireValue(Array.isArray(value.managed_snapshots) && value.managed_snapshots.length <= 64,
    'Maintenance managed identities exceed the fixed bound');
  fixed.managed_snapshots = Object.freeze(value.managed_snapshots.map(snapshotReference));
  requireValue(fixed.managed_snapshots.length === observation.snapshots.managed_count,
    'Maintenance managed count omitted or added an identity');
  if (fixedPolicy.capture_every_closed_windows !== null) requireValue(
    fixedPolicy.keep_last_managed_points < observation.snapshots.limits.max_points,
    'Capture policy has no spare retained-point slot');
  let previous = 0n;
  const identities = new Set();
  for (const point of fixed.managed_snapshots) {
    const serial = BigInt(point.capture_serial), identity = `${point.creator}/${point.operation}`;
    requireValue(serial > previous && serial <= BigInt(head.head_serial) && !identities.has(identity),
      'Managed snapshot references must be unique and ordered');
    previous = serial; identities.add(identity);
  }
  fixed.last = value.last === null ? null : receipt(value.last, fixed, head);
  fixed.pending = value.pending === null ? null : intent(value.pending, fixed, observation);
  if (fixed.pending === null) noStorage(head);
  else if (fixed.last !== null) requireValue(BigInt(fixed.last.terminal_serial) < BigInt(fixed.pending.reference.intent_serial),
    'Maintenance receipt overlaps its next accepted intent');
  cleanupRoom(fixed, observation);
  return Object.freeze(protocol.bounded(fixed, 32768));
}
