/** HEAD10 typed inputs and fixed-order HTTP identity projection; no I/O. */
import { Buffer } from 'node:buffer';
import { createHash } from 'node:crypto';
import { record, requireValue, decimal, scope } from './wire.js';
import * as snapshot from './snapshot_wire.js';
import { input as ownerInput } from './owner_plan_wire.js';

const MAX_RESULT = 64n * 1024n * 1024n;
const POLICY_FIELDS = ['version', 'creator', 'close_full', 'capture_every_closed_windows',
  'keep_last_managed_points', 'compact_every_closed_windows', 'gc', 'sweep_interval_ms',
  'owner_policy_digest', 'activate_after_compaction', 'max_allocated_generations',
  'max_snapshot_attempts', 'max_activation_attempts', 'step_timeout_ms', 'recovery_timeout_ms'];

export function hash(value) {
  requireValue(typeof value === 'string' && /^[0-9a-f]{64}$/.test(value), 'Expected a maintenance SHA-256 identity');
  return value;
}

export function boolean(value) {
  requireValue(typeof value === 'boolean', 'Expected a maintenance boolean');
  return value;
}

export function count(value, maximum, minimum = 0) {
  requireValue(Number.isSafeInteger(value) && value >= minimum && value <= maximum,
    'Maintenance count exceeds its fixed range');
  return value;
}

export function nullableDecimal(value) { return value === null ? null : decimal(value); }

export function bounded(value, maximum) {
  requireValue(Buffer.byteLength(JSON.stringify(value)) <= maximum, 'Maintenance value exceeds its fixed byte limit');
  return value;
}

export function policy(value) {
  record(value, POLICY_FIELDS);
  requireValue(value.version === 1, 'Unsupported maintenance policy version');
  const fixed = Object.freeze({ version: 1, creator: decimal(value.creator), close_full: boolean(value.close_full),
    capture_every_closed_windows: nullableDecimal(value.capture_every_closed_windows),
    keep_last_managed_points: count(value.keep_last_managed_points, 64),
    compact_every_closed_windows: nullableDecimal(value.compact_every_closed_windows), gc: boolean(value.gc),
    sweep_interval_ms: decimal(value.sweep_interval_ms, true),
    owner_policy_digest: value.owner_policy_digest === null ? null : hash(value.owner_policy_digest),
    activate_after_compaction: boolean(value.activate_after_compaction),
    max_allocated_generations: decimal(value.max_allocated_generations),
    max_snapshot_attempts: decimal(value.max_snapshot_attempts, true),
    max_activation_attempts: decimal(value.max_activation_attempts, true),
    step_timeout_ms: decimal(value.step_timeout_ms), recovery_timeout_ms: decimal(value.recovery_timeout_ms) });
  requireValue(fixed.capture_every_closed_windows === null || fixed.keep_last_managed_points > 0,
    'Automatic capture needs a positive managed retention count');
  requireValue(!fixed.gc || fixed.sweep_interval_ms !== '0', 'Automatic sweep needs a positive interval');
  requireValue(!fixed.activate_after_compaction || fixed.owner_policy_digest !== null,
    'Activation needs an accepted owner policy commitment');
  requireValue(BigInt(fixed.step_timeout_ms) <= 30000n && BigInt(fixed.recovery_timeout_ms) <= 1800000n,
    'Maintenance policy cannot extend the operation deadlines');
  return bounded(fixed, 4096);
}

function digest(domain, value) {
  return createHash('sha256').update(domain).update('\0').update(JSON.stringify(value)).digest('hex');
}

export function policyDigest(value) { return digest('SCAPMAINTENANCEPOLICY1', policy(value)); }

export function reference(value) {
  record(value, ['policy_epoch', 'intent_serial', 'intent_hash']);
  return Object.freeze({ policy_epoch: decimal(value.policy_epoch), intent_serial: decimal(value.intent_serial),
    intent_hash: hash(value.intent_hash) });
}

function creation(value) {
  record(value, ['creator', 'operation', 'name_hash', 'descriptor_hash']);
  return Object.freeze({ creator: decimal(value.creator), operation: decimal(value.operation),
    name_hash: hash(value.name_hash), descriptor_hash: hash(value.descriptor_hash) });
}

function deletion(value) {
  record(value, ['kind', 'principal', 'operation', 'expected_name_revision', 'expected_head_revision', 'nonce', 'descriptor_hash']);
  requireValue(['abort', 'delete'].includes(value.kind), 'Unknown named retirement kind');
  const fixed = Object.freeze({ kind: value.kind, principal: decimal(value.principal), operation: decimal(value.operation),
    expected_name_revision: decimal(value.expected_name_revision), expected_head_revision: nullableDecimal(value.expected_head_revision),
    nonce: decimal(value.nonce), descriptor_hash: hash(value.descriptor_hash) });
  requireValue((fixed.kind === 'abort') === (fixed.expected_head_revision === null),
    'Named retirement changed the original deletion boundary');
  return fixed;
}

export function retirement(value) {
  record(value, ['kind'], ['creation', 'deletion']);
  if (value.kind === 'direct') { record(value, ['kind']); return Object.freeze({ kind: 'direct' }); }
  requireValue(value.kind === 'named', 'Unknown retirement source');
  record(value, ['kind', 'creation', 'deletion']);
  return Object.freeze({ kind: 'named', creation: creation(value.creation), deletion: deletion(value.deletion) });
}

export function action(value) {
  record(value, ['kind'], ['reference', 'source']);
  if (value.kind === 'release') {
    record(value, ['kind', 'reference']);
    return Object.freeze({ kind: 'release', reference: snapshot.reference(value.reference) });
  }
  if (value.kind === 'retire_storage') {
    record(value, ['kind', 'source']);
    return Object.freeze({ kind: 'retire_storage', source: retirement(value.source) });
  }
  record(value, ['kind']);
  requireValue(['close_full', 'capture', 'compact', 'gc_page', 'owner_activate'].includes(value.kind),
    'Unknown maintenance action');
  return Object.freeze({ kind: value.kind });
}

export function acceptInput(value) {
  record(value, ['expected_head_serial', 'policy_epoch', 'mode', 'action']);
  requireValue(['automatic', 'explicit'].includes(value.mode), 'Unknown maintenance admission mode');
  const fixed = Object.freeze({ expected_head_serial: decimal(value.expected_head_serial),
    policy_epoch: decimal(value.policy_epoch), mode: value.mode, action: action(value.action) });
  requireValue(fixed.action.kind !== 'retire_storage' || fixed.mode === 'explicit',
    'Storage retirement requires an explicit original decision');
  return fixed;
}

function adoption(value) {
  record(value, ['kind'], ['plan_serial', 'batch_serial']);
  if (value.kind === 'none') { record(value, ['kind']); return Object.freeze({ kind: 'none' }); }
  if (value.kind === 'copy') {
    record(value, ['kind', 'plan_serial']);
    return Object.freeze({ kind: 'copy', plan_serial: decimal(value.plan_serial) });
  }
  requireValue(value.kind === 'sweep', 'Unknown maintenance adoption');
  record(value, ['kind', 'batch_serial']);
  return Object.freeze({ kind: 'sweep', batch_serial: decimal(value.batch_serial) });
}

export function configureInput(value) {
  record(value, ['expected_head_serial', 'expected_policy_epoch', 'policy', 'enabled', 'initial_snapshot_limits', 'adoption']);
  return Object.freeze({ expected_head_serial: decimal(value.expected_head_serial),
    expected_policy_epoch: nullableDecimal(value.expected_policy_epoch), policy: policy(value.policy),
    enabled: boolean(value.enabled), initial_snapshot_limits: value.initial_snapshot_limits === null ? null :
      snapshot.limits(value.initial_snapshot_limits), adoption: adoption(value.adoption) });
}

export function pauseInput(value) {
  record(value, ['expected_head_serial', 'policy_epoch']);
  return Object.freeze({ expected_head_serial: decimal(value.expected_head_serial), policy_epoch: decimal(value.policy_epoch) });
}

export function advanceStep(value) {
  record(value, ['kind'], ['expected_worker_instance']);
  if (['owner_claim', 'owner_resume'].includes(value.kind)) {
    record(value, ['kind', 'expected_worker_instance']);
    return Object.freeze({ kind: value.kind, expected_worker_instance: decimal(value.expected_worker_instance) });
  }
  record(value, ['kind']);
  requireValue(['close_full', 'capture', 'release', 'compact_copy', 'compact_promote', 'gc_discover',
    'gc_dispose', 'owner_prepare', 'retire_storage'].includes(value.kind), 'Unknown maintenance advance step');
  return Object.freeze({ kind: value.kind });
}

export function advanceInput(value) {
  record(value, ['intent', 'step']);
  return Object.freeze({ intent: reference(value.intent), step: advanceStep(value.step) });
}

export function cancelInput(value) {
  record(value, ['expected_head_serial', 'target', 'pause_after']);
  record(value.target, ['kind'], ['intent', 'input']);
  let target;
  if (value.target.kind === 'accepted') {
    record(value.target, ['kind', 'intent']);
    target = Object.freeze({ kind: 'accepted', intent: reference(value.target.intent) });
  } else {
    requireValue(value.target.kind === 'admission', 'Unknown maintenance cancellation target');
    record(value.target, ['kind', 'input']);
    target = Object.freeze({ kind: 'admission', input: acceptInput(value.target.input) });
  }
  const expected = decimal(value.expected_head_serial);
  requireValue(target.kind !== 'admission' || target.input.expected_head_serial === expected,
    'An unaccepted admission can only be fenced on its original HEAD');
  return Object.freeze({ expected_head_serial: expected, target, pause_after: boolean(value.pause_after) });
}

export function cursor(value) {
  record(value, ['round', 'through_generation', 'generation', 'after', 'at_round_end']);
  const fixed = Object.freeze({ round: decimal(value.round), through_generation: decimal(value.through_generation),
    generation: decimal(value.generation), after: value.after === null ? null : hash(value.after),
    at_round_end: boolean(value.at_round_end) });
  requireValue(BigInt(fixed.generation) <= BigInt(fixed.through_generation) &&
    (!fixed.at_round_end || (fixed.generation === fixed.through_generation && fixed.after === null)),
  'Maintenance sweep frontier contradicts its frozen round');
  return fixed;
}

function closePayload(value) {
  record(value, ['kind', 'request_epoch', 'window', 'retention', 'nonce']);
  record(value.window, ['epoch', 'root', 'count', 'result_bytes']);
  record(value.retention, ['max_entries', 'max_result_bytes']);
  const window = Object.freeze({ epoch: decimal(value.window.epoch), root: hash(value.window.root),
    count: count(value.window.count, 65536), result_bytes: decimal(value.window.result_bytes, true) });
  const retention = Object.freeze({ max_entries: count(value.retention.max_entries, 65536, 1),
    max_result_bytes: decimal(value.retention.max_result_bytes) });
  requireValue(window.count <= retention.max_entries && BigInt(retention.max_result_bytes) >= MAX_RESULT &&
    BigInt(window.result_bytes) <= BigInt(retention.max_result_bytes) &&
    BigInt(window.result_bytes) <= BigInt(window.count) * MAX_RESULT, 'Original maintenance window exceeds retention');
  return Object.freeze({ kind: 'close_full', request_epoch: decimal(value.request_epoch), window, retention,
    nonce: decimal(value.nonce) });
}

function compactPayload(value) {
  record(value, ['kind', 'plan_serial', 'source', 'target', 'basis_hash', 'trigger_epoch', 'adoption']);
  let adopted = null;
  if (value.adoption !== null) {
    record(value.adoption, ['adopted_from_format', 'original_basis_hash']);
    requireValue([6, 7, 8, 9].includes(value.adoption.adopted_from_format), 'Unknown adopted COPY format');
    adopted = Object.freeze({ adopted_from_format: value.adoption.adopted_from_format,
      original_basis_hash: hash(value.adoption.original_basis_hash) });
  }
  const fixed = Object.freeze({ kind: 'compact', plan_serial: decimal(value.plan_serial), source: decimal(value.source),
    target: decimal(value.target), basis_hash: hash(value.basis_hash), trigger_epoch: decimal(value.trigger_epoch, true), adoption: adopted });
  requireValue(BigInt(fixed.source) < BigInt(fixed.target), 'COPY target must advance the physical generation');
  return fixed;
}

export function payload(value) {
  record(value, ['kind'], ['request_epoch', 'window', 'retention', 'nonce', 'input', 'point', 'limits',
    'trigger_epoch', 'reference', 'plan_serial', 'source', 'target', 'basis_hash', 'adoption', 'cursor', 'owner_policy_digest']);
  if (value.kind === 'close_full') return closePayload(value);
  if (value.kind === 'capture') {
    record(value, ['kind', 'input', 'point', 'limits', 'trigger_epoch']);
    return Object.freeze({ kind: 'capture', input: snapshot.input(value.input), point: snapshot.point(value.point),
      limits: snapshot.limits(value.limits), trigger_epoch: nullableDecimal(value.trigger_epoch) });
  }
  if (value.kind === 'release') {
    record(value, ['kind', 'reference']);
    return Object.freeze({ kind: 'release', reference: snapshot.reference(value.reference) });
  }
  if (value.kind === 'compact') return compactPayload(value);
  if (value.kind === 'gc_page') {
    record(value, ['kind', 'cursor']);
    return Object.freeze({ kind: 'gc_page', cursor: cursor(value.cursor) });
  }
  if (value.kind === 'owner_activate') {
    record(value, ['kind', 'input', 'owner_policy_digest']);
    return Object.freeze({ kind: 'owner_activate', input: ownerInput(value.input), owner_policy_digest: hash(value.owner_policy_digest) });
  }
  requireValue(value.kind === 'retire_storage', 'Unknown original maintenance payload');
  record(value, ['kind', 'source']);
  return Object.freeze({ kind: 'retire_storage', source: retirement(value.source) });
}

export function original(value) {
  record(value, ['admission', 'accepted_revision', 'payload']);
  return Object.freeze({ admission: acceptInput(value.admission), accepted_revision: decimal(value.accepted_revision),
    payload: payload(value.payload) });
}

export function intentDigest(databaseScope, policyEpoch, intentSerial, commitment, value) {
  const fixed = { scope: scope(databaseScope), policy_epoch: decimal(policyEpoch), intent_serial: decimal(intentSerial),
    policy_digest: hash(commitment), original: original(value) };
  return digest('SCAPMAINTENANCE1', fixed);
}

export function work(value) {
  record(value, ['kind'], ['phase']);
  if (value.kind === 'gc_page') {
    record(value, ['kind', 'phase']);
    record(value.phase, ['kind'], ['batch_serial']);
    let phase;
    if (value.phase.kind === 'discover') {
      record(value.phase, ['kind']); phase = Object.freeze({ kind: 'discover' });
    } else {
      requireValue(value.phase.kind === 'batch', 'Unknown maintenance sweep phase');
      record(value.phase, ['kind', 'batch_serial']);
      phase = Object.freeze({ kind: 'batch', batch_serial: decimal(value.phase.batch_serial) });
    }
    return Object.freeze({ kind: 'gc_page', phase });
  }
  record(value, ['kind']);
  requireValue(['close_full', 'capture', 'release', 'compact', 'owner_activate', 'retire_storage'].includes(value.kind),
    'Unknown maintenance work');
  return Object.freeze({ kind: value.kind });
}
