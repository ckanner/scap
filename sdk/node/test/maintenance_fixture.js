/** Independent HTTP fixtures. No production maintenance codec builds these. */
import { createHash } from 'node:crypto';
import { SCOPE, head, clone } from './owner_fixture.js';
import { marker } from './owner_plan_fixture.js';

export function policy() {
  return { version: 1, creator: '9', close_full: true, capture_every_closed_windows: '1',
    keep_last_managed_points: 2, compact_every_closed_windows: '1', gc: true, sweep_interval_ms: '10',
    owner_policy_digest: 'b'.repeat(64), activate_after_compaction: true, max_allocated_generations: '16',
    max_snapshot_attempts: '64', max_activation_attempts: '32', step_timeout_ms: '1000', recovery_timeout_ms: '5000' };
}

export const hashPolicy = (value) => createHash('sha256').update('SCAPMAINTENANCEPOLICY1\0')
  .update(JSON.stringify(value)).digest('hex');

export function rehash(value) {
  const slot = value.maintenance;
  slot.policy_digest = hashPolicy(slot.policy);
  if (slot.pending !== null) {
    const ref = slot.pending.reference;
    const identity = { scope: value.status.scope, policy_epoch: ref.policy_epoch, intent_serial: ref.intent_serial,
      policy_digest: slot.policy_digest, original: slot.pending.original };
    ref.intent_hash = createHash('sha256').update('SCAPMAINTENANCE1\0').update(JSON.stringify(identity)).digest('hex');
  }
  return value;
}

export const retained = () => ({ creator: '9', operation: '14', capture_serial: '15', descriptor_hash: 'c'.repeat(64) });

export function metadata() {
  const current = { epoch: '3', count: 0, result_bytes: '0', full: false };
  return rehash({ version: 1, status: head({ head_serial: '20' }), head_format: 10,
    current_window: clone(current), windows: [current,
      { epoch: '2', count: 4096, result_bytes: '0', full: true },
      { epoch: '1', count: 4096, result_bytes: '0', full: true }],
    snapshots: { count: 0, managed_count: 0, gross_logical_bytes: '0',
      limits: { max_points: 64, max_logical_bytes: '34359738368' } },
    maintenance: { version: 1, policy_epoch: '4', policy: policy(), policy_digest: '', enabled: true,
      issued_through: '0', pending: null, last: null,
      progress: { closed_through_epoch: '2', captured_through_epoch: '2', compacted_through_epoch: '0',
        snapshot_attempts: '0', activation_attempts: '0', need_activation: false,
        gc: { round: '1', through_generation: '1', generation: '1', after: null, at_round_end: false } },
      managed_snapshots: [] } });
}

export function pending(kind, options = {}) {
  const value = metadata(), slot = value.maintenance;
  value.status.head_serial = '21'; slot.issued_through = '21';
  let action = { kind }, payload, work = { kind }, mode = options.mode ?? 'automatic';
  if (kind === 'close_full') {
    value.current_window.count = 4096; value.current_window.full = true;
    value.windows[0] = clone(value.current_window); slot.progress.captured_through_epoch = '3';
    payload = { kind, request_epoch: '3', window: { epoch: '3', root: 'a'.repeat(64), count: 4096, result_bytes: '0' },
      retention: { max_entries: 4096, max_result_bytes: '268435456' }, nonce: '21' };
  } else if (kind === 'capture') {
    if (options.full) {
      value.current_window.count = 4096; value.current_window.full = true;
      value.windows[0] = clone(value.current_window);
    } else mode = 'explicit';
    slot.progress.snapshot_attempts = '1';
    payload = { kind, input: { creator: '9', operation: '21', expected_revision: '10', expected_head_serial: '21',
      label: 'maintenance:4:21' }, point: { data_root: 'a'.repeat(64), page_count: 2, sequence: '0', source_revision: '10' },
    limits: clone(value.snapshots.limits), trigger_epoch: options.full ? '3' : null };
  } else if (kind === 'release') {
    slot.policy.capture_every_closed_windows = null; slot.policy.keep_last_managed_points = 0;
    slot.progress.snapshot_attempts = '1'; slot.managed_snapshots = [retained()];
    Object.assign(value.snapshots, { count: 1, managed_count: 1, gross_logical_bytes: '8192' });
    action = { kind, reference: retained() }; payload = clone(action);
  } else if (kind === 'compact') {
    value.status.active = false; value.status.storage.allocated_through = '2';
    const serial = options.adopted ? '18' : '21';
    value.status.storage.plan = { serial, source: '1', target: '2', phase: options.sealed ? 'sealed' : 'copying' };
    payload = { kind, plan_serial: serial, source: '1', target: '2', basis_hash: 'd'.repeat(64), trigger_epoch: '2',
      adoption: options.adopted ? { adopted_from_format: 9, original_basis_hash: 'e'.repeat(64) } : null };
  } else if (kind === 'gc_page') {
    value.status.storage.active_generation = '2'; value.status.storage.allocated_through = '2';
    slot.progress.gc.through_generation = '2';
    payload = { kind, cursor: clone(slot.progress.gc) };
    work = { kind, phase: { kind: 'discover' } };
    if (options.batch) {
      value.status.head_serial = '22';
      value.status.storage.sweep = { serial: '22', generation: '1', next_after: 'e'.repeat(64), exhausted: false,
        pending: options.settled ? 0 : 1, applied: options.settled ? 1 : 0, observed_absent: 0, condition_mismatch: 0 };
      work.phase = { kind: 'batch', batch_serial: '22' };
    }
  } else if (kind === 'owner_activate') {
    value.status.active = false; slot.progress.activation_attempts = '1'; slot.progress.need_activation = true;
    const input = { creator: '9', operation: '21', expected_revision: '10', expected_head_serial: '21', mode: 'activate',
      target_worker: '100', nonces: { claim: '21', cancel: '22', activate: '23', abort: '24' } };
    payload = { kind, input, owner_policy_digest: slot.policy.owner_policy_digest };
    if (options.claimed) {
      const owner = marker('claimed', input);
      Object.assign(value.status, { revision: '11', head_serial: '22', owner_plan: owner,
        transition: { revision: '11', nonce: '21' } });
    }
  } else {
    mode = 'explicit'; value.status.lifecycle = 'deleted'; value.status.active = false;
    const source = options.named ? { kind: 'named',
      creation: { creator: '7', operation: '6', name_hash: 'a'.repeat(64), descriptor_hash: 'b'.repeat(64) },
      deletion: { kind: options.abort ? 'abort' : 'delete', principal: '7', operation: '8', expected_name_revision: '2',
        expected_head_revision: options.abort ? null : '10', nonce: '9', descriptor_hash: 'c'.repeat(64) } } : { kind: 'direct' };
    action = { kind: 'retire_storage', source }; payload = clone(action);
  }
  slot.pending = { reference: { policy_epoch: '4', intent_serial: '21', intent_hash: '' },
    original: { admission: { expected_head_serial: '20', policy_epoch: '4', mode, action }, accepted_revision: '10', payload }, work };
  return rehash(value);
}

export function terminal(value, outcome = 'completed') {
  const next = clone(value), slot = next.maintenance, original = slot.pending;
  const serial = String(BigInt(next.status.head_serial) + 1n);
  next.status.head_serial = serial;
  slot.pending = null;
  slot.last = { reference: clone(original.reference), terminal_serial: serial, outcome };
  next.status.storage.plan = null; next.status.storage.sweep = null;
  return next;
}

export function configure(value = metadata()) {
  return { expected_head_serial: String(BigInt(value.status.head_serial) - 1n),
    expected_policy_epoch: value.maintenance.policy_epoch === '1' ? null : String(BigInt(value.maintenance.policy_epoch) - 1n),
    policy: clone(value.maintenance.policy), enabled: value.maintenance.enabled,
    initial_snapshot_limits: null, adoption: { kind: 'none' } };
}

export { SCOPE, clone };
