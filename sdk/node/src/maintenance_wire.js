/** Strict management observations. Reading metadata never grants a mutation capability. */
import { record, requireValue, decimal, status as databaseStatus, ownerPending } from './wire.js';
import { limits as snapshotLimits } from './snapshot_wire.js';
import { isDeepStrictEqual } from 'node:util';
import { slot as maintenanceSlot } from './maintenance_slot.js';

const MAX_RESULT_BYTES = 64n * 1024n * 1024n;
const MAX_POINT_BYTES = 4294967294n * 4096n;

function count(value, maximum, message) {
  requireValue(Number.isSafeInteger(value) && value >= 0 && value <= maximum, message);
  return value;
}

function window(value, retention) {
  record(value, ['epoch', 'count', 'result_bytes', 'full']);
  const fixed = { epoch: decimal(value.epoch), count: count(value.count, retention.max_entries,
    'Window count exceeds its persisted retention policy'), result_bytes: decimal(value.result_bytes, true) };
  const bytes = BigInt(fixed.result_bytes), maximum = BigInt(retention.max_result_bytes);
  requireValue(bytes <= maximum && bytes <= BigInt(fixed.count) * MAX_RESULT_BYTES,
    'Window bytes exceed their retained results');
  const full = fixed.count === retention.max_entries || bytes > maximum - MAX_RESULT_BYTES;
  requireValue(value.full === full, 'Full-window observation contradicts result admission');
  return Object.freeze({ ...fixed, full });
}

export function status(value, expectedScope) {
  record(value, ['version', 'status', 'head_format', 'current_window', 'windows', 'snapshots', 'maintenance']);
  requireValue(value.version === 1 && [6, 7, 8, 9, 10, 11].includes(value.head_format), 'Unsupported maintenance metadata version');
  const head = databaseStatus(value.status, expectedScope), epoch = BigInt(head.request_epoch);
  requireValue(BigInt(head.retention.max_result_bytes) >= MAX_RESULT_BYTES, 'Retention cannot promise one maximum result');
  requireValue(Array.isArray(value.windows) && value.windows.length === Number(epoch < 3n ? epoch : 3n),
    'Maintenance metadata must contain every retained window');
  const windows = Object.freeze(value.windows.map((item, offset) => {
    const fixed = window(item, head.retention);
    requireValue(BigInt(fixed.epoch) === epoch - BigInt(offset) && (offset === 0 || fixed.full),
      'Retained windows must be contiguous and closed windows full');
    return fixed;
  }));
  const current = window(value.current_window, head.retention);
  requireValue(JSON.stringify(current) === JSON.stringify(windows[0]) &&
    windows.at(-1).epoch === head.retention.oldest_epoch, 'Current or oldest window differs from the authority');
  const saved = value.snapshots;
  record(saved, ['count', 'managed_count', 'gross_logical_bytes', 'limits']);
  const points = count(saved.count, 64, 'Retained-point count exceeds the persisted format');
  const managed = count(saved.managed_count, points, 'Managed points are not a retained subset');
  const gross = decimal(saved.gross_logical_bytes, true);
  requireValue(BigInt(gross) <= BigInt(points) * MAX_POINT_BYTES && BigInt(gross) % 4096n === 0n,
    'Retained-point gross bytes contradict page geometry');
  const limits = saved.limits === null ? null : snapshotLimits(saved.limits);
  requireValue((value.head_format >= 9) === (limits !== null), 'Snapshot policy differs from its HEAD format');
  if (limits === null) requireValue(points === 0, 'Legacy HEAD cannot retain snapshots');
  else requireValue(points <= limits.max_points && BigInt(gross) <= BigInt(limits.max_logical_bytes),
    'Retained points exceed their persisted snapshot policy');
  if (head.storage.terminal !== null) requireValue(points === 0, 'Terminal storage cannot retain snapshots');
  if (value.head_format < 9) requireValue((value.head_format === 8) === (head.owner_plan !== null),
    'Owner marker differs from its HEAD format');
  if (value.head_format < 8) requireValue((value.head_format === 6) === (head.storage.terminal === null),
    'Terminal storage differs from its HEAD format');
  const observation = { version: 1, status: head, head_format: value.head_format,
    current_window: current, windows,
    snapshots: Object.freeze({ count: points, managed_count: managed, gross_logical_bytes: gross, limits }),
    maintenance: null };
  if (value.head_format >= 10) observation.maintenance = maintenanceSlot(value.maintenance, observation);
  else requireValue(value.maintenance === null && managed === 0, 'Legacy HEAD cannot contain a maintenance policy');
  return Object.freeze(observation);
}

/** Bind the verified observation to the one original mutation, without retrying it. */
export function result(value, expectedScope, original) {
  const observed = status(value, expectedScope), slot = observed.maintenance, head = observed.status;
  requireValue(observed.head_format >= 10, 'Maintenance mutation returned a legacy HEAD');
  if (original.operation !== 'maintenance_advance') {
    const expected = original.operation === 'maintenance_accept' ? original.input.expected_head_serial : original.expected_head_serial;
    requireValue(BigInt(head.head_serial) === BigInt(expected) + 1n, 'Maintenance result changed the original HEAD condition');
  }
  if (original.operation === 'maintenance_configure') {
    requireValue(isDeepStrictEqual(slot.policy, original.policy) && slot.enabled === original.enabled &&
      BigInt(slot.policy_epoch) === (original.expected_policy_epoch === null ? 1n : BigInt(original.expected_policy_epoch) + 1n),
    'Maintenance configuration changed the proposed policy');
    if (original.initial_snapshot_limits !== null) requireValue(
      isDeepStrictEqual(observed.snapshots.limits, original.initial_snapshot_limits), 'Initial snapshot limits changed');
    if (original.adoption.kind === 'none') requireValue(slot.pending === null, 'Configuration invented an adopted intent');
    else {
      requireValue(slot.pending !== null, 'Configuration omitted the adopted storage intent');
      const adopted = original.adoption.kind === 'copy' ?
        slot.pending.work.kind === 'compact' && slot.pending.original.payload.plan_serial === original.adoption.plan_serial :
        slot.pending.work.kind === 'gc_page' && slot.pending.work.phase.kind === 'batch' &&
          slot.pending.work.phase.batch_serial === original.adoption.batch_serial;
      requireValue(adopted, 'Configuration adopted a different original storage operation');
    }
  } else if (original.operation === 'maintenance_accept') {
    requireValue(slot.pending !== null && isDeepStrictEqual(slot.pending.original.admission, original.input) &&
      slot.pending.reference.intent_serial === head.head_serial && slot.pending.original.accepted_revision === head.revision,
    'Maintenance accept changed the complete original admission');
  } else if (original.operation === 'maintenance_pause') {
    requireValue(slot.policy_epoch === original.policy_epoch && !slot.enabled, 'Maintenance pause changed policy or remained enabled');
  } else if (original.operation === 'maintenance_cancel') {
    const policyEpoch = original.target.kind === 'accepted' ? original.target.intent.policy_epoch : original.target.input.policy_epoch;
    requireValue(slot.policy_epoch === policyEpoch, 'Maintenance cancellation changed the original policy');
    requireValue(slot.pending === null && slot.last !== null && slot.last.terminal_serial === head.head_serial &&
      (!original.pause_after || !slot.enabled), 'Maintenance cancellation did not close its original admission');
    if (original.target.kind === 'accepted') requireValue(slot.last.outcome === 'cancelled_past_unknown' &&
      isDeepStrictEqual(slot.last.reference, original.target.intent), 'Maintenance cancellation changed the accepted intent');
    else requireValue(slot.last.outcome === 'cancelled_admission' &&
      slot.last.reference.intent_serial === head.head_serial &&
      slot.last.reference.policy_epoch === original.target.input.policy_epoch,
    'Maintenance admission cancellation changed its policy or skipped serial');
  } else {
    requireValue(original.operation === 'maintenance_advance', 'Unknown maintenance mutation result');
    requireValue(slot.policy_epoch === original.intent.policy_epoch, 'Continuation changed its original policy');
    if (slot.pending !== null) {
      requireValue(isDeepStrictEqual(slot.pending.reference, original.intent), 'Continuation changed the pending intent');
      const step = original.step.kind, work = slot.pending.work;
      const phase = step === 'compact_copy' ? work.kind === 'compact' && head.storage.plan.phase === 'sealed' :
        step === 'gc_discover' ? work.kind === 'gc_page' && work.phase.kind === 'batch' :
          step === 'owner_prepare' ? work.kind === 'owner_activate' &&
            (head.owner_plan === null || !ownerPending(head.owner_plan)) :
            step === 'owner_claim' && work.kind === 'owner_activate' && head.owner_plan !== null &&
              head.owner_plan.phase.kind === 'claimed' && head.owner_instance === original.step.expected_worker_instance;
      requireValue(phase, 'Continuation did not reach the requested original phase');
    } else {
      requireValue(!['compact_copy', 'owner_prepare', 'owner_claim'].includes(original.step.kind) &&
        slot.last !== null && slot.last.outcome === 'completed' && isDeepStrictEqual(slot.last.reference, original.intent),
      'Continuation omitted its exact completed intent');
      if (original.step.kind === 'owner_resume') requireValue(head.active && head.owner_plan !== null &&
        head.owner_plan.phase.kind === 'active' && head.owner_instance === original.step.expected_worker_instance,
      'Owner continuation did not activate its fixed worker');
      if (original.step.kind === 'retire_storage') requireValue(head.storage.terminal !== null,
        'Retirement did not publish its original storage barrier');
    }
  }
  return observed;
}
