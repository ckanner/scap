/** Strict management observations. Reading metadata never grants a mutation capability. */
import { record, requireValue, decimal, status as databaseStatus } from './wire.js';
import { limits as snapshotLimits } from './snapshot_wire.js';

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
  requireValue(value.version === 1 && [6, 7, 8, 9].includes(value.head_format), 'Unsupported maintenance metadata version');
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
  requireValue((value.head_format === 9) === (limits !== null), 'Snapshot policy differs from its HEAD format');
  if (limits === null) requireValue(points === 0, 'Legacy HEAD cannot retain snapshots');
  else requireValue(points <= limits.max_points && BigInt(gross) <= BigInt(limits.max_logical_bytes),
    'Retained points exceed their persisted snapshot policy');
  if (head.storage.terminal !== null) requireValue(points === 0, 'Terminal storage cannot retain snapshots');
  if (value.head_format < 9) requireValue((value.head_format === 8) === (head.owner_plan !== null),
    'Owner marker differs from its HEAD format');
  if (value.head_format < 8) requireValue((value.head_format === 6) === (head.storage.terminal === null),
    'Terminal storage differs from its HEAD format');
  requireValue(value.maintenance === null && managed === 0, 'Legacy HEAD cannot contain a maintenance policy');
  return Object.freeze({ version: 1, status: head, head_format: value.head_format,
    current_window: current, windows,
    snapshots: Object.freeze({ count: points, managed_count: managed, gross_logical_bytes: gross, limits }),
    maintenance: null });
}
