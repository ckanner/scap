import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Client, ClientError } from '../src/client.js';
import * as wire from '../src/maintenance_wire.js';
import { A, OPTIONS, SCOPE, head, clone, script, failure } from './owner_fixture.js';
import { observed as ownerObservation } from './owner_plan_fixture.js';
import { metadata as configuredMetadata } from './maintenance_fixture.js';

const MAX_RESULT = 64n * 1024n * 1024n;
const client = (io) => new Client({ endpoint: A, token: OPTIONS.token, scope: SCOPE, principal: '7', fetch: io.fetch });
const invalid = (fn) => assert.throws(fn, (error) => error instanceof ClientError && error.code === 'INVALID');

test('HEAD11 preserves the complete HEAD10 maintenance observation and mutation contract', () => {
  const value = configuredMetadata(); value.head_format = 11;
  assert.deepEqual(wire.status(value, SCOPE), value);
  const paused = clone(value); paused.status.head_serial = '21'; paused.maintenance.enabled = false;
  assert.deepEqual(wire.result(paused, SCOPE, { operation: 'maintenance_pause',
    expected_head_serial: '20', policy_epoch: '4' }), paused);
  invalid(() => wire.status({ ...value, maintenance: null }, SCOPE));
  invalid(() => wire.status({ ...value, head_format: 12 }, SCOPE));
});
function metadata(format = 6) {
  const current = { epoch: '3', count: 0, result_bytes: '0', full: false };
  return { version: 1, status: head(), head_format: format,
    current_window: clone(current), windows: [current,
      { epoch: '2', count: 4096, result_bytes: '0', full: true },
      { epoch: '1', count: 4096, result_bytes: '0', full: true }],
    snapshots: { count: 0, managed_count: 0, gross_logical_bytes: '0',
      limits: format === 9 ? { max_points: 64, max_logical_bytes: '34359738368' } : null }, maintenance: null };
}
function mutate(change, supplied = metadata()) {
  const value = clone(supplied); change(value); invalid(() => wire.status(value, SCOPE));
}

test('maintenance status is one fresh ADMIN metadata call with complete immutable counts', async () => {
  const original = metadata(), io = script([original]), result = await client(io).maintenanceStatus();
  assert.deepEqual(result, original);
  assert.deepEqual(io.calls[0].body, { version: 1, scope: SCOPE, operation: 'maintenance_status' });
  assert.equal(io.calls.length, 1); assert.equal(io.calls[0].init.headers['x-scap-admission'], 'control');
  for (const value of [result, result.status, result.windows, ...result.windows, result.current_window, result.snapshots]) {
    assert.ok(Object.isFrozen(value));
  }
  const point = metadata(9); point.snapshots.count = 2; point.snapshots.gross_logical_bytes = '24576';
  const retained = wire.status(point, SCOPE);
  assert.deepEqual(retained, point); assert.ok(Object.isFrozen(retained.snapshots.limits));
  const empty = metadata(); empty.status.request_epoch = '1'; empty.windows = [clone(empty.current_window)];
  empty.windows[0].epoch = '1'; empty.current_window = clone(empty.windows[0]);
  assert.equal(wire.status(empty, SCOPE).windows.length, 1);
  const second = metadata(); second.status.request_epoch = '2'; second.windows = second.windows.slice(1);
  second.current_window = clone(second.windows[0]);
  assert.equal(wire.status(second, SCOPE).windows.length, 2);
});

test('maintenance result admission includes the maximum-result byte reserve at its exact edge', () => {
  const value = metadata(); value.status.retention.max_result_bytes = (MAX_RESULT + 1n).toString();
  const current = { epoch: '3', count: 1, result_bytes: '1', full: false };
  value.current_window = current; value.windows[0] = clone(current);
  assert.equal(wire.status(value, SCOPE).current_window.full, false);
  value.current_window.result_bytes = '2'; value.current_window.full = true; value.windows[0] = clone(value.current_window);
  assert.equal(wire.status(value, SCOPE).current_window.full, true);
  mutate((x) => { x.current_window.full = false; x.windows[0].full = false; }, value);
  const maximum = metadata(9); maximum.snapshots.count = 64;
  maximum.snapshots.gross_logical_bytes = (64n * 4294967294n * 4096n).toString();
  maximum.snapshots.limits.max_logical_bytes = maximum.snapshots.gross_logical_bytes;
  assert.equal(wire.status(maximum, SCOPE).snapshots.gross_logical_bytes, maximum.snapshots.gross_logical_bytes);
});

test('maintenance observations preserve legacy owner and terminal format requirements', () => {
  const terminal = metadata(7); terminal.status.lifecycle = 'deleted'; terminal.status.active = false;
  terminal.status.head_serial = '11'; terminal.status.storage.terminal = { serial: '11' };
  assert.deepEqual(wire.status(terminal, SCOPE), terminal);
  terminal.head_format = 9; terminal.snapshots.limits = { max_points: 0, max_logical_bytes: '0' };
  assert.deepEqual(wire.status(terminal, SCOPE), terminal);
  mutate((x) => { x.snapshots.count = 1; x.snapshots.limits.max_points = 1; }, terminal);
  const owner = metadata(8); owner.status = ownerObservation('active').status;
  assert.deepEqual(wire.status(owner, SCOPE), owner);
  mutate((x) => x.head_format = 6, owner);
  mutate((x) => x.head_format = 8);
  mutate((x) => x.head_format = 7);
  mutate((x) => x.head_format = 6, { ...terminal, snapshots: { count: 0, managed_count: 0, gross_logical_bytes: '0', limits: null } });
});

test('maintenance readers reject omitted windows, forged capacity, foreign authority and fabricated policy', () => {
  for (const change of [
    (x) => x.extra = 1, (x) => x.version = 2, (x) => x.head_format = 10,
    (x) => x.status.scope.tenant = '9', (x) => x.status.retention.max_result_bytes = '1',
    (x) => x.windows = {}, (x) => x.windows.pop(), (x) => x.windows[1].epoch = '1',
    (x) => x.windows[1] = { epoch: '2', count: 0, result_bytes: '0', full: false },
    (x) => x.current_window.epoch = '2', (x) => x.status.retention.oldest_epoch = '2',
    (x) => x.current_window.count = -1, (x) => x.current_window.count = 1.5,
    (x) => x.current_window.count = 4097, (x) => x.current_window.result_bytes = '1',
    (x) => { x.current_window.count = 4096; x.current_window.result_bytes = '268435457'; },
    (x) => x.current_window.full = true, (x) => x.current_window.full = 'false',
    (x) => x.snapshots.count = 65, (x) => x.snapshots.managed_count = 1,
    (x) => x.snapshots.gross_logical_bytes = '4096', (x) => x.snapshots.limits = {},
    (x) => x.snapshots.count = 1, (x) => x.maintenance = {},
    (x) => x.snapshots.limits = { max_points: 64, max_logical_bytes: '34359738368' },
  ]) mutate(change);
  for (const change of [
    (x) => x.snapshots.limits = null,
    (x) => { x.snapshots.count = 1; x.snapshots.limits.max_points = 0; },
    (x) => { x.snapshots.count = 1; x.snapshots.gross_logical_bytes = '4096'; x.snapshots.limits.max_logical_bytes = '0'; },
    (x) => { x.snapshots.count = 1; x.snapshots.gross_logical_bytes = '1'; },
    (x) => { x.snapshots.count = 1; x.snapshots.managed_count = 1; },
  ]) mutate(change, metadata(9));
});

test('maintenance read failures never mint mutation UNKNOWN or trigger an automatic retry', async () => {
  const transport = script([() => { throw new Error(OPTIONS.token); }]);
  await assert.rejects(client(transport).maintenanceStatus(), (error) => error.code === 'TRANSPORT' && error.outcome === undefined);
  assert.equal(transport.calls.length, 1);
  const denied = script([() => failure('DENIED', 403)]);
  await assert.rejects(client(denied).maintenanceStatus(), (error) => error.code === 'DENIED');
  assert.equal(denied.calls.length, 1);
  const invalidResult = script([{ ...metadata(), maintenance: {} }]);
  await assert.rejects(client(invalidResult).maintenanceStatus(), (error) => error.code === 'INVALID');
  assert.equal(invalidResult.calls.length, 1);
});
