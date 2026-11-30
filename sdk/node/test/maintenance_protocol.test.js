import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { Client, ClientError, UnknownError, createMaintenancePolicy, maintenancePolicyDigest } from '../src/client.js';
import * as protocol from '../src/maintenance_protocol.js';
import * as wire from '../src/maintenance_wire.js';
import { A, OPTIONS, script, failure } from './owner_fixture.js';
import { metadata, pending, terminal, configure, policy, rehash, retained, SCOPE, clone } from './maintenance_fixture.js';
import { marker } from './owner_plan_fixture.js';

const vectors = JSON.parse(readFileSync(new URL('./maintenance_vectors.json', import.meta.url), 'utf8'));
const invalid = (fn) => assert.throws(fn, (error) => error instanceof ClientError && error.code === 'INVALID');
const client = (io) => new Client({ endpoint: A, token: OPTIONS.token, scope: SCOPE, principal: '7', fetch: io.fetch });
const mutation = (source, change, recompute = true) => {
  const value = clone(source); change(value); if (recompute) rehash(value);
  invalid(() => wire.status(value, SCOPE));
};
function frozen(value) {
  if (value === null || typeof value !== 'object') return;
  assert.ok(Object.isFrozen(value));
  for (const child of Object.values(value)) frozen(child);
}

test('maintenance canonical bytes match fixed full-width and UTF-8 cross-language vectors', () => {
  assert.equal(JSON.stringify(createMaintenancePolicy(vectors.policy)), vectors.policy_json);
  assert.equal(maintenancePolicyDigest(vectors.policy), vectors.policy_digest);
  assert.equal(createHash('sha256').update(vectors.policy_preimage).digest('hex'), vectors.policy_digest);
  for (const vector of vectors.vectors) {
    assert.equal(JSON.stringify(protocol.original(vector.original)), vector.original_json);
    assert.equal(protocol.intentDigest(vector.scope, vector.policy_epoch, vector.intent_serial,
      vectors.policy_digest, vector.original), vector.intent_digest);
    assert.equal(createHash('sha256').update(vector.intent_preimage).digest('hex'), vector.intent_digest);
  }
  const wrongLabel = pending('capture');
  mutation(wrongLabel, (x) => x.maintenance.pending.original.payload.input.label = '维护-雪-\u2028');
});

test('maintenance policies retain exact nullable switches and reject implicit or unbounded budgets', () => {
  frozen(createMaintenancePolicy(policy()));
  const disabled = policy(); Object.assign(disabled, { capture_every_closed_windows: null, keep_last_managed_points: 0,
    compact_every_closed_windows: null, gc: false, sweep_interval_ms: '0', owner_policy_digest: null,
    activate_after_compaction: false, max_snapshot_attempts: '0', max_activation_attempts: '0' });
  assert.deepEqual(createMaintenancePolicy(disabled), disabled);
  for (const change of [
    (x) => delete x.creator, (x) => x.extra = true, (x) => x.version = 2, (x) => x.creator = 9,
    (x) => x.creator = '0', (x) => x.close_full = 1, (x) => x.capture_every_closed_windows = '0',
    (x) => x.keep_last_managed_points = 0, (x) => x.keep_last_managed_points = 65,
    (x) => x.keep_last_managed_points = 1.5, (x) => x.compact_every_closed_windows = '0',
    (x) => x.gc = null, (x) => x.sweep_interval_ms = '0', (x) => x.owner_policy_digest = 'A'.repeat(64),
    (x) => x.owner_policy_digest = null, (x) => x.activate_after_compaction = 'true',
    (x) => x.max_allocated_generations = '0', (x) => x.max_snapshot_attempts = '-1',
    (x) => x.max_activation_attempts = '01', (x) => x.step_timeout_ms = '30001',
    (x) => x.recovery_timeout_ms = '1800001', (x) => x.recovery_timeout_ms = '18446744073709551616',
  ]) { const value = policy(); change(value); invalid(() => createMaintenancePolicy(value)); }
  invalid(() => protocol.bounded({ bytes: 'x'.repeat(4096) }, 4096));
});

test('maintenance inputs are strict and completely copied before any transport', () => {
  for (const kind of ['close_full', 'capture', 'release', 'compact', 'gc_page', 'owner_activate', 'retire_storage']) {
    const value = pending(kind);
    assert.deepEqual(protocol.acceptInput(value.maintenance.pending.original.admission), value.maintenance.pending.original.admission);
    frozen(protocol.acceptInput(value.maintenance.pending.original.admission));
  }
  for (const adoption of [{ kind: 'none' }, { kind: 'copy', plan_serial: '18' }, { kind: 'sweep', batch_serial: '18' }]) {
    const input = configure(); input.adoption = adoption;
    assert.deepEqual(protocol.configureInput(input), input);
  }
  const input = configure(); input.expected_policy_epoch = '3'; input.initial_snapshot_limits = null;
  assert.deepEqual(protocol.configureInput(input), input);
  assert.deepEqual(protocol.pauseInput({ expected_head_serial: '20', policy_epoch: '4' }), { expected_head_serial: '20', policy_epoch: '4' });
  const intent = pending('close_full').maintenance.pending.reference;
  for (const kind of ['close_full', 'capture', 'release', 'compact_copy', 'compact_promote', 'gc_discover',
    'gc_dispose', 'owner_prepare', 'retire_storage', 'owner_claim', 'owner_resume']) {
    const step = { kind, ...(['owner_claim', 'owner_resume'].includes(kind) ? { expected_worker_instance: '100' } : {}) };
    assert.deepEqual(protocol.advanceInput({ intent, step }), { intent, step });
  }
  for (const target of [{ kind: 'accepted', intent }, { kind: 'admission', input: pending('close_full').maintenance.pending.original.admission }]) {
    const input = { expected_head_serial: target.kind === 'admission' ? '20' : '21', target, pause_after: false };
    assert.deepEqual(protocol.cancelInput(input), input);
  }
  for (const value of [pending('retire_storage', { named: true }), pending('retire_storage', { named: true, abort: true })]) {
    const original = value.maintenance.pending.original;
    assert.deepEqual(protocol.original(original), original);
  }
});

test('maintenance input unions reject foreign fields and unsupported phases before an HTTP call', () => {
  invalid(() => protocol.hash(null)); invalid(() => protocol.count(-1, 64));
  invalid(() => protocol.action({ kind: 'capture', source: { kind: 'direct' } }));
  invalid(() => protocol.action({ kind: 'unknown' }));
  invalid(() => protocol.retirement({ kind: 'direct', creation: {} }));
  invalid(() => protocol.retirement({ kind: 'unknown' }));
  const retired = pending('retire_storage', { named: true }).maintenance.pending.original.admission;
  for (const change of [(x) => x.mode = 'automatic', (x) => x.mode = 'unknown',
    (x) => x.action.source.deletion.kind = 'unknown',
    (x) => x.action.source.deletion.kind = 'abort',
    (x) => x.action.source.creation.name_hash = 'bad']) {
    const input = clone(retired); change(input); invalid(() => protocol.acceptInput(input));
  }
  for (const adoption of [{ kind: 'unknown' }, { kind: 'copy', batch_serial: '1' }, { kind: 'none', plan_serial: '1' }]) {
    const input = configure(); input.adoption = adoption; invalid(() => protocol.configureInput(input));
  }
  invalid(() => protocol.advanceStep({ kind: 'owner_resume' }));
  invalid(() => protocol.advanceStep({ kind: 'capture', expected_worker_instance: '1' }));
  invalid(() => protocol.advanceStep({ kind: 'unknown' }));
  invalid(() => protocol.cancelInput({ expected_head_serial: '1', target: { kind: 'unknown' }, pause_after: true }));
  invalid(() => protocol.cancelInput({ expected_head_serial: '21', target: { kind: 'admission',
    input: pending('close_full').maintenance.pending.original.admission }, pause_after: false }));
  invalid(() => protocol.work({ kind: 'gc_page', phase: { kind: 'unknown' } }));
  invalid(() => protocol.work({ kind: 'capture', phase: { kind: 'discover' } }));
  invalid(() => protocol.work({ kind: 'unknown' }));
  invalid(() => protocol.payload({ kind: 'unknown' }));
  invalid(() => protocol.payload({ ...pending('compact').maintenance.pending.original.payload, target: '1' }));
  invalid(() => protocol.payload({ ...pending('compact', { adopted: true }).maintenance.pending.original.payload,
    adoption: { adopted_from_format: 10, original_basis_hash: 'a'.repeat(64) } }));
});

test('every bounded maintenance kind and phase decodes to a deeply immutable full observation', () => {
  const cases = [metadata(), pending('close_full'), pending('capture'), pending('capture', { full: true }),
    pending('release'), pending('release', { mode: 'explicit' }), pending('compact'), pending('compact', { sealed: true }),
    pending('compact', { adopted: true }), pending('gc_page'), pending('gc_page', { batch: true }),
    pending('gc_page', { batch: true, settled: true }), pending('owner_activate'), pending('owner_activate', { claimed: true }),
    pending('retire_storage'), pending('retire_storage', { named: true }), pending('retire_storage', { named: true, abort: true })];
  for (const value of cases) {
    const decoded = wire.status(value, SCOPE);
    assert.deepEqual(decoded, value); frozen(decoded);
  }
  const explicit = pending('release', { mode: 'explicit' });
  explicit.maintenance.managed_snapshots = []; explicit.snapshots.managed_count = 0;
  assert.deepEqual(wire.status(explicit, SCOPE), explicit);
  const roundEnd = metadata(); roundEnd.maintenance.progress.gc.at_round_end = true;
  assert.deepEqual(wire.status(roundEnd, SCOPE), roundEnd);
  const after = metadata(); after.maintenance.progress.gc.after = 'f'.repeat(64);
  assert.deepEqual(wire.status(after, SCOPE), after);
});

test('maintenance progress and managed references cannot exceed or contradict the complete slot', () => {
  for (const change of [
    (x) => x.maintenance = null, (x) => x.maintenance.extra = 1, (x) => x.maintenance.version = 2,
    (x) => x.maintenance.policy_epoch = '21', (x) => x.maintenance.issued_through = '21',
    (x) => x.maintenance.progress.closed_through_epoch = '3',
    (x) => x.maintenance.progress.captured_through_epoch = '4',
    (x) => x.maintenance.progress.compacted_through_epoch = '3',
    (x) => x.maintenance.progress.snapshot_attempts = '65',
    (x) => x.maintenance.progress.activation_attempts = '33',
    (x) => x.maintenance.progress.gc.round = '21', (x) => x.maintenance.progress.gc.through_generation = '2',
    (x) => x.maintenance.progress.gc.generation = '2',
    (x) => { x.maintenance.progress.gc.at_round_end = true; x.maintenance.progress.gc.after = 'a'.repeat(64); },
    (x) => x.maintenance.managed_snapshots = {}, (x) => x.maintenance.managed_snapshots = Array(65).fill(retained()),
    (x) => x.maintenance.managed_snapshots = [retained()],
    (x) => x.maintenance.policy.keep_last_managed_points = 64,
  ]) mutation(metadata(), change, false);
  mutation(metadata(), (x) => x.maintenance.policy_digest = 'f'.repeat(64), false);
  const managed = pending('release');
  mutation(managed, (x) => x.maintenance.managed_snapshots[0].capture_serial = '22');
  mutation(managed, (x) => {
    x.maintenance.managed_snapshots.push(clone(x.maintenance.managed_snapshots[0]));
    x.snapshots.count = 2; x.snapshots.managed_count = 2;
  });
  mutation(managed, (x) => {
    x.maintenance.managed_snapshots.push({ ...retained(), capture_serial: '16' });
    x.snapshots.count = 2; x.snapshots.managed_count = 2;
  });
  mutation(pending('compact'), (x) => x.maintenance.policy.max_allocated_generations = '1');
  mutation(pending('compact'), (x) => x.maintenance.pending = null);
});

test('maintenance original hash and immutable admission are checked independently of changing phase', () => {
  for (const change of [
    (x) => x.maintenance.pending.reference.policy_epoch = '3',
    (x) => x.maintenance.pending.reference.intent_serial = '20',
    (x) => x.maintenance.pending.original.admission.expected_head_serial = '19',
    (x) => x.maintenance.pending.original.admission.policy_epoch = '3',
    (x) => x.maintenance.pending.original.accepted_revision = '11',
    (x) => x.maintenance.pending.original.admission.action = { kind: 'capture' },
    (x) => x.maintenance.pending.work.kind = 'capture',
    (x) => x.maintenance.pending.original.payload.request_epoch = '2',
    (x) => x.maintenance.pending.original.payload.window.epoch = '2',
    (x) => x.maintenance.pending.original.payload.window.count = 4095,
    (x) => x.maintenance.pending.original.payload.retention.max_entries = 4095,
    (x) => x.maintenance.pending.original.payload.retention.max_result_bytes = '1',
    (x) => x.maintenance.pending.original.payload.window.result_bytes = '268435457',
    (x) => x.maintenance.pending.original.payload.nonce = '22',
  ]) mutation(pending('close_full'), change);
  mutation(pending('close_full'), (x) => x.maintenance.pending.reference.intent_hash = 'f'.repeat(64), false);
  mutation(pending('close_full'), (x) => {
    x.status.owner_plan = pending('owner_activate', { claimed: true }).status.owner_plan;
    x.status.revision = '11'; x.status.head_serial = '22'; x.status.active = false;
    x.status.transition = { revision: '11', nonce: '21' };
  });
});

test('capture and release preserve exact point identity and full-window trigger meaning', () => {
  for (const change of [
    (x) => x.maintenance.pending.original.payload.input.creator = '8',
    (x) => x.maintenance.pending.original.payload.input.operation = '22',
    (x) => x.maintenance.pending.original.payload.input.expected_revision = '9',
    (x) => x.maintenance.pending.original.payload.input.expected_head_serial = '22',
    (x) => x.maintenance.pending.original.payload.point.source_revision = '9',
    (x) => x.maintenance.pending.original.payload.point.sequence = '1',
    (x) => x.maintenance.pending.original.payload.input.label = 'maintenance:4:22',
    (x) => x.maintenance.pending.original.payload.trigger_epoch = '3',
    (x) => x.maintenance.pending.original.payload.limits.max_points = 63,
    (x) => x.maintenance.progress.snapshot_attempts = '0',
  ]) mutation(pending('capture'), change);
  mutation(pending('capture', { full: true }), (x) => x.maintenance.pending.original.payload.trigger_epoch = null);
  mutation(pending('release'), (x) => {
    x.maintenance.pending.original.payload.reference.operation = '13';
    x.maintenance.pending.original.admission.action.reference.operation = '13';
  });
  mutation(pending('release', { mode: 'explicit' }), (x) => {
    x.maintenance.managed_snapshots = []; Object.assign(x.snapshots, { count: 0, managed_count: 0, gross_logical_bytes: '0' });
  });
});

test('COPY sweep activation and retirement observations bind their own exact original work', () => {
  for (const change of [
    (x) => x.maintenance.pending.original.payload.plan_serial = '20',
    (x) => x.maintenance.pending.original.payload.source = '2',
    (x) => x.maintenance.pending.original.payload.target = '3',
    (x) => x.maintenance.pending.original.payload.trigger_epoch = '3',
  ]) mutation(pending('compact'), change);
  mutation(pending('compact', { adopted: true }), (x) => {
    x.status.storage.plan.serial = '21'; x.maintenance.pending.original.payload.plan_serial = '21';
  });
  mutation(pending('gc_page'), (x) => x.maintenance.pending.original.payload.cursor.after = 'a'.repeat(64));
  mutation(pending('gc_page', { batch: true }), (x) => x.maintenance.pending.work.phase = { kind: 'discover' });
  mutation(pending('gc_page', { batch: true }), (x) => x.maintenance.pending.work.phase.batch_serial = '21');
  for (const change of [
    (x) => x.status.active = true, (x) => x.maintenance.pending.original.payload.input.mode = 'takeover',
    (x) => x.maintenance.pending.original.payload.input.target_worker = '200',
    (x) => x.maintenance.pending.original.payload.owner_policy_digest = 'a'.repeat(64),
    (x) => x.maintenance.pending.original.payload.input.nonces.claim = '25',
    (x) => x.maintenance.progress.activation_attempts = '0',
  ]) mutation(pending('owner_activate'), change);
  mutation(pending('owner_activate', { claimed: true }), (x) => x.status.owner_plan.reference.operation = '20');
  mutation(pending('retire_storage'), (x) => x.status.lifecycle = 'ready');
  mutation(pending('retire_storage'), (x) => {
    x.status.head_serial = '22'; x.status.storage.terminal = { serial: '22' };
  });
});

test('terminal receipts are bounded observations and cannot replace a different pending identity', () => {
  for (const outcome of ['completed', 'cancelled_past_unknown']) {
    const value = terminal(pending('capture'), outcome);
    assert.deepEqual(wire.status(value, SCOPE), value);
    for (const change of [
      (x) => x.maintenance.last.outcome = 'unknown',
      (x) => x.maintenance.last.reference.policy_epoch = '5',
      (x) => x.maintenance.last.reference.intent_serial = '22',
      (x) => x.maintenance.last.terminal_serial = '23',
      (x) => x.maintenance.last.terminal_serial = '21',
    ]) mutation(value, change);
  }
  const skipped = metadata(); skipped.maintenance.issued_through = '19';
  skipped.maintenance.last = { reference: { policy_epoch: '4', intent_serial: '19', intent_hash: 'f'.repeat(64) },
    terminal_serial: '19', outcome: 'cancelled_admission' };
  assert.deepEqual(wire.status(skipped, SCOPE), skipped);
  mutation(skipped, (x) => x.maintenance.last.terminal_serial = '20');
  const next = pending('capture'); next.maintenance.last = clone(skipped.maintenance.last);
  assert.deepEqual(wire.status(next, SCOPE), next);
  mutation(next, (x) => { x.maintenance.last.reference.intent_serial = '21'; x.maintenance.last.terminal_serial = '21'; });
});

test('maintenance operations send one original POST with fixed fields and the exact step lane', async () => {
  const configured = metadata(), paused = metadata(); paused.maintenance.enabled = false;
  const accepted = pending('capture'), copied = pending('compact', { sealed: true });
  const cancelled = terminal(pending('capture'), 'cancelled_past_unknown'); cancelled.maintenance.enabled = false;
  const operations = [
    ['maintenanceConfigure', configure(configured), configured, 'maintenance_configure', 'control'],
    ['maintenanceAccept', accepted.maintenance.pending.original.admission, accepted, 'maintenance_accept', 'control'],
    ['maintenanceAdvance', { intent: copied.maintenance.pending.reference, step: { kind: 'compact_copy' } }, copied, 'maintenance_advance', 'recovery'],
    ['maintenancePause', { expected_head_serial: '19', policy_epoch: '4' }, paused, 'maintenance_pause', 'control'],
    ['maintenanceCancel', { expected_head_serial: '21', target: { kind: 'accepted', intent: cancelled.maintenance.last.reference }, pause_after: true },
      cancelled, 'maintenance_cancel', 'control'],
  ];
  for (const [method, input, returned, operation, lane] of operations) {
    const io = script([returned]); assert.deepEqual(await client(io)[method](input), returned);
    assert.equal(io.calls.length, 1);
    assert.equal(io.calls[0].init.headers['x-scap-admission'], lane);
    assert.deepEqual(io.calls[0].body, { version: 1, scope: SCOPE, operation,
      ...(method === 'maintenanceAccept' ? { input } : input) });
  }
  for (const step of ['owner_prepare', 'gc_discover', 'gc_dispose', 'owner_resume']) {
    const source = step.startsWith('owner') ? pending('owner_activate') : pending('gc_page', { batch: true });
    const input = { intent: source.maintenance.pending.reference,
      step: { kind: step, ...(step === 'owner_resume' ? { expected_worker_instance: '100' } : {}) } };
    const returned = ['owner_resume', 'gc_dispose'].includes(step) ? terminal(source) : source;
    if (step === 'owner_resume') {
      const owner = marker('active', source.maintenance.pending.original.payload.input);
      Object.assign(returned.status, { active: true, revision: owner.phase.revision, head_serial: owner.phase.head_serial,
        owner_plan: owner, transition: { revision: owner.phase.revision, nonce: owner.phase.nonce } });
      returned.maintenance.last.terminal_serial = owner.phase.head_serial;
      returned.maintenance.progress.need_activation = false;
    }
    const io = script([returned]); await client(io).maintenanceAdvance(input);
    assert.equal(io.calls[0].init.headers['x-scap-admission'], step === 'owner_prepare' ? 'control' : 'recovery');
  }
});

test('maintenance UNKNOWN retains the entire copied original call and never invents an owner input', async () => {
  const accepted = pending('close_full'), intent = accepted.maintenance.pending.reference;
  const operations = [
    ['maintenanceConfigure', configure(), 'maintenance_configure'],
    ['maintenanceAccept', accepted.maintenance.pending.original.admission, 'maintenance_accept'],
    ['maintenanceAdvance', { intent, step: { kind: 'close_full' } }, 'maintenance_advance'],
    ['maintenancePause', { expected_head_serial: '20', policy_epoch: '4' }, 'maintenance_pause'],
    ['maintenanceCancel', { expected_head_serial: '21', target: { kind: 'accepted', intent }, pause_after: false }, 'maintenance_cancel'],
  ];
  for (const [method, input, operation] of operations) {
    const io = script([() => { throw new Error(OPTIONS.token); }]);
    await assert.rejects(client(io)[method](input), (error) => {
      assert.ok(error instanceof UnknownError); assert.equal(error.reference.ownerInput, undefined);
      assert.deepEqual(error.reference.maintenanceInput, { operation, ...(method === 'maintenanceAccept' ? { input } : input) });
      frozen(error.reference.maintenanceInput);
      if (method === 'maintenanceAdvance') {
        assert.deepEqual(error.reference.maintenanceIntent, intent);
        assert.deepEqual(error.reference.maintenanceStep, input.step);
      }
      assert.ok(!JSON.stringify(error).includes(OPTIONS.token)); return true;
    });
    assert.equal(io.calls.length, 1);
  }
  const mutable = configure(), saved = clone(mutable), io = script([() => { throw new Error('lost'); }]);
  const attempt = client(io).maintenanceConfigure(mutable); mutable.policy.creator = '99';
  await assert.rejects(attempt, (error) => error.reference.maintenanceInput.policy.creator === saved.policy.creator);
  const denied = script([() => failure('DENIED', 403)]);
  await assert.rejects(client(denied).maintenanceConfigure(configure()), (error) => error.code === 'DENIED');
  assert.equal(denied.calls.length, 1);
});

test('maintenance mutation response checks preserve original conditions and exact selected identity', async () => {
  const source = metadata(), input = configure(source);
  for (const change of [(x) => x.status.head_serial = '21', (x) => x.maintenance.enabled = false,
    (x) => x.maintenance.policy.creator = '8']) {
    const value = clone(source); change(value); rehash(value);
    invalid(() => wire.result(value, SCOPE, { operation: 'maintenance_configure', ...input }));
  }
  const accepted = pending('capture');
  const wrongInput = clone(accepted.maintenance.pending.original.admission); wrongInput.mode = 'automatic';
  invalid(() => wire.result(accepted, SCOPE, { operation: 'maintenance_accept', input: wrongInput }));
  invalid(() => wire.result(metadata(), SCOPE, { operation: 'maintenance_pause', expected_head_serial: '19', policy_epoch: '4' }));
  const completed = terminal(accepted), advanced = { operation: 'maintenance_advance', intent: accepted.maintenance.pending.reference,
    step: { kind: 'capture' } };
  assert.deepEqual(wire.result(completed, SCOPE, advanced), completed);
  invalid(() => wire.result(completed, SCOPE, { ...advanced, intent: { ...advanced.intent, intent_hash: 'f'.repeat(64) } }));
  invalid(() => wire.result(accepted, SCOPE, { ...advanced, intent: { ...advanced.intent, policy_epoch: '3' } }));
  invalid(() => wire.result(accepted, SCOPE, { ...advanced, intent: { ...advanced.intent, intent_hash: 'f'.repeat(64) } }));
  invalid(() => wire.result(completed, SCOPE, { operation: 'unknown', expected_head_serial: '21' }));
});

test('configuration binds the exact next epoch and the selected legacy COPY or sweep adoption', () => {
  const first = metadata(); first.maintenance.policy_epoch = '1';
  assert.deepEqual(protocol.configureInput({ ...configure(first), initial_snapshot_limits: first.snapshots.limits }),
    { ...configure(first), initial_snapshot_limits: first.snapshots.limits });
  const firstInput = { operation: 'maintenance_configure', ...configure(first), initial_snapshot_limits: first.snapshots.limits };
  assert.deepEqual(wire.result(first, SCOPE, firstInput), first);
  invalid(() => wire.result(first, SCOPE, { ...firstInput, initial_snapshot_limits: { ...first.snapshots.limits, max_points: 63 } }));
  invalid(() => wire.result(metadata(), SCOPE, { ...firstInput, initial_snapshot_limits: null }));
  invalid(() => wire.result(metadata(), SCOPE, { operation: 'maintenance_configure', ...configure(), expected_policy_epoch: '2' }));
  for (const kind of ['copy', 'sweep']) {
    const value = kind === 'copy' ? pending('compact', { adopted: true }) : pending('gc_page', { batch: true });
    value.status.head_serial = '21'; value.maintenance.policy_epoch = '1';
    value.maintenance.pending.reference.policy_epoch = '1';
    value.maintenance.pending.original.admission.policy_epoch = '1';
    value.maintenance.pending.original.admission.mode = 'explicit';
    if (kind === 'sweep') {
      value.status.storage.sweep.serial = '18'; value.maintenance.pending.work.phase.batch_serial = '18';
    }
    rehash(value);
    const adoption = kind === 'copy' ? { kind, plan_serial: '18' } : { kind, batch_serial: '18' };
    const input = { operation: 'maintenance_configure', ...configure(value), adoption };
    assert.deepEqual(wire.result(value, SCOPE, input), value);
    invalid(() => wire.result(value, SCOPE, { ...input, adoption: { kind: 'none' } }));
    const wrong = kind === 'copy' ? { kind, plan_serial: '17' } : { kind, batch_serial: '17' };
    invalid(() => wire.result(value, SCOPE, { ...input, adoption: wrong }));
    const absent = clone(value); absent.maintenance.pending = null;
    absent.status.storage.plan = null; absent.status.storage.sweep = null;
    invalid(() => wire.result(absent, SCOPE, input));
  }
  const legacy = metadata(); legacy.head_format = 9; legacy.maintenance = null;
  invalid(() => wire.result(legacy, SCOPE, { operation: 'maintenance_configure', ...configure() }));
});

test('admission cancellation fences the original serial and keeps a distinct terminal outcome', () => {
  const accepted = pending('close_full'), value = clone(accepted), intent = accepted.maintenance.pending;
  value.maintenance.pending = null;
  value.maintenance.last = { reference: clone(intent.reference), terminal_serial: '21', outcome: 'cancelled_admission' };
  const input = { operation: 'maintenance_cancel', expected_head_serial: '20',
    target: { kind: 'admission', input: intent.original.admission }, pause_after: false };
  assert.deepEqual(wire.result(value, SCOPE, input), value);
  invalid(() => wire.result(value, SCOPE, { ...input, pause_after: true }));
  invalid(() => wire.result(value, SCOPE, { ...input, target: { kind: 'admission',
    input: { ...intent.original.admission, policy_epoch: '3' } } }));
  const wrong = terminal(accepted), wrongInput = { ...input, expected_head_serial: '21' };
  invalid(() => wire.result(wrong, SCOPE, wrongInput));
  invalid(() => wire.result(wrong, SCOPE, { ...wrongInput, target: { kind: 'accepted', intent: intent.reference } }));
  const cancelled = terminal(accepted, 'cancelled_past_unknown');
  assert.deepEqual(wire.result(cancelled, SCOPE, { ...wrongInput, target: { kind: 'accepted', intent: intent.reference } }), cancelled);
  const movedPolicy = clone(cancelled); movedPolicy.maintenance.policy_epoch = '5';
  invalid(() => wire.result(movedPolicy, SCOPE, { ...wrongInput, target: { kind: 'accepted', intent: intent.reference } }));
});

test('continuation response is bound to the requested stage and fixed activation worker', () => {
  const claimed = pending('owner_activate', { claimed: true });
  const ownerInput = { operation: 'maintenance_advance', intent: claimed.maintenance.pending.reference,
    step: { kind: 'owner_claim', expected_worker_instance: '100' } };
  assert.deepEqual(wire.result(claimed, SCOPE, ownerInput), claimed);
  invalid(() => wire.result(claimed, SCOPE, { ...ownerInput, step: { kind: 'owner_claim', expected_worker_instance: '200' } }));
  invalid(() => wire.result(claimed, SCOPE, { ...ownerInput, step: { kind: 'owner_prepare' } }));
  invalid(() => wire.result(pending('owner_activate'), SCOPE, ownerInput));
  const copied = pending('compact');
  const copyInput = { operation: 'maintenance_advance', intent: copied.maintenance.pending.reference, step: { kind: 'compact_copy' } };
  invalid(() => wire.result(copied, SCOPE, copyInput));
  invalid(() => wire.result(terminal(copied), SCOPE, copyInput));
  for (const [source, step] of [[pending('capture'), 'capture'], [pending('gc_page'), 'gc_discover']]) {
    const input = { operation: 'maintenance_advance', intent: source.maintenance.pending.reference, step: { kind: step } };
    invalid(() => wire.result(source, SCOPE, input));
    assert.deepEqual(wire.result(terminal(source), SCOPE, input), terminal(source));
  }
  const retired = pending('retire_storage'), terminalRetired = terminal(retired);
  const retirement = { operation: 'maintenance_advance', intent: retired.maintenance.pending.reference, step: { kind: 'retire_storage' } };
  invalid(() => wire.result(terminalRetired, SCOPE, retirement));
  terminalRetired.status.storage.terminal = { serial: terminalRetired.status.head_serial };
  assert.deepEqual(wire.result(terminalRetired, SCOPE, retirement), terminalRetired);
  const inactive = terminal(pending('owner_activate'));
  invalid(() => wire.result(inactive, SCOPE, { operation: 'maintenance_advance', intent: inactive.maintenance.last.reference,
    step: { kind: 'owner_resume', expected_worker_instance: '100' } }));
});

test('visible capture reservations and original owner markers remain mandatory at numeric edges', () => {
  mutation(metadata(), (x) => x.maintenance.progress.closed_through_epoch = '1');
  mutation(pending('capture'), (x) => {
    x.snapshots.count = 64; x.snapshots.gross_logical_bytes = '524288';
  });
  mutation(pending('capture'), (x) => {
    x.snapshots.limits.max_logical_bytes = '4096';
    x.maintenance.pending.original.payload.limits.max_logical_bytes = '4096';
  });
  const cancelling = pending('owner_activate', { claimed: true });
  cancelling.status.owner_plan = marker('cancelling', cancelling.maintenance.pending.original.payload.input);
  cancelling.status.transition.nonce = '22';
  assert.deepEqual(wire.status(cancelling, SCOPE), cancelling);
  mutation(cancelling, (x) => { x.status.owner_plan.phase.nonce = '25'; x.status.transition.nonce = '25'; });
  mutation(pending('owner_activate', { claimed: true }), (x) => {
    x.status.head_serial = '23';
    x.status.owner_plan.admission.head_serial = '23'; x.status.owner_plan.phase.head_serial = '23';
  });
  const edge = metadata(); edge.status.head_serial = '18446744073709551612';
  assert.deepEqual(wire.status(edge, SCOPE), edge);
  mutation(edge, (x) => x.status.head_serial = '18446744073709551613');
});
