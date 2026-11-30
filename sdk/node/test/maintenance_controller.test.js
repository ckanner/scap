import { test } from 'node:test';
import assert from 'node:assert/strict';
import { performance } from 'node:perf_hooks';
import { OwnerController } from '../src/controller.js';
import { MaintenanceDriver } from '../src/maintenance_controller.js';
import { maintenanceConfiguration, extendsMaintenance } from '../src/maintenance_controller_policy.js';
import { policy as ownerPolicy } from './controller_policy.test.js';
import { metadata, pending, terminal, rehash, clone } from './maintenance_fixture.js';
import { A, B, OPTIONS, script, failure } from './owner_fixture.js';
import { marker, observed, prepared } from './owner_plan_fixture.js';

const missing = () => failure('MISSING', 409);
const lost = () => { throw new Error('synthetic credential must not enter the report'); };
const clock = (t) => { let now = 0; t.mock.method(performance, 'now', () => now); return (next) => { now = next; }; };
function managed(value, owner, policyChanges = {}) {
  Object.assign(value.maintenance.policy, { owner_policy_digest: owner.digest }, policyChanges);
  if (value.maintenance.pending?.original.payload.kind === 'owner_activate') {
    value.maintenance.pending.original.payload.owner_policy_digest = value.maintenance.policy.owner_policy_digest;
  }
  return rehash(value);
}
const quiet = { close_full: false, capture_every_closed_windows: null, keep_last_managed_points: 0,
  compact_every_closed_windows: null, gc: false };
function setup(value, replies, p = ownerPolicy(), options = {}) {
  const io = script(replies), c = new OwnerController({ policy: p, token: OPTIONS.token, fetch: io.fetch,
    maintenance: { policy: value.maintenance.policy }, ...options });
  return { c, io };
}
function before(value) {
  const base = clone(value), kind = base.maintenance.pending.work.kind;
  base.status.head_serial = '20'; base.maintenance.issued_through = '0'; base.maintenance.pending = null;
  if (kind === 'capture') base.maintenance.progress.snapshot_attempts = '0';
  if (kind === 'compact') { base.status.active = true; base.status.storage.plan = null; base.status.storage.allocated_through = '1'; }
  if (kind === 'owner_activate') base.maintenance.progress.activation_attempts = '0';
  return base;
}
function active(value) {
  const next = terminal(value), owner = marker('active', value.maintenance.pending.original.payload.input);
  Object.assign(next.status, { active: true, revision: owner.phase.revision, head_serial: owner.phase.head_serial,
    owner_plan: owner, transition: { revision: owner.phase.revision, nonce: owner.phase.nonce } });
  next.maintenance.last.terminal_serial = owner.phase.head_serial; next.maintenance.progress.need_activation = false;
  return next;
}
function ownerObservation(value, state) {
  const result = observed(state, value.maintenance.pending.original.payload.input);
  result.status = clone(value.status);
  return result;
}

test('one shared Scope tick accepts and completes a full window with one mutation and no SQL', async (t) => {
  const now = clock(t), p = ownerPolicy(), accepted = managed(pending('close_full'), p), base = before(accepted);
  const ended = terminal(accepted), { c, io } = setup(base, [base, base.status, accepted, accepted, ended], p);
  let report = await c.tick();
  assert.equal(report.state, 'maintenance_pending'); assert.equal(report.workDomain, 'maintenance');
  assert.equal(report.httpCalls, 3); assert.equal(report.mutations, 1); assert.equal(c.needsRecovery, false);
  assert.deepEqual(report.maintenance, accepted); now(5000);
  report = await c.tick(); assert.equal(report.state, 'maintenance_observed');
  assert.deepEqual(io.calls.map(({ body }) => body.operation), ['maintenance_status', 'status', 'maintenance_accept', 'maintenance_status', 'maintenance_advance']);
  assert.equal(io.calls[2].body.input.mode, 'automatic'); assert.equal(io.calls[4].body.step.kind, 'close_full');
  await c.close();
});

test('a new process resumes current COPY and GC only after the shared recovery grant', async (t) => {
  const now = clock(t), p = ownerPolicy();
  for (const [kind, options, step] of [['compact', {}, 'compact_copy'], ['gc_page', {}, 'gc_discover'], ['gc_page', { batch: true }, 'gc_dispose']]) {
    now(0); const original = managed(pending(kind, options), p);
    const returned = step === 'compact_copy' ? managed(pending('compact', { sealed: true }), p) :
      step === 'gc_discover' ? managed(pending('gc_page', { batch: true }), p) : terminal(original);
    const { c, io } = setup(original, [original, original, returned], p);
    const first = await c.tick(); assert.equal(first.reason, 'RECOVERY_REQUIRES_NEXT_TICK_BUDGET');
    assert.equal(first.mutations, 0); assert.equal(c.recoveryClass, 'maintenance'); now(5000);
    const second = await c.tick(); assert.equal(second.recoveryBudget, true); assert.equal(second.mutations, 1);
    assert.equal(io.calls.at(-1).body.step.kind, step); assert.equal(io.calls.at(-1).init.headers['x-scap-admission'], 'recovery');
    await c.close();
  }
  now(0); const sealed = managed(pending('compact', { sealed: true }), p), promoted = terminal(sealed);
  promoted.status.storage.active_generation = '2'; promoted.maintenance.progress.compacted_through_epoch = '2';
  promoted.maintenance.progress.need_activation = true;
  const { c, io } = setup(sealed, [sealed, promoted], p);
  assert.equal((await c.tick()).mutations, 1); assert.equal(io.calls[1].body.step.kind, 'compact_promote'); await c.close();
});

test('UNKNOWN accepts keep the full original proposal and a foreign first winner is separately observed', async (t) => {
  const now = clock(t), p = ownerPolicy(), accepted = managed(pending('close_full'), p), base = before(accepted);
  const { c, io } = setup(base, [base, base.status, lost, base, accepted], p);
  const first = await c.tick(); assert.equal(first.state, 'unknown'); assert.equal(first.pastUnknown, true);
  assert.equal(JSON.parse(first.lastUncertainCall.request).input.expected_head_serial, '20');
  assert.ok(!JSON.stringify(first).includes(OPTIONS.token)); now(5000);
  const second = await c.tick(); assert.equal(second.pastUnknown, true);
  assert.deepEqual(io.calls[2].body, io.calls[4].body); await c.close();
  now(0); const winner = managed(pending('capture', { full: true }), p);
  const other = setup(base, [base, base.status, lost, winner, winner, terminal(winner)], p);
  await other.c.tick(); now(5000);
  const changed = await other.c.tick(); assert.equal(changed.reason, 'OTHER_FIRST_WINNER'); assert.equal(changed.mutations, 0);
  now(10000); assert.equal((await other.c.tick()).pastUnknown, true);
  assert.equal(other.io.calls.at(-1).body.step.kind, 'capture'); await other.c.close();
  now(0); const fenced = terminal(accepted), old = setup(base, [base, base.status, lost, fenced], p);
  await old.c.tick(); now(5000); assert.equal((await old.c.tick()).reason, 'PAST_ADMISSION_FENCED_OUTCOME_UNKNOWN'); await old.c.close();
});

test('current approved policy is mandatory and a pause preserves continuation of an already accepted intent', async () => {
  const p = ownerPolicy(), value = managed(metadata(), p, quiet);
  const foreign = clone(value); foreign.maintenance.policy.creator = '8'; rehash(foreign);
  const legacy = clone(value); legacy.head_format = 9; legacy.maintenance = null;
  for (const [reply, reason] of [[foreign, 'FOREIGN_MAINTENANCE_POLICY'], [legacy, 'MAINTENANCE_NOT_CONFIGURED']]) {
    const { c } = setup(value, [reply], p); const report = await c.tick();
    assert.equal(report.reason, reason); assert.equal(report.mutations, 0); await c.close();
  }
  const next = clone(value.maintenance.policy); next.creator = '8';
  const old = setup(value, [value], p, { maintenance: { policy: next, previousPolicies: [value.maintenance.policy] } });
  assert.equal((await old.c.tick()).reason, 'STORED_MAINTENANCE_POLICY_NOT_CURRENT'); await old.c.close();
  const stopped = managed(pending('capture'), p); stopped.maintenance.enabled = false;
  const continuation = setup(stopped, [stopped, terminal(stopped)], p);
  assert.equal((await continuation.c.tick()).mutations, 1); await continuation.c.close();
  value.maintenance.enabled = false;
  const paused = setup(value, [value, value.status], p);
  assert.equal((await paused.c.tick()).state, 'healthy'); await paused.c.close();
});

test('automatic retirement is blocked but an original explicit RetireStorage intent resumes unchanged', async () => {
  const p = ownerPolicy(), accepted = managed(pending('retire_storage'), p), base = before(accepted);
  const blocked = setup(base, [base], p);
  assert.equal((await blocked.c.tick()).reason, 'BLOCKED_NEEDS_RETIRE_DECISION'); await blocked.c.close();
  const ended = terminal(accepted); ended.status.storage.terminal = { serial: ended.status.head_serial };
  const resumed = setup(accepted, [accepted, ended], p);
  assert.equal((await resumed.c.tick()).mutations, 1);
  assert.equal(resumed.io.calls[1].body.step.kind, 'retire_storage');
  assert.equal(resumed.io.calls.some(({ body }) => body.operation === 'maintenance_accept'), false); await resumed.c.close();
  const maintenance = managed(metadata(), p); maintenance.status.lifecycle = 'maintenance'; maintenance.status.active = false;
  const lifecycle = setup(maintenance, [maintenance], p);
  assert.equal((await lifecycle.c.tick()).reason, 'MAINTENANCE_LIFECYCLE'); await lifecycle.c.close();
});

test('capture capacity and cumulative policy costs block admission without silently releasing a point', async () => {
  const p = ownerPolicy(), full = managed(pending('capture', { full: true }), p), base = before(full);
  for (const [change, reason] of [
    [(x) => x.maintenance.policy.max_snapshot_attempts = '0', 'POLICY_LIMIT'],
    [(x) => x.snapshots.count = 64, 'SNAPSHOT_CAPACITY'],
  ]) {
    const value = clone(base); change(value); rehash(value);
    const { c, io } = setup(value, [value], p); assert.equal((await c.tick()).reason, reason);
    assert.equal(io.calls.length, 1); await c.close();
  }
  const capture = setup(base, [base, base.status, full], p);
  assert.equal((await capture.c.tick()).mutations, 1); assert.equal(capture.io.calls[2].body.input.action.kind, 'capture'); await capture.c.close();
  const released = managed(pending('release'), p), release = setup(before(released), [before(released), before(released).status, released], p);
  assert.equal((await release.c.tick()).mutations, 1); assert.deepEqual(release.io.calls[2].body.input.action, released.maintenance.pending.original.admission.action);
  await release.c.close();
  const limited = managed(metadata(), p, { ...quiet, compact_every_closed_windows: '1', max_allocated_generations: '1' });
  const blocked = setup(limited, [limited], p); assert.equal((await blocked.c.tick()).reason, 'POLICY_LIMIT'); await blocked.c.close();
});

test('background COPY and GC rotate and round restart waits use lossless local monotonic intervals', async (t) => {
  const now = clock(t), p = ownerPolicy(), gc = managed(pending('gc_page'), p), base = before(gc);
  const copied = managed(pending('compact'), p); copied.status.storage.allocated_through = '3'; copied.status.storage.plan.target = '3';
  copied.status.storage.active_generation = '2'; copied.status.storage.plan.source = '2';
  Object.assign(copied.maintenance.pending.original.payload, { source: '2', target: '3' }); rehash(copied);
  const { c, io } = setup(base, [base, base.status, gc, base, base.status, copied], p);
  await c.tick(); now(5000); await c.tick();
  assert.deepEqual(io.calls.filter(({ body }) => body.operation === 'maintenance_accept').map(({ body }) => body.input.action.kind), ['gc_page', 'compact']);
  await c.close();
  now(0); const retired = managed(metadata(), p, { ...quiet, gc: true, sweep_interval_ms: '10000' });
  retired.status.lifecycle = 'deleted'; retired.status.active = false; retired.status.storage.terminal = { serial: '19' };
  retired.maintenance.progress.gc.at_round_end = true;
  const round = managed(pending('gc_page'), p, retired.maintenance.policy);
  round.status.lifecycle = 'deleted'; round.status.active = false; round.status.storage.terminal = { serial: '19' };
  round.maintenance.progress.gc = { round: '2', through_generation: '2', generation: '1', after: null, at_round_end: false };
  round.maintenance.pending.original.payload.cursor = clone(round.maintenance.progress.gc); rehash(round);
  const sweep = setup(retired, [retired, retired, retired, round], p);
  assert.equal((await sweep.c.tick()).reason, 'SWEEP_INTERVAL_OR_DISABLED'); now(5000);
  assert.equal((await sweep.c.tick()).mutations, 0); now(10000);
  assert.equal((await sweep.c.tick()).mutations, 1); await sweep.c.close();
});

test('managed owner activation discovers its immutable descriptor after restart then shares the owner recovery lane', async (t) => {
  const now = clock(t), p = ownerPolicy(), original = managed(pending('owner_activate'), p, quiet);
  const claimed = managed(pending('owner_activate', { claimed: true }), p, quiet), ended = active(original);
  const inspection = ownerObservation(original, 'prepared');
  const { c, io } = setup(original, [original, original.status, missing, original,
    original, original.status, inspection, claimed, claimed, claimed.status, ended], p);
  assert.equal((await c.tick()).reason, 'MAINTENANCE_PHASE_OBSERVED'); now(5000);
  assert.equal((await c.tick()).mutations, 1); assert.equal(c.recoveryClass, 'owner'); now(10000);
  assert.equal((await c.tick()).state, 'maintenance_observed'); assert.equal(c.needsRecovery, false);
  assert.deepEqual(io.calls.filter(({ body }) => body.operation === 'maintenance_advance').map(({ body }) => body.step.kind),
    ['owner_prepare', 'owner_claim', 'owner_resume']);
  assert.equal(io.calls.at(-1).url, A); assert.equal(io.calls.at(-1).body.step.expected_worker_instance, '100'); await c.close();
  now(0); const restarted = setup(claimed, [claimed, claimed.status], p);
  assert.equal((await restarted.c.tick()).reason, 'RECOVERY_REQUIRES_NEXT_TICK_BUDGET'); assert.equal(restarted.c.recoveryClass, 'owner'); await restarted.c.close();
});

test('managed activation respects approved owner policy budgets and exact original cancellation', async (t) => {
  const now = clock(t);
  for (const [stage, changes, policyChanges, reason] of [
    ['admit', {}, { owner_policy_digest: 'f'.repeat(64) }, 'FOREIGN_OWNER_POLICY'],
    ['admit', { modes: { takeover: true, activate: false, cancel: true } }, {}, 'AUTOMATIC_ACTIVATION_DISABLED'],
    ['admit', {}, { max_activation_attempts: '0' }, 'POLICY_LIMIT'],
    ['pending', {}, { owner_policy_digest: 'f'.repeat(64) }, 'FOREIGN_OWNER_POLICY'],
    ['pending', { modes: { takeover: true, activate: false, cancel: true } }, {}, 'AUTOMATIC_ACTIVATION_DISABLED'],
  ]) {
    now(0); const p = ownerPolicy(changes), original = managed(pending('owner_activate'), p, { ...quiet, ...policyChanges });
    const value = stage === 'admit' ? before(original) : original;
    const needsProbe = stage === 'admit' && reason !== 'FOREIGN_OWNER_POLICY';
    const { c } = setup(value, [value, ...(needsProbe ? [value.status] : [])], p);
    const report = await c.tick(); assert.equal(report.reason, reason); assert.equal(report.mutations, 0); await c.close();
  }
  for (const cancelling of [false, true]) {
    now(0); const p = ownerPolicy(cancelling ? {} : { retiredWorkers: ['100'] });
    const value = managed(pending('owner_activate', { claimed: true }), p, quiet);
    if (cancelling) { value.status.owner_plan = marker('cancelling', value.maintenance.pending.original.payload.input); value.status.transition.nonce = '22'; }
    const cancelled = terminal(value, 'cancelled_past_unknown'), owner = marker('aborted', value.maintenance.pending.original.payload.input,
      cancelling ? 'cancel' : 'claim');
    Object.assign(cancelled.status, { revision: owner.phase.revision, head_serial: owner.phase.head_serial,
      owner_plan: owner, transition: { revision: owner.phase.revision, nonce: owner.phase.nonce } });
    const { c, io } = setup(value, [value, cancelled], p);
    assert.equal((await c.tick()).reason, 'MAINTENANCE_CANCELLED_PAST_UNKNOWN');
    assert.equal(io.calls[1].body.expected_head_serial, '22'); assert.equal(io.calls[1].body.target.kind, 'accepted'); await c.close();
  }
  now(0); const noCancel = ownerPolicy({ retiredWorkers: ['100'], modes: { takeover: true, activate: true, cancel: false } });
  const value = managed(pending('owner_activate'), noCancel, quiet), stopped = setup(value, [value], noCancel);
  assert.equal((await stopped.c.tick()).reason, 'AUTOMATIC_CANCEL_DISABLED'); await stopped.c.close();
  now(0); const p = ownerPolicy(), unavailable = managed(pending('owner_activate'), p, quiet), cancelled = terminal(unavailable, 'cancelled_past_unknown');
  const failed = setup(unavailable, [unavailable, lost, unavailable, unavailable, lost, unavailable, unavailable, lost, unavailable, cancelled], p);
  assert.equal((await failed.c.tick()).reason, 'TARGET_SUSPICION_INCOMPLETE'); now(5000);
  assert.equal((await failed.c.tick()).reason, 'TARGET_SUSPICION_INCOMPLETE'); now(10000);
  assert.equal((await failed.c.tick()).reason, 'MAINTENANCE_CANCELLED_PAST_UNKNOWN'); await failed.c.close();
});

test('managed owner inspection failures never manufacture a descriptor or reuse a changed original phase', async () => {
  const p = ownerPolicy(), value = managed(pending('owner_activate'), p, quiet);
  const unknown = clone(value); unknown.status.owner_instance = '300'; unknown.maintenance.pending.original.payload.input.target_worker = '300'; rehash(unknown);
  const unknownWorker = setup(unknown, [unknown], p); assert.equal((await unknownWorker.c.tick()).reason, 'UNKNOWN_OWNER'); await unknownWorker.c.close();
  for (const [reply, reason] of [[() => failure('DENIED', 403), 'DENIED'], [ownerObservation(value, 'fenced'), 'STALE']]) {
    const { c, io } = setup(value, [value, value.status, reply], p); const report = await c.tick();
    assert.equal(report.reason, reason); assert.equal(report.mutations, 0); assert.equal(io.calls.length, 3); await c.close();
  }
  const full = managed(pending('close_full'), p), base = before(full), denied = setup(base, [base, base.status, () => failure('DENIED', 403)], p);
  const report = await denied.c.tick(); assert.equal(report.reason, 'DENIED'); assert.equal(report.pastUnknown, false); await denied.c.close();
});

test('independent owner recovery and deployment retirement retain the single Scope admission path', async (t) => {
  const now = clock(t), p = ownerPolicy();
  for (const flag of ['need_activation', 'activate_after_compaction']) {
    now(0); const value = managed(metadata(), p, quiet); value.status.active = false;
    value.maintenance.progress.need_activation = flag !== 'need_activation';
    if (flag === 'activate_after_compaction') value.maintenance.policy.activate_after_compaction = false;
    rehash(value);
    const input = { creator: '7', operation: '20', expected_revision: '10', expected_head_serial: '20', mode: 'activate', target_worker: '100', nonces: p.nonces };
    const { c, io } = setup(value, [value, value.status, missing, { state: 'prepared', prepared: prepared(input) }], p);
    assert.equal((await c.tick()).state, 'prepared'); assert.equal(io.calls.at(-1).body.operation, 'owner_prepare'); await c.close();
  }
  now(0); const ownInput = { creator: '7', operation: '20', expected_revision: '10', expected_head_serial: '20', mode: 'activate', target_worker: '100', nonces: p.nonces };
  const independent = observed('claimed', ownInput), independentMetadata = managed(metadata(), p, quiet);
  independentMetadata.status = clone(independent.status);
  const own = setup(independentMetadata, [independentMetadata, independent, independent, independent.status], p);
  assert.equal((await own.c.tick()).reason, 'RECOVERY_REQUIRES_NEXT_TICK_BUDGET'); await own.c.close();
  for (const active of [true, false]) {
    now(0); const retired = ownerPolicy({ retiredWorkers: ['100'] }), value = managed(metadata(), retired);
    value.status.active = active; value.maintenance.progress.need_activation = !active;
    const input = { creator: '7', operation: '20', expected_revision: '10', expected_head_serial: '20', mode: 'takeover', target_worker: '200', nonces: retired.nonces };
    const takeover = setup(value, [value, missing, value.status, { state: 'prepared', prepared: prepared(input) }], retired);
    assert.equal((await takeover.c.tick()).state, 'prepared'); assert.equal(takeover.io.calls.at(-1).body.input.target_worker, '200'); await takeover.c.close();
  }
  now(0); const unregistered = managed(metadata(), p); unregistered.status.owner_instance = '300';
  const blocked = setup(unregistered, [unregistered], p); assert.equal((await blocked.c.tick()).reason, 'UNKNOWN_OWNER'); await blocked.c.close();
});

test('a recovery grant cannot change domain after fresh HEAD reveals another accepted operation', async (t) => {
  const now = clock(t), p = ownerPolicy(), gc = managed(pending('gc_page'), p);
  const input = { creator: '7', operation: '23', expected_revision: '10', expected_head_serial: '23', mode: 'activate', target_worker: '100', nonces: p.nonces };
  const claimed = observed('claimed', input), value = managed(metadata(), p);
  value.status = clone(claimed.status);
  const { c, io } = setup(gc, [gc, value, claimed, claimed, claimed.status], p);
  assert.equal((await c.tick()).reason, 'RECOVERY_REQUIRES_NEXT_TICK_BUDGET'); assert.equal(c.recoveryClass, 'maintenance'); now(5000);
  const report = await c.tick(); assert.equal(report.recoveryBudget, true);
  assert.equal(report.reason, 'RECOVERY_REQUIRES_NEXT_TICK_BUDGET'); assert.equal(report.mutations, 0);
  assert.equal(c.recoveryClass, 'owner'); assert.equal(io.calls.some(({ body }) => body.operation === 'owner_resume'), false); await c.close();
});

test('inactive owner receives its ordinary takeover chance before any activate-only maintenance admission', async (t) => {
  const now = clock(t), p = ownerPolicy(), accepted = managed(pending('owner_activate'), p, quiet), base = before(accepted);
  const healthy = setup(base, [base, base.status, accepted], p);
  assert.equal((await healthy.c.tick()).mutations, 1); assert.equal(healthy.io.calls[2].body.input.action.kind, 'owner_activate'); await healthy.c.close();
  const future = { creator: '7', operation: '20', expected_revision: '10', expected_head_serial: '20', mode: 'takeover',
    target_worker: '200', nonces: p.nonces };
  const replies = [base, lost, base, base, lost, base, base, lost, base, missing, base.status, { state: 'prepared', prepared: prepared(future) }];
  const { c, io } = setup(base, replies, p); now(0);
  assert.equal((await c.tick()).reason, 'OWNER_SUSPICION_INCOMPLETE'); now(5000);
  assert.equal((await c.tick()).reason, 'OWNER_SUSPICION_INCOMPLETE'); now(10000);
  const report = await c.tick(); assert.equal(report.state, 'prepared'); assert.ok(report.httpCalls <= 8);
  assert.equal(io.calls.at(-1).body.operation, 'owner_prepare'); assert.equal(io.calls.at(-1).body.input.target_worker, '200');
  assert.equal(io.calls.some(({ body }) => body.operation === 'maintenance_accept'), false); await c.close();
});

test('GC-only maintenance cannot starve takeover or manufacture failures from physical progress', async (t) => {
  const now = clock(t), p = ownerPolicy(), accepted = managed(pending('gc_page'), p, { ...quiet, gc: true });
  accepted.status.storage.active_generation = '1'; accepted.status.storage.allocated_through = '1';
  accepted.maintenance.progress.gc.through_generation = '1';
  accepted.maintenance.pending.original.payload.cursor = clone(accepted.maintenance.progress.gc); rehash(accepted);
  const base = before(accepted), ended = terminal(accepted); ended.maintenance.progress.gc.at_round_end = true;
  const future = { creator: '7', operation: '22', expected_revision: '10', expected_head_serial: '22', mode: 'takeover',
    target_worker: '200', nonces: p.nonces };
  const { c, io } = setup(base, [base, lost, base, accepted, accepted, ended,
    ended, lost, ended, ended, lost, ended, missing, ended.status, { state: 'prepared', prepared: prepared(future) }], p);
  assert.equal((await c.tick()).reason, 'OWNER_SUSPICION_INCOMPLETE'); now(5000);
  assert.equal((await c.tick()).reason, 'RECOVERY_REQUIRES_NEXT_TICK_BUDGET'); now(10000);
  assert.equal((await c.tick()).reason, 'MAINTENANCE_PHASE_OBSERVED'); now(15000);
  assert.equal((await c.tick()).reason, 'OWNER_SUSPICION_INCOMPLETE');
  assert.equal(io.calls.some(({ body }) => body.operation === 'owner_prepare'), false); now(20000);
  const final = await c.tick(); assert.equal(final.state, 'prepared'); assert.equal(final.httpCalls, 6);
  assert.equal(io.calls.at(-1).body.input.target_worker, '200');
  const probes = io.calls.filter(({ body }) => body.operation === 'status' && body.expected_worker_instance === '100');
  assert.equal(probes.length, 3); assert.equal(io.calls.filter(({ body }) => body.operation === 'maintenance_accept').length, 0);
  await c.close();
});

test('logical revision sequence authorization and owner marker changes discard inherited failure counts', async (t) => {
  const now = clock(t), p = ownerPolicy();
  for (const change of [
    (x) => { x.status.revision = '11'; x.status.transition.revision = '11'; },
    (x) => x.status.sequence = '1', (x) => x.status.auth_epoch = '2',
    (x) => {
      const input = { creator: '7', operation: '8', expected_revision: '8', expected_head_serial: '8',
        mode: 'activate', target_worker: '100', nonces: p.nonces };
      x.status.owner_plan = marker('active', input); x.status.transition.nonce = p.nonces.activate;
    },
  ]) {
    now(0); const base = managed(metadata(), p, { ...quiet, gc: true }), changed = clone(base);
    changed.status.head_serial = '21'; change(changed);
    let inspection = [];
    if (changed.status.owner_plan !== null) {
      const oldInput = { creator: '7', operation: '8', expected_revision: '8', expected_head_serial: '8',
        mode: 'activate', target_worker: '100', nonces: p.nonces };
      const history = observed('active', oldInput); history.status = clone(changed.status); inspection = [history];
    }
    const { c, io } = setup(base, [base, lost, base, changed, lost, changed, ...inspection,
      changed, lost, changed, ...inspection], p);
    await c.tick(); now(5000); assert.equal((await c.tick()).reason, 'OWNER_SUSPICION_INCOMPLETE');
    now(10000); assert.equal((await c.tick()).reason, 'OWNER_SUSPICION_INCOMPLETE');
    assert.equal(io.calls.some(({ body }) => body.operation === 'owner_prepare'), false); await c.close();
  }
});

test('terminal managed activation permits only new owner decisions and retains no original intent provenance claim', async () => {
  const p = ownerPolicy(), source = managed(pending('owner_activate'), p, quiet), ended = active(source);
  const old = ownerObservation(source, 'active'); old.status = clone(ended.status);
  const { c } = setup(ended, [ended, old, ended.status], p);
  const report = await c.tick(); assert.equal(report.state, 'healthy'); assert.equal(report.mutations, 0); await c.close();
  const driver = new MaintenanceDriver({ policy: ended.maintenance.policy }, [p]);
  assert.equal(driver.allowsTerminal(old, ended), true);
  assert.equal(driver.allowsTerminal(old, { ...ended, head_format: 11 }), true);
  for (const change of [
    (x) => x.current.head_format = 9, (x) => x.current.head_format = 12,
    (x) => x.current.maintenance = null,
    (x) => x.current.maintenance.pending = source.maintenance.pending,
    (x) => x.current.maintenance.policy_digest = 'f'.repeat(64),
    (x) => x.observation.state = 'claimed', (x) => x.observation.accepted = null,
    (x) => x.observation.accepted.reference.descriptor_hash = 'f'.repeat(64),
    (x) => x.observation.status.head_serial = '24', (x) => x.observation.prepared.input.mode = 'takeover',
    (x) => x.observation.prepared.input.operation = '22',
    (x) => x.observation.prepared.input.creator = '8',
    (x) => x.observation.prepared.input.target_worker = '999',
    (x) => x.observation.prepared.input.nonces.abort = '99',
    (x) => { x.observation.prepared.input.operation = '18446744073709551615'; x.observation.prepared.input.expected_head_serial = '18446744073709551615'; },
  ]) {
    const value = { observation: clone(old), current: clone(ended) }; change(value);
    assert.equal(driver.allowsTerminal(value.observation, value.current), false);
  }
  const wrongPolicy = clone(ended.maintenance.policy); wrongPolicy.owner_policy_digest = 'f'.repeat(64);
  assert.equal(new MaintenanceDriver({ policy: wrongPolicy }, [p]).allowsTerminal(old, ended), false);
});

test('approved maintenance policy histories are copied, finite and cannot be silently rewritten', () => {
  const p = ownerPolicy(), policy = managed(metadata(), p).maintenance.policy;
  const next = { ...policy, creator: '8' }, first = maintenanceConfiguration({ policy });
  const second = maintenanceConfiguration({ policy: next, previousPolicies: [policy] });
  assert.equal(Object.isFrozen(second.previousPolicies), true); extendsMaintenance(first.lineage, second.lineage);
  assert.throws(() => extendsMaintenance(second.lineage, first.lineage));
  assert.throws(() => maintenanceConfiguration({ policy, previousPolicies: [policy] }));
  assert.throws(() => maintenanceConfiguration({ policy, previousPolicies: Array(17).fill(policy) }));
  assert.throws(() => maintenanceConfiguration({ policy, previousPolicies: null }));
  assert.throws(() => maintenanceConfiguration({ policy, execute: 'SELECT 1' }));
});
