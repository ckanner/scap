import { test } from 'node:test';
import assert from 'node:assert/strict';
import { performance } from 'node:perf_hooks';
import { OwnerControllerFleet } from '../src/controller_fleet.js';
import { OwnerController } from '../src/controller.js';
import { policy as ownerPolicy } from './controller_policy.test.js';
import { metadata, pending, rehash, clone } from './maintenance_fixture.js';
import { OPTIONS, script, SCOPE } from './owner_fixture.js';

const clock = (t) => { let now = 0; t.mock.method(performance, 'now', () => now); return (next) => { now = next; }; };
function configured(value, owner) {
  value.maintenance.policy.owner_policy_digest = owner.digest;
  return rehash(value);
}
function entry(owner, value) { return { policy: owner, token: OPTIONS.token, maintenance: { policy: value.maintenance.policy } }; }
function owned(io) {
  return { closed: false, quiesced: 0, fetch: io.fetch, async close() { this.closed = true; }, async quiesce() { this.quiesced++; } };
}

test('the formal shared fleet join waits only for currently admitted ticks and sends no extra request', async (t) => {
  clock(t); const p = ownerPolicy(), value = configured(metadata(), p); value.maintenance.enabled = false;
  const io = script([value, value.status]), transport = owned(io);
  const fleet = new OwnerControllerFleet({ entries: [entry(p, value)], transport });
  assert.equal(fleet.poll().started, 1); await fleet.join();
  assert.equal(fleet.snapshot().active, 0); assert.equal(fleet.takeReports()[0].state, 'healthy');
  const calls = io.calls.length; await fleet.join(); assert.equal(io.calls.length, calls); assert.equal(calls, 2);
  assert.equal(transport.closed, false); assert.equal(fleet.poll().started, 0); await fleet.close();
});

test('shared recovery grants alternate domains and retain round-robin within each domain', async (t) => {
  clock(t); const calls = [];
  t.mock.getter(OwnerController.prototype, 'nextTickAt', () => 0);
  t.mock.getter(OwnerController.prototype, 'needsRecovery', () => true);
  t.mock.getter(OwnerController.prototype, 'recoveryClass', function () { return BigInt(this.policy.scope.database) <= 2n ? 'owner' : 'maintenance'; });
  t.mock.method(OwnerController.prototype, 'tick', function () {
    return new Promise((resolve) => calls.push({ database: this.policy.scope.database,
      done: () => resolve({ state: 'healthy', scope: this.policy.scope }) }));
  });
  const entries = [1, 2, 3, 4].map((id) => ({ policy: ownerPolicy({ scope: { ...SCOPE, database: String(id) } }), token: OPTIONS.token }));
  const transport = owned({ fetch() { throw new Error('The scheduler test must perform no HTTP'); } });
  const fleet = new OwnerControllerFleet({ entries, transport });
  for (let n = 0; n < 8; n++) {
    assert.equal(fleet.poll().started, 1); assert.equal(fleet.snapshot().recoveries, 1);
    assert.equal(fleet.poll().started, 0); calls[n].done(); await fleet.join();
    assert.equal(fleet.snapshot().recoveries, 0);
  }
  assert.deepEqual(calls.map((item) => item.database), ['1', '3', '2', '4', '1', '3', '2', '4']);
  await fleet.close();
});

test('reload preserves approved maintenance history and UNKNOWN original bytes but never cached authority', async (t) => {
  const now = clock(t), p = ownerPolicy(), accepted = configured(pending('close_full'), p), base = clone(accepted);
  base.status.head_serial = '20'; base.maintenance.pending = null; base.maintenance.issued_through = '0';
  const io = script([base, base.status, () => { throw new Error('response lost'); }, base, accepted]), transport = owned(io);
  const fleet = new OwnerControllerFleet({ revision: '1', entries: [entry(p, base)], transport });
  fleet.poll(); await fleet.join(); const first = fleet.takeReports()[0]; assert.equal(first.pastUnknown, true);
  const next = { ...base.maintenance.policy, creator: '8' };
  const replacement = { policy: p, previousPolicies: [], token: OPTIONS.token,
    maintenance: { policy: next, previousPolicies: [base.maintenance.policy] } };
  await fleet.replace({ revision: '2', entries: [replacement] }); assert.equal(transport.quiesced, 1);
  now(5000); fleet.poll(); await fleet.join(); const resumed = fleet.takeReports()[0];
  assert.equal(resumed.pastUnknown, true); assert.equal(resumed.state, 'maintenance_pending');
  assert.equal(io.calls[3].body.operation, 'maintenance_status'); assert.deepEqual(io.calls[2].body, io.calls[4].body);
  await assert.rejects(fleet.replace({ revision: '3', entries: [entry(p, base)] }), { code: 'INVALID' });
  assert.equal(fleet.revision, '2'); await fleet.close();
});

test('maintenance approvals share lifetime Scope history and the original total configuration byte cap', async () => {
  const p = ownerPolicy(), value = configured(metadata(), p), transport = owned({ fetch() { throw new Error('no HTTP'); } });
  const fleet = new OwnerControllerFleet({ revision: '1', entries: [entry(p, value)], transport });
  await fleet.replace({ revision: '2', entries: [{ policy: p, token: OPTIONS.token }] });
  const incompatible = { ...value.maintenance.policy, creator: '8' };
  await assert.rejects(fleet.replace({ revision: '3', entries: [{ policy: p, token: OPTIONS.token,
    maintenance: { policy: incompatible } }] }), { code: 'INVALID' });
  await fleet.close();
  const histories = Array.from({ length: 17 }, (_, index) => ({ ...value.maintenance.policy, creator: String(index + 1) }));
  const entries = Array.from({ length: 8 }, (_, index) => ({ policy: ownerPolicy({ scope: { ...SCOPE, database: String(index + 1) } }),
    token: OPTIONS.token, maintenance: { policy: histories.at(-1), previousPolicies: histories.slice(0, -1) } }));
  assert.throws(() => new OwnerControllerFleet({ entries, transport }), { code: 'INVALID' });
});

test('enabling maintenance after an owner-only predecessor transfers no probe evidence', async (t) => {
  clock(t); const p = ownerPolicy(), value = configured(metadata(), p); value.maintenance.enabled = false;
  const io = script([value, value.status]), transport = owned(io);
  const fleet = new OwnerControllerFleet({ revision: '1', entries: [{ policy: p, token: OPTIONS.token }], transport });
  await fleet.replace({ revision: '2', entries: [entry(p, value)] }); fleet.poll(); await fleet.join();
  assert.equal(fleet.takeReports()[0].pastUnknown, false); await fleet.close();
});
