/** Explicit S3-native database requests. Every method sends at most one POST. */
import { decodeResult, FORMAT_LIMITS } from '../../node-codec/src/codec.js';
import { Buffer } from 'node:buffer';
import * as wire from './wire.js';
import * as ownerPlan from './owner_plan_wire.js';
import * as snapshot from './snapshot_wire.js';
import * as maintenance from './maintenance_wire.js';
import * as maintenanceProtocol from './maintenance_protocol.js';
import { Transport } from './transport.js';

export { ClientError, RemoteError, UnknownError, CommittedResultError, RouteError } from './errors.js';
export { CatalogueClient } from './catalogue.js';
export { DiscoveryClient } from './discovery.js';
export { RoutedClient } from './routed.js';
export { OwnerClient } from './owner.js';
export { OwnerPlanClient } from './owner_plan.js';
export { OwnerController } from './controller.js';
export { OwnerControllerFleet } from './controller_fleet.js';
export { ControllerHttp } from './controller_http.js';
export { readControllerEntries, readControllerConfiguration, runControllerFleet } from './controller_process.js';
export { createControllerPolicy } from './controller_policy.js';
export { policy as createMaintenancePolicy, policyDigest as maintenancePolicyDigest } from './maintenance_protocol.js';
export { OwnerReconcileError } from './errors.js';
export { decodeResult, validateResult } from '../../node-codec/src/codec.js';

const EMPTY = Buffer.from('534341505245533100000000', 'hex');
const TRANSPORT = ['endpoint', 'token', 'fetch', 'timeoutMs', 'recoveryTimeoutMs',
  'maxRequestBytes', 'maxResponseBytes', 'allowInsecureHttp'];

export class Client {
  #scope;
  #principal;
  #transport;
  #limits;
  #allocation;

  constructor(options) {
    wire.record(options, ['endpoint', 'token', 'scope', 'principal'],
      [...TRANSPORT, 'resultLimits', 'allocation']);
    this.#scope = wire.scope(options.scope);
    this.#principal = wire.decimal(options.principal);
    const { resultLimits = {}, allocation = {} } = options;
    wire.record(resultLimits, [], Object.keys(FORMAT_LIMITS));
    wire.record(allocation, [], ['maxRows', 'maxValues', 'maxColumns']);
    this.#limits = Object.freeze({ ...resultLimits });
    this.#allocation = Object.freeze({ ...allocation });
    // Validate materialization budgets before sending any operation.
    decodeResult(EMPTY, this.#limits, this.#allocation);
    this.#transport = new Transport(Object.fromEntries(TRANSPORT
      .filter((key) => Object.hasOwn(options, key)).map((key) => [key, options[key]])));
  }

  get scope() { return this.#scope; }
  get principal() { return this.#principal; }

  prepare(statements, request) {
    wire.record(request, ['epoch', 'id']);
    return wire.prepare(statements, { ...request, principal: this.#principal }, this.#scope);
  }

  save(request) {
    return JSON.stringify(wire.checkTracked(request, this.#scope, this.#principal));
  }

  restore(serialized) {
    return wire.checkTracked(wire.restore(serialized, this.#scope), this.#scope, this.#principal);
  }

  #call(action, decode, options) {
    const snapshotAction = action.operation.startsWith('snapshot_');
    const maintenanceAction = action.operation.startsWith('maintenance_') && action.operation !== 'maintenance_status';
    const reference = Object.freeze({ scope: this.#scope, operation: action.operation,
      ...(action.request === undefined ? {} : { request: action.request }),
      ...(action.nonce === undefined ? {} : { nonce: action.nonce }),
      ...(action.expected_worker_instance === undefined ? {} : { expectedWorkerInstance: action.expected_worker_instance }),
      ...(action.expected_revision === undefined ? {} : { expectedRevision: action.expected_revision }),
      ...(action.expected_head_serial === undefined ? {} : { expectedHeadSerial: action.expected_head_serial }),
      ...(action.plan_serial === undefined ? {} : { planSerial: action.plan_serial }),
      ...(action.batch_serial === undefined ? {} : { batchSerial: action.batch_serial }),
      ...(action.generation === undefined ? {} : { storageGeneration: action.generation }),
      ...(action.after === undefined ? {} : { after: action.after }),
      ...(action.input === undefined || maintenanceAction ? {} : snapshotAction ? { snapshotInput: action.input } : { ownerInput: action.input }),
      ...(action.identity === undefined ? {} : snapshotAction ? { snapshotIdentity: action.identity } : { ownerIdentity: action.identity }),
      ...(action.plan === undefined ? {} : { ownerPlan: action.plan }),
      ...(action.reference === undefined ? {} : { snapshotReference: action.reference }),
      ...(action.limits === undefined ? {} : { snapshotLimits: action.limits }),
      ...(maintenanceAction ? { maintenanceInput: Object.freeze({ ...action }) } : {}),
      ...(action.intent === undefined ? {} : { maintenanceIntent: action.intent }),
      ...(action.step === undefined ? {} : { maintenanceStep: action.step }) });
    return this.#transport.call({ version: 1, scope: this.#scope, ...action }, reference, decode, options);
  }

  #status(action, options, expectedRevision, nonce) {
    return this.#call(action, (value) => {
      const result = wire.status(value, this.#scope);
      if (expectedRevision !== undefined) {
        wire.requireValue(BigInt(result.revision) === BigInt(expectedRevision) + 1n &&
          result.transition.nonce === nonce, 'Administrative result does not match the requested transition');
      }
      return result;
    }, options);
  }

  status(options) { return this.#status({ operation: 'status' }, options); }

  maintenanceStatus(options) {
    return this.#call({ operation: 'maintenance_status' },
      (value) => maintenance.status(value, this.#scope), options);
  }

  #maintenance(operation, input, options) {
    const action = Object.freeze({ operation, ...input });
    return this.#call(action, (value) => maintenance.result(value, this.#scope, action), options);
  }

  maintenanceConfigure(input, options) {
    return this.#maintenance('maintenance_configure', maintenanceProtocol.configureInput(input), options);
  }

  maintenanceAccept(input, options) {
    return this.#maintenance('maintenance_accept', { input: maintenanceProtocol.acceptInput(input) }, options);
  }

  maintenanceAdvance(input, options) {
    return this.#maintenance('maintenance_advance', maintenanceProtocol.advanceInput(input), options);
  }

  maintenancePause(input, options) {
    return this.#maintenance('maintenance_pause', maintenanceProtocol.pauseInput(input), options);
  }

  maintenanceCancel(input, options) {
    return this.#maintenance('maintenance_cancel', maintenanceProtocol.cancelInput(input), options);
  }

  guardedStatus(workerInstance, options) {
    return this.#status({ operation: 'status', expected_worker_instance: wire.decimal(workerInstance) }, options);
  }

  open(options) { return this.#status({ operation: 'open' }, options); }

  create(input, options) {
    wire.record(input, ['nonce']);
    const nonce = wire.decimal(input.nonce);
    return this.#status({ operation: 'create', nonce }, options, '0', nonce);
  }

  query(statements, options) {
    const encoded = wire.encodeStatements(statements);
    return this.#call({ operation: 'query', statements: encoded.statements }, (value) => {
      wire.record(value, ['result']);
      return decodeResult(wire.base64(value.result), this.#limits, this.#allocation);
    }, options);
  }

  execute(input, options) {
    const request = wire.checkTracked(input, this.#scope, this.#principal);
    return this.#call({ operation: 'execute', request: request.request, statements: request.statements },
      (value) => wire.committed(value, this.#scope, request.request, this.#limits, this.#allocation), options);
  }

  #resolve(operation, input, options) {
    const request = wire.checkTracked(input, this.#scope, this.#principal);
    return this.#call({ operation, request: request.request },
      (value) => wire.resolved(value, this.#scope, request.request, this.#limits, this.#allocation), options);
  }

  lookup(request, options) { return this.#resolve('lookup', request, options); }

  cancel(request, options) { return this.#resolve('cancel', request, options); }

  #admin(operation, input, extra, options) {
    const revision = wire.decimal(input.expectedRevision), nonce = wire.decimal(input.nonce);
    return this.#status({ operation, expected_revision: revision, nonce, ...extra }, options, revision, nonce);
  }

  activate(input, options) {
    return this.#owner('activate', input, options);
  }

  takeover(input, options) {
    return this.#owner('takeover', input, options);
  }

  #owner(operation, input, options) {
    wire.record(input, ['expectedRevision', 'nonce'], ['expectedWorkerInstance']);
    const extra = Object.hasOwn(input, 'expectedWorkerInstance') ?
      { expected_worker_instance: wire.decimal(input.expectedWorkerInstance) } : {};
    return this.#admin(operation, input, extra, options);
  }

  ownerPrepare(input, options) {
    const fixed = ownerPlan.input(input);
    return this.#call({ operation: 'owner_prepare', input: fixed },
      (value) => ownerPlan.preparation(value, this.#scope, fixed), options);
  }

  ownerInspect(input, options) {
    const fixed = ownerPlan.input(input);
    const identity = ownerPlan.identity({ creator: fixed.creator, operation: fixed.operation });
    return this.#call({ operation: 'owner_inspect', identity },
      (value) => ownerPlan.observation(value, this.#scope, identity, fixed), options);
  }

  ownerObserve(input, options) {
    const identity = ownerPlan.identity(input);
    return this.#call({ operation: 'owner_inspect', identity },
      (value) => ownerPlan.observation(value, this.#scope, identity), options);
  }

  ownerClaim(prepared, options) { return this.#ownerPlan('owner_claim', prepared, options); }
  ownerResume(prepared, options) { return this.#ownerPlan('owner_resume', prepared, options); }
  ownerAbort(prepared, options) { return this.#ownerPlan('owner_abort', prepared, options); }

  prepareSnapshotInput(input) { return snapshot.prepareInput(input, this.#scope); }
  saveSnapshotInput(input) { return snapshot.saveInput(input, this.#scope); }
  restoreSnapshotInput(serialized) { return snapshot.restoreInput(serialized, this.#scope); }

  snapshotPrepare(saved, options) {
    const fixed = snapshot.checkSaved(saved, this.#scope).input;
    return this.#call({ operation: 'snapshot_prepare', input: fixed },
      (value) => snapshot.preparation(value, this.#scope, fixed), options);
  }

  snapshotInspect(saved, options) {
    const fixed = snapshot.checkSaved(saved, this.#scope).input;
    const identity = snapshot.identity({ creator: fixed.creator, operation: fixed.operation });
    return this.#call({ operation: 'snapshot_inspect', identity },
      (value) => snapshot.observation(value, this.#scope, identity, fixed), options);
  }

  snapshotObserve(supplied, options) {
    const identity = snapshot.identity(supplied);
    return this.#call({ operation: 'snapshot_inspect', identity },
      (value) => snapshot.observation(value, this.#scope, identity), options);
  }

  snapshotCapture(prepared, options) { return this.#snapshot('snapshot_capture', prepared, options); }
  snapshotRelease(prepared, options) { return this.#snapshot('snapshot_release', prepared, options); }

  #snapshot(operation, supplied, options) {
    const fixed = snapshot.checkPrepared(supplied, this.#scope);
    return this.#call({ operation, reference: fixed.reference },
      (value) => snapshot.observation(value, this.#scope, fixed.reference, fixed.input, fixed.reference), options);
  }

  snapshotList(options) {
    return this.#call({ operation: 'snapshot_list' }, (value) => snapshot.listing(value, this.#scope), options);
  }

  setSnapshotLimits(input, options) {
    wire.record(input, ['expectedRevision', 'nonce', 'limits']);
    const revision = wire.decimal(input.expectedRevision), nonce = wire.decimal(input.nonce);
    const limits = snapshot.limits(input.limits);
    return this.#call({ operation: 'snapshot_limits', expected_revision: revision, nonce, limits }, (value) => {
      const result = snapshot.listing(value, this.#scope);
      wire.requireValue(BigInt(result.status.revision) === BigInt(revision) + 1n && result.status.transition.nonce === nonce &&
        JSON.stringify(result.limits) === JSON.stringify(limits), 'Snapshot limits do not match the requested transition');
      return result;
    }, options);
  }

  #ownerPlan(operation, supplied, options) {
    const prepared = ownerPlan.checkPrepared(supplied, this.#scope);
    const guard = operation === 'owner_abort' ? {} : { expected_worker_instance: prepared.input.target_worker };
    return this.#call({ operation, plan: prepared.reference, ...guard },
      (value) => ownerPlan.observation(value, this.#scope, prepared.reference, prepared.input), options);
  }

  closeFull(input, options) {
    wire.record(input, ['expectedRevision', 'nonce']);
    return this.#admin('close_full', input, {}, options);
  }

  setQuota(input, options) {
    wire.record(input, ['expectedRevision', 'nonce', 'maxBytes']);
    return this.#admin('quota', input, { max_bytes: wire.quota(input.maxBytes) }, options);
  }

  setPolicy(input, options) {
    wire.record(input, ['expectedRevision', 'nonce', 'permissions']);
    return this.#admin('policy', input, { permissions: wire.permissions(input.permissions) }, options);
  }

  setLifecycle(input, options) {
    wire.record(input, ['expectedRevision', 'nonce', 'lifecycle']);
    return this.#admin('lifecycle', input, { lifecycle: wire.lifecycle(input.lifecycle) }, options);
  }

  storageStatus(options) {
    return this.#call({ operation: 'storage_status' }, (value) => wire.storageStatus(value, this.#scope), options);
  }

  retireStorage(input, options) {
    wire.record(input, ['expectedHeadSerial']);
    const serial = wire.decimal(input.expectedHeadSerial);
    return this.#call({ operation: 'retire_storage', expected_head_serial: serial },
      (value) => wire.retiredStorage(value, this.#scope, serial), options);
  }

  compactBegin(input, options) {
    wire.record(input, ['expectedHeadSerial']);
    const serial = wire.decimal(input.expectedHeadSerial);
    return this.#call({ operation: 'compact_begin', expected_head_serial: serial }, (value) => {
      const head = wire.status(value, this.#scope);
      wire.requireValue(BigInt(head.head_serial) === BigInt(serial) + 1n &&
        head.storage.plan?.serial === head.head_serial && head.storage.plan.phase === 'copying',
      'Copy plan does not match the requested physical HEAD');
      return head;
    }, options);
  }

  compactCopy(input, options) {
    wire.record(input, ['planSerial']);
    const serial = wire.decimal(input.planSerial);
    return this.#call({ operation: 'compact_copy', plan_serial: serial }, (value) => {
      const head = wire.status(value, this.#scope);
      wire.requireValue(head.storage.plan?.serial === serial && head.storage.plan.phase === 'sealed',
        'Sealed copy does not match the requested plan');
      return head;
    }, options);
  }

  compactPromote(input, options) {
    wire.record(input, ['planSerial']);
    const serial = wire.decimal(input.planSerial);
    return this.#call({ operation: 'compact_promote', plan_serial: serial }, (value) => {
      const head = wire.status(value, this.#scope);
      wire.requireValue(BigInt(head.head_serial) > BigInt(serial) && head.storage.plan === null &&
        head.storage.sweep === null && head.storage.active_generation === head.storage.allocated_through &&
        head.active === false && head.lifecycle === 'ready', 'Promotion did not publish an inactive new generation');
      return head;
    }, options);
  }

  compactAbort(input, options) {
    wire.record(input, ['planSerial']);
    const serial = wire.decimal(input.planSerial);
    return this.#call({ operation: 'compact_abort', plan_serial: serial }, (value) => {
      const head = wire.status(value, this.#scope);
      wire.requireValue(BigInt(head.head_serial) > BigInt(serial) && head.storage.plan === null &&
        head.storage.sweep === null && BigInt(head.storage.active_generation) < BigInt(head.storage.allocated_through) &&
        head.active === false && head.lifecycle === 'ready',
      'Abort did not leave the abandoned generation permanently allocated');
      return head;
    }, options);
  }

  gcPrepare(input, options) {
    wire.record(input, ['expectedHeadSerial', 'generation', 'after']);
    const serial = wire.decimal(input.expectedHeadSerial), generation = wire.decimal(input.generation);
    const after = wire.afterHash(input.after);
    return this.#call({ operation: 'gc_prepare', expected_head_serial: serial, generation, after }, (value) => {
      const report = wire.sweepReport(value, this.#scope);
      wire.requireValue(report.generation === generation, 'Sweep report targets another generation');
      if (report.status.storage.sweep === null) {
        wire.requireValue(report.status.head_serial === serial,
          'A classified page without a deletion checkpoint changed authority');
      } else {
        wire.requireValue(BigInt(report.status.head_serial) === BigInt(serial) + 1n &&
          report.status.storage.sweep.serial === report.status.head_serial,
        'Deletion checkpoint does not match the requested physical HEAD');
      }
      return report;
    }, options);
  }

  gcResume(input, options) {
    wire.record(input, ['batchSerial']);
    const serial = wire.decimal(input.batchSerial);
    return this.#call({ operation: 'gc_resume', batch_serial: serial }, (value) => {
      const report = wire.sweepReport(value, this.#scope);
      wire.requireValue(BigInt(report.status.head_serial) > BigInt(serial) && report.status.storage.sweep === null,
        'Deletion checkpoint remains unresolved');
      return report;
    }, options);
  }
}
