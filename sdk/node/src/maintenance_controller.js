/** One phase inside the existing Scope tick; this class owns no pool, transport or timer. */
import { Buffer } from 'node:buffer';
import { performance } from 'node:perf_hooks';
import { isDeepStrictEqual } from 'node:util';
import { ClientError, RemoteError } from './errors.js';
import { requireValue, ownerPending } from './wire.js';
import { retiredWorker } from './controller_lineage.js';
import { maintenanceConfiguration } from './maintenance_controller_policy.js';

const HEAVY = new Set(['compact_copy', 'gc_discover', 'gc_dispose', 'owner_resume']);

export class MaintenanceDriver {
  #configuration; #ownerLineage; #recoveryClass = null; #proposal = null;
  #sweepAfter = 0n; #endedRound = null; #background = 'gc_page';

  constructor(configuration, ownerLineage) {
    this.#configuration = maintenanceConfiguration(configuration);
    this.#ownerLineage = ownerLineage;
    const bytes = [...ownerLineage, ...this.#configuration.lineage].reduce((total, item) => total + Buffer.byteLength(item.canonical), 0);
    requireValue(bytes <= ownerLineage.at(-1).limits.policyBytes, 'Combined Scope policy history exceeds 64 KiB');
  }

  get recoveryClass() { return this.#recoveryClass; }
  maximum(recovery) {
    return Math.min(...this.#configuration.lineage.map(({ policy }) =>
      Number(recovery ? policy.recovery_timeout_ms : policy.step_timeout_ms)));
  }
  inherit(previous) { this.#proposal = previous.#proposal; }

  /** Local terminal-history compatibility, never proof of the initiating intent.
   * A later maintenance receipt may have replaced that provenance. This only
   * permits a new owner decision under the current independently checked policy.
   */
  allowsTerminal(observation, current) {
    const slot = current.maintenance, input = observation.prepared.input;
    if (![10, 11].includes(current.head_format) || slot === null || slot.pending !== null ||
      !this.#configuration.lineage.some((item) => item.digest === slot.policy_digest) ||
      !['active', 'aborted'].includes(observation.state) || observation.accepted === null ||
      !isDeepStrictEqual(observation.accepted, current.status.owner_plan) ||
      !isDeepStrictEqual(observation.status, current.status) || input.mode !== 'activate' ||
      input.operation !== input.expected_head_serial) return false;
    const serial = BigInt(input.operation);
    if (serial > (1n << 64n) - 4n || !['claim', 'cancel', 'activate', 'abort'].every((phase, offset) =>
      BigInt(input.nonces[phase]) === serial + BigInt(offset))) return false;
    return this.#configuration.lineage.some(({ policy }) => {
      const owner = this.#approvedOwner(policy.owner_policy_digest);
      return input.creator === policy.creator && owner !== undefined && owner.modes.activate &&
        owner.workers.some((worker) => worker.workerInstance === input.target_worker);
    });
  }

  async advance(context, api) {
    this.#recoveryClass = null;
    const observation = context.maintenance, head = observation.status, slot = observation.maintenance;
    context.workDomain = 'maintenance';
    if (slot === null) return ['blocked', 'MAINTENANCE_NOT_CONFIGURED'];
    if (!this.#configuration.lineage.some((item) => item.digest === slot.policy_digest)) return ['blocked', 'FOREIGN_MAINTENANCE_POLICY'];
    const proposal = this.#proposal;
    if (proposal !== null) {
      if (slot.pending !== null) {
        this.#proposal = null;
        if (!isDeepStrictEqual(slot.pending.original.admission, proposal)) return ['waiting', 'OTHER_FIRST_WINNER'];
      } else if (head.head_serial !== proposal.expected_head_serial || slot.policy_epoch !== proposal.policy_epoch) {
        this.#proposal = null;
        return ['waiting', 'PAST_ADMISSION_FENCED_OUTCOME_UNKNOWN'];
      } else {
        // A new protocol attempt is allowed only after fresh observation of the
        // same base and with the entire unchanged original admission.
        return this.#accept(context, api, proposal);
      }
    }
    if (slot.pending !== null) return this.#pending(context, api);
    if (slot.policy_digest !== this.#configuration.lineage.at(-1).digest) return ['blocked', 'STORED_MAINTENANCE_POLICY_NOT_CURRENT'];
    if (head.owner_plan !== null && ownerPending(head.owner_plan)) return this.#owner(context);
    if (head.lifecycle === 'deleted' && head.storage.terminal === null) return ['blocked', 'BLOCKED_NEEDS_RETIRE_DECISION'];
    if (head.lifecycle !== 'ready' && head.storage.terminal === null) return ['blocked', 'MAINTENANCE_LIFECYCLE'];
    if (!slot.enabled) return this.#owner(context);
    const policy = slot.policy, progress = slot.progress;
    if (head.lifecycle === 'ready' && !head.active) {
      if (!progress.need_activation || !policy.activate_after_compaction) return this.#owner(context);
      const owner = this.#approvedOwner(policy.owner_policy_digest), worker = api.worker(head.owner_instance);
      if (owner === undefined) return ['blocked', 'FOREIGN_OWNER_POLICY'];
      if (worker === undefined || retiredWorker(api.policy, worker.workerInstance)) return this.#owner(context);
      const health = await api.probe(worker, 'owner'); context.precheckedHealth = health;
      // A dead original owner needs the existing V2 rank/takeover protocol.
      // Accepting activate-only here would permanently pin an unusable target.
      if (!health.healthy) return this.#owner(context);
      if (!owner.modes.activate) return ['blocked', 'AUTOMATIC_ACTIVATION_DISABLED'];
      if (BigInt(progress.activation_attempts) >= BigInt(policy.max_activation_attempts)) return ['blocked', 'POLICY_LIMIT'];
      return this.#new(context, api, { kind: 'owner_activate' });
    }
    if (slot.managed_snapshots.length > policy.keep_last_managed_points) {
      return this.#new(context, api, { kind: 'release', reference: slot.managed_snapshots[0] });
    }
    if (head.lifecycle === 'ready' && observation.current_window.full) {
      if (policy.capture_every_closed_windows !== null &&
        BigInt(head.request_epoch) - BigInt(progress.captured_through_epoch) >= BigInt(policy.capture_every_closed_windows)) {
        if (BigInt(progress.snapshot_attempts) >= BigInt(policy.max_snapshot_attempts)) return ['blocked', 'POLICY_LIMIT'];
        if (observation.snapshots.count >= observation.snapshots.limits.max_points) return ['blocked', 'SNAPSHOT_CAPACITY'];
        return this.#new(context, api, { kind: 'capture' });
      }
      if (policy.close_full) return this.#new(context, api, { kind: 'close_full' });
    }
    if (progress.gc.at_round_end && this.#endedRound !== progress.gc.round) {
      this.#endedRound = progress.gc.round;
      this.#sweepAfter = BigInt(Math.floor(performance.now())) + BigInt(policy.sweep_interval_ms);
    }
    const gc = policy.gc && (!progress.gc.at_round_end || BigInt(Math.floor(performance.now())) >= this.#sweepAfter);
    const compact = head.lifecycle === 'ready' && policy.compact_every_closed_windows !== null &&
      BigInt(progress.closed_through_epoch) - BigInt(progress.compacted_through_epoch) >= BigInt(policy.compact_every_closed_windows);
    const room = BigInt(head.storage.allocated_through) < BigInt(policy.max_allocated_generations);
    let kind = null;
    if (gc && (!compact || !room || this.#background === 'gc_page')) kind = 'gc_page';
    else if (compact && room) kind = 'compact';
    if (kind !== null) {
      this.#background = kind === 'gc_page' ? 'compact' : 'gc_page';
      return this.#new(context, api, { kind });
    }
    if (compact && !room) return ['blocked', 'POLICY_LIMIT'];
    if (head.lifecycle === 'deleted') return ['waiting', 'SWEEP_INTERVAL_OR_DISABLED'];
    return this.#owner(context);
  }

  #owner(context) { context.workDomain = 'owner'; return null; }
  #approvedOwner(digest) { return this.#ownerLineage.find((item) => item.digest === digest); }

  async #new(context, api, action) {
    if (context.head.lifecycle === 'ready' && context.head.active) {
      const worker = api.worker(context.head.owner_instance);
      if (worker === undefined || retiredWorker(api.policy, worker.workerInstance)) return this.#owner(context);
      const health = await api.probe(worker, 'owner'); context.precheckedHealth = health;
      if (!health.healthy) return this.#owner(context);
    }
    return this.#accept(context, api, Object.freeze({ expected_head_serial: context.head.head_serial,
      policy_epoch: context.maintenance.maintenance.policy_epoch, mode: 'automatic', action: Object.freeze(action) }));
  }

  async #accept(context, api, input) {
    this.#proposal = input;
    try {
      const observation = await api.direct(context.endpoint).maintenanceAccept(input, context.budget.options());
      this.#proposal = null;
      return this.#observed(context, observation, 'MAINTENANCE_ACCEPTED');
    } catch (error) {
      if (error instanceof RemoteError) this.#proposal = null;
      throw error;
    }
  }

  #observed(context, observation, reason) {
    context.budget.check(); context.maintenance = observation; context.head = observation.status;
    context.phase = observation.status.owner_plan?.phase.kind ?? null;
    this.#recoveryClass = this.#class(observation);
    return [observation.maintenance.pending === null ? 'maintenance_observed' : 'maintenance_pending', reason];
  }

  #class(observation) {
    const pending = observation.maintenance.pending;
    if (pending === null) return null;
    if (pending.work.kind === 'gc_page' || (pending.work.kind === 'compact' && observation.status.storage.plan.phase === 'copying')) return 'maintenance';
    if (pending.work.kind === 'owner_activate' && observation.status.owner_plan?.phase.kind === 'claimed') return 'owner';
    return null;
  }

  async #step(context, api, step, endpoint = context.endpoint) {
    const domain = step.kind === 'owner_resume' ? 'owner' : 'maintenance';
    this.#recoveryClass = HEAVY.has(step.kind) ? domain : null;
    if (HEAVY.has(step.kind) && (!context.recovery || context.recoveryClass !== domain)) return ['waiting', 'RECOVERY_REQUIRES_NEXT_TICK_BUDGET'];
    const observation = await api.direct(endpoint).maintenanceAdvance({ intent: context.maintenance.maintenance.pending.reference, step },
      context.budget.options());
    return this.#observed(context, observation, 'MAINTENANCE_PHASE_OBSERVED');
  }

  async #pending(context, api) {
    const work = context.maintenance.maintenance.pending.work;
    if (work.kind === 'owner_activate') return this.#activation(context, api);
    const kind = work.kind === 'compact' ? context.head.storage.plan.phase === 'copying' ? 'compact_copy' : 'compact_promote' :
      work.kind === 'gc_page' ? work.phase.kind === 'discover' ? 'gc_discover' : 'gc_dispose' : work.kind;
    return this.#step(context, api, { kind });
  }

  async #cancelActivation(context, api) {
    if (!api.policy.modes.cancel) return ['blocked', 'AUTOMATIC_CANCEL_DISABLED'];
    const observation = await api.direct(context.endpoint).maintenanceCancel({ expected_head_serial: context.head.head_serial,
      target: { kind: 'accepted', intent: context.maintenance.maintenance.pending.reference }, pause_after: false }, context.budget.options());
    return this.#observed(context, observation, 'MAINTENANCE_CANCELLED_PAST_UNKNOWN');
  }

  async #activation(context, api) {
    const original = context.maintenance.maintenance.pending.original.payload;
    const policy = this.#approvedOwner(original.owner_policy_digest);
    if (policy === undefined) return ['blocked', 'FOREIGN_OWNER_POLICY'];
    if (!policy.modes.activate) return ['blocked', 'AUTOMATIC_ACTIVATION_DISABLED'];
    const worker = api.worker(original.input.target_worker);
    if (worker === undefined) return ['blocked', 'UNKNOWN_OWNER'];
    if (retiredWorker(api.policy, worker.workerInstance)) return this.#cancelActivation(context, api);
    const marker = context.head.owner_plan;
    if (marker !== null && marker.phase.kind === 'cancelling') return this.#cancelActivation(context, api);
    const health = await api.probe(worker, 'target');
    if (!health.healthy) return health.mature ? this.#cancelActivation(context, api) : ['waiting', 'TARGET_SUSPICION_INCOMPLETE'];
    if (marker !== null && marker.phase.kind === 'claimed') {
      return this.#step(context, api, { kind: 'owner_resume', expected_worker_instance: worker.workerInstance }, worker.endpoint);
    }
    const owner = api.owner(), saved = owner.prepareInput(original.input);
    let observation;
    try { observation = await owner.inspect(saved, context.budget.options()); }
    catch (error) {
      if (!(error instanceof RemoteError && error.code === 'MISSING')) throw error;
      return this.#step(context, api, { kind: 'owner_prepare' });
    }
    api.unchanged(observation.status);
    if (observation.state !== 'prepared') throw new ClientError('STALE', 'The original managed owner phase changed');
    return this.#step(context, api, { kind: 'owner_claim', expected_worker_instance: worker.workerInstance }, worker.endpoint);
  }
}
