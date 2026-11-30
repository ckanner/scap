/** Explicit local maintenance commitments share the owner's finite configuration history. */
import { Buffer } from 'node:buffer';
import { policy, policyDigest } from './maintenance_protocol.js';
import { record, requireValue } from './wire.js';
import { POLICY_HISTORY_LIMIT } from './controller_lineage.js';
import { CONTROLLER_LIMITS } from './controller_policy.js';

export function maintenanceConfiguration(value) {
  record(value, ['policy'], ['previousPolicies']);
  const previous = value.previousPolicies === undefined ? [] : value.previousPolicies;
  requireValue(Array.isArray(previous) && previous.length <= POLICY_HISTORY_LIMIT,
    'Maintenance history exceeds sixteen previous policies');
  const policies = [...previous, value.policy].map(policy);
  const lineage = Object.freeze(policies.map((item) => Object.freeze({ policy: item,
    digest: policyDigest(item), canonical: JSON.stringify(item) })));
  requireValue(new Set(lineage.map((item) => item.digest)).size === lineage.length,
    'Maintenance policy history contains a duplicate');
  requireValue(lineage.reduce((total, item) => total + Buffer.byteLength(item.canonical), 0) <= CONTROLLER_LIMITS.policyBytes,
    'Maintenance history exceeds the shared 64 KiB bound');
  return Object.freeze({ policy: policies.at(-1), previousPolicies: Object.freeze(policies.slice(0, -1)), lineage });
}

export function extendsMaintenance(previous, next) {
  requireValue(next.length >= previous.length && previous.every((item, index) => item.digest === next[index].digest),
    'Reload cannot discard or rewrite approved maintenance history');
}
