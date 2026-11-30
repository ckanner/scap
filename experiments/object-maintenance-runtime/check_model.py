#!/usr/bin/env python3
"""Exhaust the declared tiny histories and kill named broken alternatives."""
from copy import deepcopy
from dataclasses import replace
import hashlib
import json
from pathlib import Path

import model
import spec


EVENTS = ('dispatch_a', 'deliver_a', 'dispatch_b', 'deliver_b', 'reconfigure',
          'crash', 'recover', 'complete', 'cancel')
BEFORE = {'deliver_a': {'dispatch_a'}, 'deliver_b': {'dispatch_b'},
          'recover': {'crash'}, 'complete': {'recover'}}


def orders(prefix=(), remaining=EVENTS):
    if not remaining:
        yield prefix
        return
    done = set(prefix)
    for event in remaining:
        if BEFORE.get(event, set()) <= done:
            yield from orders((*prefix, event), tuple(item for item in remaining if item != event))


def history(events):
    head = model.Authority()
    original = head.command()
    invoked = {}
    crashed = False
    for event in events:
        if event.startswith('dispatch_'):
            invoked[event[-1]] = model.dispatch(head, original)
        elif event.startswith('deliver_'):
            head, _ = model.deliver(head, invoked[event[-1]])
        elif event == 'reconfigure':
            head, _ = model.deliver(head, model.configure(head))
        elif event == 'crash':
            # Client memory disappears, not already invoked network messages.
            crashed = True
        elif event == 'recover':
            model.require(crashed, 'recovery-preceded-crash')
            model.require(model.observe(head, original) in (
                'CURRENT_PENDING', 'CURRENT_TERMINAL', 'FENCED_PAST_UNKNOWN', 'ADMISSION_UNRESOLVED'),
                'observation-invented-ack')
            invoked['resume'] = model.resume(head)
        elif event == 'complete':
            head, _ = model.deliver(head, invoked['resume'])
        elif event == 'cancel':
            head, _ = model.deliver(head, model.cancel(head, original))
        else:
            raise ValueError(event)
        head.check()
    model.require(len(head.effects) <= 1, 'effect-replayed')
    return head


def explore():
    count, terminals = 0, set()
    for events in orders():
        result = history(events)
        terminals.add(result)
        count += 1
        model.require(count <= spec.MODEL['histories'], 'model-history-bound')
    model.require(count == spec.MODEL['histories'], 'model-history-denominator')
    return {'histories': count, 'distinct_terminal_states': len(terminals),
            'events_per_history': len(EVENTS), 'original_accepts_per_history': 2}


def original_recovery():
    head = model.Authority()
    original = head.command()
    first = model.dispatch(head, original)
    duplicate = model.dispatch(head, original)
    head, accepted = model.deliver(head, first)
    model.require(accepted, 'first-intent-missing')
    # The successful CAS reply is deliberately lost; restart has only HEAD.
    head = deepcopy(head)
    model.require(model.observe(head, original) == 'CURRENT_PENDING', 'unknown-rewritten')
    head, accepted = model.deliver(head, model.resume(head))
    model.require(accepted and head.effects == (original.identity,), 'same-intent-not-completed')
    head, duplicate_accepted = model.deliver(head, duplicate)
    model.require(not duplicate_accepted, 'old-candidate-refreshed')
    model.require(model.observe(head, original) == 'CURRENT_TERMINAL', 'terminal-proof-lost')
    head, _ = model.deliver(head, model.configure(head))
    later = head.command()
    head, _ = model.deliver(head, model.dispatch(head, later))
    head, _ = model.deliver(head, model.resume(head))
    model.require(head.effects == (original.identity, later.identity)
                  and model.observe(head, original) == 'FENCED_PAST_UNKNOWN', 'past-unknown-laundered')
    head.check()
    return {'effects': list(head.effects), 'old_observation': model.observe(head, original),
            'original_reply': 'UNKNOWN'}


def original_first_winner():
    head = model.Authority()
    first = head.command()
    other = replace(first, decision='different-original-input')
    invoked_first, invoked_other = model.dispatch(head, first), model.dispatch(head, other)
    head, _ = model.deliver(head, invoked_first)
    head, accepted = model.deliver(head, invoked_other)
    model.require(not accepted and model.observe(head, other) == 'OTHER_FIRST_WINNER',
                  'first-winner-input-not-bound')
    model.require(model.resume(head, other) is None, 'loser-minted-continuation')
    model.require(model.cancel(head, other) is None, 'cancelled-foreign-intent')
    head, _ = model.deliver(head, model.resume(head, first))
    model.require(model.observe(head, first) == 'CURRENT_TERMINAL'
                  and model.observe(head, other) == 'OTHER_FIRST_WINNER', 'first-winner-input-not-bound')
    return {'same_proposal_serial': first.identity, 'losing_observation': 'OTHER_FIRST_WINNER',
            'losing_original_reply': 'UNKNOWN'}


def gc_unknown_and_original_etag():
    collector = model.Collector()
    collector.objects[1, 'a'] = 'etag-original-a'
    collector.objects[1, 'b'] = 'etag-original-b'
    collector.page()
    call = collector.invoke('a')
    model.require(collector.deliver_delete(call) == 'applied', 'delete-not-applied')
    # No disposition was delivered to this process; restart from durable batch.
    collector = deepcopy(collector)
    model.require(collector.batch.dispositions['a'] == 'pending', 'lost-delete-rewritten')
    collector.objects[1, 'b'] = 'etag-new-b'
    collector.settle()
    model.require(collector.batch.dispositions == {'a': 'observed_absent', 'b': 'condition_mismatch'},
                  'original-condition-not-preserved')
    model.require(collector.sent[-1].original_etag == 'etag-original-b', 'delete-etag-refreshed')
    collector.finish()
    model.require(collector.objects[1, 'b'] == 'etag-new-b', 'new-etag-deleted')
    return {'unknown_delete_resumed_as': 'observed_absent',
            'replacement_object_disposition': 'condition_mismatch'}


def missing_page_and_late_put():
    missing = model.Collector()
    for key in ('a', 'b', 'c'):
        missing.objects[1, key] = key
    missing.page(disappear_after_list=True)
    model.require(missing.batch is None and missing.cursor.after == 'b', 'missing-page-progress-lost')
    missing = deepcopy(missing)
    missing.step()
    missing.step()
    model.require(not any(g == 1 for g, _ in missing.objects), 'missing-page-resume-skipped-key')

    collector = model.Collector()
    for key in ('a', 'b', 'c'):
        collector.objects[1, key] = key
    collector.page()
    late_delete = collector.invoke('a')
    collector.settle()
    collector.finish()
    model.require(collector.cursor.after == 'b', 'nonempty-frontier-not-persisted')
    collector.objects[1, 'a'] = 'late-put-etag'
    model.require(collector.deliver_delete(late_delete) == 'condition_mismatch', 'late-delete-retargeted')
    for _ in range(spec.MODEL['gc_actions']):
        collector.step()
        if collector.cursor.round >= 2 and (1, 'a') not in collector.objects:
            break
    else:
        raise model.Violation('late-orphan-starved')
    model.require((2, 1, None) in collector.visits, 'no-fair-from-start-rescan')
    collector.check()
    return {'all_missing_page_frontier': 'b', 'late_put_revisited_from_start': True,
            'late_delete_kept_original_condition': True}


def protected_and_aborted_targets():
    collector = model.Collector()
    collector.objects[3, 'aborted-copy'] = 'old-target'
    model.require(collector.retired(3) and 3 > collector.active, 'aborted-high-target-missed')
    required = set(collector.required)
    model.require(not model.promote({'live', 'retained-a'}, required), 'partial-copy-sealed')
    model.require(model.promote(set(required), required), 'complete-copy-not-sealed')
    for _ in range(spec.MODEL['gc_actions']):
        collector.step()
        if (3, 'aborted-copy') not in collector.objects:
            break
    else:
        raise model.Violation('aborted-high-target-missed')
    collector.check()
    return {'protected_roots': sorted(required), 'retired_generation_above_active': 3}


def cancelled_batch_and_empty_rounds():
    collector = model.Collector()
    collector.objects[1, 'orphan'] = 'original'
    collector.page()
    old_cursor = collector.cursor
    late = collector.invoke('orphan')
    collector.cancel()
    model.require(collector.cursor == old_cursor, 'cancel-skipped-cursor')
    model.require(collector.deliver_delete(late) == 'applied', 'late-delete-no-longer-safe')
    while collector.cursor.round < 4:
        collector.step()
        model.require(len(collector.visits) <= spec.MODEL['gc_actions'], 'model-gc-bound')
    listed = [(round_, g) for round_, g, _ in collector.visits if g != collector.active]
    model.require(all((round_, g) in listed for round_ in (1, 2, 3) for g in (1, 3)),
                  'empty-generation-forgotten')
    collector.check()
    return {'rounds': 3, 'retired_prefix_visits_including_cancelled_page': len(listed),
            'empty_round_rescans': len(listed) - 1,
            'permanent_empty_marker': False}


def full_window_capture_progress():
    captured_through = 0
    early = model.CaptureBoundary(epoch=1, full=False)
    captured_through = early.complete(captured_through)
    model.require(early.trigger_epoch is None and captured_through == 0,
                  'early-capture-consumed-full-boundary')
    full = model.CaptureBoundary(epoch=1, full=True)
    model.require(model.capture_due(full.epoch, full.full, captured_through),
                  'early-capture-consumed-full-boundary')
    captured_through = full.complete(captured_through)
    captured_through = deepcopy(captured_through)  # Only durable HEAD survives.
    model.require(not model.capture_due(1, True, captured_through),
                  'same-full-window-recaptured-forever')
    model.require(model.capture_due(2, True, captured_through),
                  'next-full-window-capture-skipped')
    return {'early_trigger': early.trigger_epoch, 'full_trigger': full.trigger_epoch,
            'early_capture_keeps_full_window_due': True,
            'restart_keeps_completed_boundary': True}


def owner_active_publication_progress():
    head = model.OwnerAuthority()
    model.require(model.owner_active(head, 'historical-active-owner') is None,
                  'historical-active-cleared-flag')
    foreign_pending = replace(head, maintenance_pending='foreign-maintenance-intent')
    model.require(model.owner_active(foreign_pending, head.owner_reference) is None,
                  'foreign-pending-owner-cleared-flag')
    candidate = model.owner_active(head, head.owner_reference)
    competing = replace(head, serial=head.serial + 1)
    unchanged, accepted = model.deliver(competing, candidate)
    model.require(not accepted and unchanged.need_activation, 'failed-cas-cleared-flag')
    complete, accepted = model.deliver(head, candidate)
    model.require(accepted and complete.active and not complete.need_activation,
                  'active-publication-kept-stale-flag')
    return {'historical_marker_clears_flag': False, 'failed_cas_clears_flag': False,
            'actual_same_cas_clears_flag': True, 'maintenance_attempts_charged': 0}


def explicit_retirement_identity():
    head = model.RetirementAuthority()
    original = model.RetirementDecision()
    model.require(model.retirement_admit(head, replace(original, mode='automatic')) is None,
                  'gc-policy-expanded-to-final-seal')
    model.require(model.retirement_admit(head, replace(original, source='reused-name-identity')) is None,
                  'retirement-source-retargeted')
    invoked = model.retirement_admit(head, original)
    changed = replace(head, serial=head.serial + 1)
    model.require(model.retirement_admit(changed, original) is None,
                  'retirement-admission-retargeted')
    _, accepted = model.deliver(changed, invoked)
    model.require(not accepted, 'retirement-admission-retargeted')
    accepted_head, accepted = model.deliver(head, invoked)
    model.require(accepted and accepted_head.pending == original, 'explicit-retirement-not-durable')
    return {'gc_alone_authorizes_final_seal': False, 'original_identity_retained': True,
            'late_first_dispatch_fenced': True, 'old_cas_fenced': True}


def broken_external_policy():
    head = model.Authority()
    original = head.command()
    independent_journal_policy = 2
    # Only the journal moved. The original database request still passes HEAD.
    head, _ = model.deliver(head, model.dispatch(head, original))
    model.require(head.pending.policy_epoch == independent_journal_policy, 'external-policy-not-head-fenced')


def broken_legacy_revision():
    head = model.Authority()
    head, _ = model.deliver(head, model.configure(head))
    model.require(head.serial == 2 and head.revision == 1, 'fixture-not-technical-change')
    model.legacy_close(head, 1, enforce_guard=False).check()


def broken_cursor():
    collector = model.Collector()
    collector.objects[1, 'a'] = 'original'
    collector.page()
    collector.cursor = collector.cursor.next(collector.allocated, None, True)
    collector.check()


def broken_retained_copy():
    model.promote({'live'}, {'live', 'retained-a', 'retained-b'}, verify=False)


def broken_empty_memory():
    collector = model.Collector()
    collector.page()  # Empty generation 1 was observed once.
    remembered_empty = {1}
    collector.objects[1, 'late-a'] = 'late-put'
    for _ in range(spec.MODEL['gc_actions']):
        if collector.cursor.generation in remembered_empty:
            collector.cursor = collector.cursor.next(collector.allocated, None, True)
        else:
            collector.step()
    model.require((1, 'late-a') not in collector.objects, 'late-orphan-starved')


def broken_refresh_etag():
    collector = model.Collector()
    collector.objects[1, 'a'] = 'original'
    collector.page()
    collector.objects[1, 'a'] = 'replacement'
    rewritten = model.Delete(1, 'a', collector.objects[1, 'a'])
    model.require(rewritten.original_etag == collector.batch.originals['a'], 'delete-etag-refreshed')


def broken_identity_reuse():
    head = model.Authority()
    head, _ = model.deliver(head, model.dispatch(head, head.command()))
    head, _ = model.deliver(head, model.resume(head))
    replace(head, accepted=(*head.accepted, head.accepted[0])).check()


def broken_active_delete():
    collector = model.Collector()
    collector.deliver_delete(model.Delete(2, 'live', 'protected-live'))


def broken_retirement_order():
    collector = model.Collector()
    wrong_predicate = lambda g: 1 <= g < collector.active
    model.require(wrong_predicate(3) == collector.retired(3), 'aborted-high-target-missed')


def broken_first_winner_ref():
    head = model.Authority()
    original = head.command()
    loser = replace(original, decision='different-original-input')
    head, _ = model.deliver(head, model.dispatch(head, original))
    serial_only_brand = head.pending.identity == loser.identity
    model.require(not serial_only_brand or head.pending.matches(loser), 'first-winner-input-not-bound')


def broken_foreign_cancel():
    head = model.Authority()
    first = head.command()
    loser = replace(first, decision='different-original-input')
    head, _ = model.deliver(head, model.dispatch(head, first))
    # The former model accepted any original whenever some pending existed.
    cancel_without_matching = head.pending is not None
    model.require(not cancel_without_matching or head.pending.matches(loser), 'cancelled-foreign-intent')


def broken_early_capture_credit():
    early = model.CaptureBoundary(epoch=1, full=False)
    wrong_captured_through = early.epoch
    model.require(model.capture_due(1, True, wrong_captured_through),
                  'early-capture-consumed-full-boundary')


def broken_historical_activation_credit():
    replace(model.OwnerAuthority(), need_activation=False).check()


def broken_final_seal_policy():
    head = model.RetirementAuthority()
    automatic = model.RetirementDecision(mode='automatic')
    replace(head, serial=2, pending=automatic).check()


def broken_retirement_source():
    head = model.RetirementAuthority()
    foreign = model.RetirementDecision(source='reused-name-identity')
    replace(head, serial=2, pending=foreign).check()


BROKEN = (
    ('external_policy_only', 'external-policy-not-head-fenced', broken_external_policy,
     ['queue original S=1/policy=1 request', 'change only journal to policy=2', 'old first dispatch accepts at HEAD']),
    ('legacy_revision_only', 'effect-without-accepted-intent', broken_legacy_revision,
     ['save legacy R=1', 'technical policy CAS gives S=2/R=1', 'old legacy close mutates after policy change']),
    ('cursor_before_effect', 'cursor-ahead-of-pending-batch', broken_cursor,
     ['capture original batch', 'advance cursor while disposition is pending', 'crash would skip its completion']),
    ('omit_retained_copy', 'copy-omitted-retained-root', broken_retained_copy,
     ['copy live root only', 'force promote without both retained roots']),
    ('remember_empty_forever', 'late-orphan-starved', broken_empty_memory,
     ['observe retired generation empty', 'late PUT appears', 'all future rounds skip remembered generation']),
    ('refresh_delete_etag', 'delete-etag-refreshed', broken_refresh_etag,
     ['persist original ETag', 'fresh inspect sees replacement', 'retarget original DELETE to replacement ETag']),
    ('reuse_intent_identity', 'intent-identity-reused', broken_identity_reuse,
     ['accept and complete intent', 'reuse that identity in a later accepted intent']),
    ('delete_active_generation', 'delete-protected-generation', broken_active_delete,
     ['current root is in A=2', 'attempt DELETE in A without irreversible retirement']),
    ('retire_only_below_active', 'aborted-high-target-missed', broken_retirement_order,
     ['A=2 and M=3', 'target 3 was aborted', 'g<A rule omits retired generation 3']),
    ('serial_only_intent_ref', 'first-winner-input-not-bound', broken_first_winner_ref,
     ['two different original inputs propose the same S+1', 'one wins', 'loser claims winner using serial alone']),
    ('cancel_foreign_original', 'cancelled-foreign-intent', broken_foreign_cancel,
     ['one exact original intent is accepted', 'another original is presented to cancel',
      'cancel checks pending existence but ignores the complete original reference']),
    ('half_window_capture_credit', 'early-capture-consumed-full-boundary', broken_early_capture_credit,
     ['explicit capture while current window is half full', 'incorrectly advance captured epoch',
      'the same window fills and its required pre-close capture is skipped']),
    ('historical_activation_credit', 'activation-flag-cleared-without-publication', broken_historical_activation_credit,
     ['need_activation is durable true', 'observe a historical Active marker',
      'clear the flag without the original current owner publication']),
    ('gc_grants_final_seal', 'gc-policy-expanded-to-final-seal', broken_final_seal_policy,
     ['policy authorizes GC for retired generations', 'automatic controller accepts final-A seal']),
    ('retarget_retirement_identity', 'retirement-source-retargeted', broken_retirement_source,
     ['persist original deletion identity', 'a reused name has a different creation',
      'accept that unrelated identity as the original retirement source']),
)


def controls():
    result = []
    for name, expected, run, witness in BROKEN:
        try:
            run()
        except model.Violation as error:
            model.require(error.rule == expected, 'negative-control-wrong-rejection')
            result.append({'name': name, 'expected_rule': expected, 'status': 'KILLED', 'witness': witness})
        else:
            raise model.Violation('negative-control-survived-' + name)
    return result


def source_manifest():
    here = Path(__file__).resolve().parent
    root = here.parents[1]
    paths = [*sorted(here.glob('*.py')), *sorted(here.glob('*.md')),
             root / 'docs/architecture/continuous-maintenance.md']
    return {str(path.relative_to(root)): hashlib.sha256(path.read_bytes()).hexdigest() for path in paths}


def verify():
    positive = {
        'original_recovery': original_recovery(),
        'original_first_winner': original_first_winner(),
        'gc_unknown_and_original_etag': gc_unknown_and_original_etag(),
        'missing_page_and_late_put': missing_page_and_late_put(),
        'protected_and_aborted_targets': protected_and_aborted_targets(),
        'cancelled_batch_and_empty_rounds': cancelled_batch_and_empty_rounds(),
        'full_window_capture_progress': full_window_capture_progress(),
        'owner_active_publication_progress': owner_active_publication_progress(),
        'explicit_retirement_identity': explicit_retirement_identity(),
    }
    return {'status': 'MODEL_PASSED', 'profile': spec.NAME, 'sources': source_manifest(),
            'assumptions': list(spec.ASSUMPTIONS), 'bounds': spec.MODEL,
            'interleavings': explore(), 'positive_scenarios': positive, 'negative_controls': controls(),
            'production_implementation': 'NOT_EVALUATED_BY_MODEL', 'actual_runtime': 'NOT_RUN',
            'aws_standard': 'NOT_RUN', 'production_slo': 'NOT_RUN'}


if __name__ == '__main__':
    encoded = json.dumps(verify(), indent=2, sort_keys=True).encode()
    model.require(len(encoded) <= spec.MODEL['report_bytes'], 'model-report-budget')
    print(encoded.decode())
