"""Tests for the independent model and the declared exploration denominator."""
import unittest
from dataclasses import replace

import check_model
import model
import spec


class ModelTests(unittest.TestCase):
    def test_all_declared_interleavings_preserve_original_effects(self):
        report = check_model.explore()
        self.assertEqual(report['histories'], spec.MODEL['histories'])
        self.assertGreater(report['distinct_terminal_states'], 1)

    def test_first_dispatch_and_invoked_cas_are_both_fenced(self):
        before = model.Authority()
        original = before.command()
        invoked = model.dispatch(before, original)
        after, _ = model.deliver(before, model.configure(before))
        self.assertIsNone(model.dispatch(after, original))
        unchanged, accepted = model.deliver(after, invoked)
        self.assertFalse(accepted)
        self.assertEqual(unchanged, after)
        self.assertEqual(model.legacy_close(after, before.revision), after)

    def test_cancel_unobserved_admission_prevents_late_first_accept(self):
        head = model.Authority()
        original = head.command()
        fenced, accepted = model.deliver(head, model.cancel(head, original))
        self.assertTrue(accepted)
        self.assertIsNone(model.dispatch(fenced, original))
        self.assertEqual(fenced.last.outcome, 'cancelled_admission')

    def test_lost_reply_and_restart_resume_same_intent(self):
        report = check_model.original_recovery()
        self.assertEqual(report['original_reply'], 'UNKNOWN')
        self.assertEqual(len(set(report['effects'])), 2)
        self.assertEqual(report['old_observation'], 'FENCED_PAST_UNKNOWN')

    def test_gc_unknown_preserves_checkpoint_original_etag(self):
        self.assertEqual(check_model.gc_unknown_and_original_etag()['replacement_object_disposition'],
                         'condition_mismatch')

    def test_same_serial_first_winner_does_not_reinterpret_losing_input(self):
        report = check_model.original_first_winner()
        self.assertEqual(report['losing_observation'], 'OTHER_FIRST_WINNER')
        self.assertEqual(report['losing_original_reply'], 'UNKNOWN')

    def test_cancel_requires_exact_current_original_input(self):
        before = model.Authority()
        original = before.command()
        head, _ = model.deliver(before, model.dispatch(before, original))
        for foreign in (replace(original, decision='foreign'), replace(original, policy_epoch=2),
                        replace(original, request_epoch=2), replace(original, expected_serial=2)):
            self.assertIsNone(model.cancel(head, foreign))
        cancelled, accepted = model.deliver(head, model.cancel(head, original))
        self.assertTrue(accepted)
        self.assertIsNone(cancelled.pending)
        self.assertEqual(cancelled.last.outcome, 'cancelled_past_unknown')

    def test_missing_pages_and_old_hash_late_put_are_revisited(self):
        report = check_model.missing_page_and_late_put()
        self.assertEqual(report['all_missing_page_frontier'], 'b')
        self.assertTrue(report['late_put_revisited_from_start'])

    def test_copy_includes_both_retained_roots_and_aborted_high_target(self):
        report = check_model.protected_and_aborted_targets()
        self.assertEqual(len(report['protected_roots']), 3)
        self.assertEqual(report['retired_generation_above_active'], 3)

    def test_cancelled_batch_late_delete_and_nonzero_empty_round_cost(self):
        report = check_model.cancelled_batch_and_empty_rounds()
        self.assertEqual(report['empty_round_rescans'], 6)
        self.assertFalse(report['permanent_empty_marker'])

    def test_each_broken_alternative_has_a_specific_counterexample(self):
        results = check_model.controls()
        self.assertEqual(len(results), 15)
        self.assertTrue(all(result['status'] == 'KILLED' and result['witness'] for result in results))

    def test_half_window_capture_does_not_consume_later_full_window_capture(self):
        report = check_model.full_window_capture_progress()
        self.assertIsNone(report['early_trigger'])
        self.assertEqual(report['full_trigger'], 1)
        self.assertTrue(report['early_capture_keeps_full_window_due'])
        self.assertTrue(report['restart_keeps_completed_boundary'])

    def test_only_actual_owner_active_publication_clears_activation_progress(self):
        report = check_model.owner_active_publication_progress()
        self.assertFalse(report['historical_marker_clears_flag'])
        self.assertFalse(report['failed_cas_clears_flag'])
        self.assertTrue(report['actual_same_cas_clears_flag'])
        self.assertEqual(report['maintenance_attempts_charged'], 0)

    def test_retirement_requires_explicit_original_identity_and_admission(self):
        report = check_model.explicit_retirement_identity()
        self.assertFalse(report['gc_alone_authorizes_final_seal'])
        self.assertTrue(report['original_identity_retained'])
        self.assertTrue(report['late_first_dispatch_fenced'])
        self.assertTrue(report['old_cas_fenced'])

    def test_counter_and_bounded_fixture_meanings_are_not_runtime_claims(self):
        self.assertEqual(spec.STATUS, 'MODEL_ONLY')
        self.assertEqual(spec.ACTUAL_DRAFT['transcript'], 'NOT_FROZEN')
        self.assertEqual(spec.ACTUAL_DRAFT['original_executes'],
                         spec.ACTUAL_DRAFT['scopes'] * spec.ACTUAL_DRAFT['full_windows_per_scope']
                         * spec.ACTUAL_DRAFT['entries_per_window'])
        head = model.Authority(issued_through=2)
        with self.assertRaisesRegex(model.Violation, 'issued-watermark-regressed'):
            head.check()


if __name__ == '__main__':
    unittest.main()
