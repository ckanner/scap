"""Design-model checks only. No S3, native SQLite, SDK, or production coverage."""

from __future__ import annotations

import unittest
from dataclasses import replace

from model import (Barrier, History, Publication, Sample, closure_edge_projection, interval_soundness,
                   late_get_counterexample, negative_controls, range_aggregate_reads,
                   search_ring, select_utc, slot_intervals, state_machine_paths)
from spec import (CAPACITIES, ENTRY_BYTES, IO, U64_MAX, ContractError, append_nodes,
                  capacity, checked_add, coordinates, layout, wire_size_bounds)


class ContractCase(unittest.TestCase):
    def rejects(self, reason, function, *args, **kwargs):
        with self.assertRaisesRegex(ContractError, "^" + reason + "$"):
            function(*args, **kwargs)

    def history(self, clock=False):
        history = History()
        history.enable(64, before=Sample("clock", 1, 1, 1, 1) if clock else None)
        return history

    def commit(self, history, count=1, **kwargs):
        candidate = history.prepare(count, count, **kwargs)
        self.assertIsNotNone(candidate)
        history.publish(candidate)
        return candidate


class LayoutTests(ContractCase):
    def test_maximum_layout_counts_every_node_and_envelope(self):
        maximum = layout(65536)
        self.assertEqual((maximum.leaves, maximum.branches, maximum.roots, maximum.nodes),
                         (2048, 64, 1, 2113))
        self.assertEqual(maximum.reserved_index_bytes, 136347648)
        minimum = layout(64)
        self.assertEqual((minimum.leaves, minimum.branches, minimum.nodes), (2, 1, 4))
        self.assertEqual(minimum.reserved_index_bytes, 196608)

    def test_only_fixed_power_of_two_capacities(self):
        for value in CAPACITIES:
            self.assertEqual(capacity(value), value)
        for value in (True, 0, 32, 63, 65, 1000, 65537, 131072):
            self.rejects("CAPACITY", capacity, value)

    def test_every_scalar_width_fits_the_existing_object_envelope(self):
        sizes = wire_size_bounds()
        self.assertEqual(sizes["entry"], 1508)
        self.assertLessEqual(sizes["entry"], ENTRY_BYTES)
        self.assertLessEqual(sizes["leaf"], 65536)
        self.assertLessEqual(sizes["branch"], 32768)
        self.assertLessEqual(sizes["root"], 32768)
        self.assertLessEqual(sizes["time_source"], 256)
        self.assertLessEqual(sizes["history_slot"], 4096)

    def test_append_bound_includes_ring_wrap_and_leaf_branch_splits(self):
        maximum = (0, 0, 0)
        # All residues at the 1024-slot branch boundary and all group widths.
        # Larger capacities repeat this pattern; small capacities also wrap.
        for size in (64, 128, 1024, 2048, 65536):
            for first in range(min(size, 1024)):
                for members in range(1, 65):
                    leaves, branches, roots = append_nodes(first, members, size)
                    self.assertLessEqual(leaves, 3)
                    self.assertLessEqual(branches, 2)
                    self.assertEqual(roots, 1)
                    self.assertLessEqual(leaves + branches + roots, 6)
                    maximum = tuple(max(left, right) for left, right in
                                    zip(maximum, (leaves, branches, roots)))
        self.assertEqual(maximum, (3, 2, 1))
        self.assertEqual(sum(IO["append_incremental"].values()), 18)

    def test_absolute_sequence_never_wraps_even_when_slot_wraps(self):
        self.assertEqual(coordinates(0, 64), coordinates(64, 64))
        self.assertEqual(checked_add(U64_MAX - 1, 1), U64_MAX)
        self.rejects("INTEGER_OVERFLOW", checked_add, U64_MAX, 1)
        self.rejects("INTEGER_TYPE", checked_add, True, 1)
        self.rejects("INTEGER_RANGE", checked_add, -1, 1)
        self.rejects("INTEGER_OVERFLOW", append_nodes, U64_MAX, 2, 64)

    def test_standalone_operation_budgets_include_head_and_exact_readbacks(self):
        expected = {"enable": 9, "point": 5, "trim": 20, "seal_history": 2,
                    "abandon": 2, "time_seal": 11, "utc_select": 30}
        for name, total in expected.items():
            self.assertEqual(sum(IO[name].values()), total)
        self.assertEqual(IO["physical_fault_head_get"], 1)

    def test_range_summaries_and_searches_include_expired_boundary_candidates(self):
        for size in (64, 128, 1024, 2048, 65536):
            positions = sorted({position for position in
                                (0, 1, 31, 32, 33, 1023, 1024, size // 2, size - 2, size - 1)
                                if 0 <= position < size})
            qualifiers = (frozenset(), frozenset({0, size - 1}), frozenset(positions),
                          frozenset({size // 2}))
            for first in positions:
                for length in sorted({1, 2, 31, 32, 33, size // 2, size - 1, size}):
                    if length > size:
                        continue
                    last = first + length - 1
                    self.assertLessEqual(len(slot_intervals(first, last, size)), 2)
                    self.assertLessEqual(range_aggregate_reads(first, last, size), 9)
                    for qualifying in qualifiers:
                        expected = [first + ((slot - (first & (size - 1))) & (size - 1))
                                    for slot in qualifying]
                        expected = [sequence for sequence in expected if sequence <= last]
                        for reverse in (False, True):
                            found, reads = search_ring(first, last, size, qualifying, reverse=reverse)
                            wanted = (max(expected) if reverse else min(expected)) if expected else None
                            self.assertEqual(found, wanted)
                            self.assertLessEqual(reads, 14)

    def test_search_wrap_preserves_logical_sequence_order(self):
        self.assertEqual(slot_intervals(62, 67, 64), ((62, 63), (0, 3)))
        qualifying = frozenset({0, 1, 63})
        self.assertEqual(search_ring(62, 67, 64, qualifying)[0], 63)
        self.assertEqual(search_ring(62, 67, 64, qualifying, reverse=True)[0], 65)


class CommitTests(ContractCase):
    def test_anchor_uses_current_state_without_old_request_receipt(self):
        history = History()
        history.sequence, history.revision, history.serial = 7, 20, 30
        history.enable(64)
        entry = history.ring.point(7, history.first, history.last)
        self.assertEqual((entry.kind, entry.sequence, entry.revision), ("anchor", 7, 20))
        self.assertEqual(history.epoch, 31)
        self.assertEqual(history.sql_started, 0)

    def test_anchor_counts_against_group_capacity_before_sql(self):
        history = self.history()
        self.assertEqual(history.free(), 63)
        basis = history.copy_basis()
        self.assertIsNone(history.prepare(64, 64))
        self.assertEqual(history.sql_started, 0)
        self.assertEqual(history.copy_basis(), basis)

    def test_full_capacity_refuses_single_before_sql(self):
        history = self.history()
        self.commit(history, 63)
        self.assertEqual(history.free(), 0)
        attempted = history.sql_started
        self.rejects("HISTORY_FULL", history.prepare, 1, 1)
        self.assertEqual(history.sql_started, attempted)

    def test_history_abandon_room_is_added_to_inherited_head10_debt(self):
        history = self.history()
        history.inherited_cleanup_debt = 2
        history.serial = U64_MAX - 3
        history.audit()
        self.rejects("HISTORY_CLEANUP_ROOM", history.prepare, 1, 1)
        self.assertIsNone(history.prepare(2, 2))
        self.assertEqual(history.sql_started, 0)
        self.rejects("HISTORY_CLEANUP_ROOM", history.revoke)
        self.assertEqual(history.serial, U64_MAX - 3)
        history.abandon()
        self.assertEqual(history.serial, U64_MAX - 2)
        history.room(history.serial)

    def test_room_is_rechecked_on_actual_published_group_candidate(self):
        history = self.history()
        candidate = history.prepare(3, 2, failed=True)
        history.inherited_cleanup_debt = U64_MAX - history.serial - 1
        self.rejects("HISTORY_CLEANUP_ROOM", history.publish, candidate)
        self.assertEqual((history.sequence, history.last), (0, 0))

    def test_first_failed_member_is_consumed_but_not_history(self):
        history = self.history()
        candidate = history.prepare(8, 3, failed=True)
        self.assertEqual(history.sql_started, 4)
        self.assertEqual(len(candidate.entries), 3)
        history.publish(candidate)
        self.assertEqual((history.sequence, history.last), (3, 3))
        self.assertEqual(len(history.ring.live(history.first, history.last)), 4)

    def test_first_sql_error_publishes_no_data_or_history(self):
        history = self.history()
        basis = history.copy_basis()
        candidate = history.prepare(4, 0, failed=True)
        self.assertEqual(history.publish(candidate), "ENGINE")
        self.assertEqual(history.copy_basis(), basis)
        self.assertEqual(history.sql_started, 1)

    def test_missing_history_dependency_cannot_publish_data(self):
        history = self.history()
        candidate = history.prepare(2, 2)
        basis = history.copy_basis()
        self.rejects("MISSING_HISTORY_DEPENDENCY", history.publish, candidate, dependencies=False)
        self.assertEqual(history.copy_basis(), basis)
        self.assertTrue(all(entry.root not in history.closure() for entry in candidate.entries))

    def test_original_412_fences_unpublished_history_candidate(self):
        history = self.history()
        candidate = history.prepare(2, 2)
        history.revoke()
        basis = history.copy_basis()
        self.rejects("ORIGINAL_HEAD_CONDITION", history.publish, candidate)
        self.assertEqual(history.copy_basis(), basis)

    def test_remote_acceptance_native_failure_preserves_history_and_cbu(self):
        history = self.history()
        candidate = history.prepare(2, 2)
        self.assertEqual(history.publish(candidate, native_published=False), "CBU")
        self.assertEqual(history.last, 2)
        self.assertTrue({entry.root for entry in candidate.entries} <= history.closure())

    def test_same_data_root_still_consumes_a_fresh_successful_sequence(self):
        history = self.history()
        candidate = history.prepare(1, 1)
        entry = replace(candidate.entries[0], root=history.current_root)
        candidate = replace(candidate, entries=(entry,), publication=replace(
            candidate.publication, roots=(entry.root,)))
        history.publish(candidate)
        self.assertEqual(history.sequence, 1)
        self.assertEqual(len(history.ring.live(history.first, history.last)), 2)
        self.assertEqual(len(history.closure()), 1)

    def test_management_serials_need_not_be_consecutive_data_publications(self):
        history = self.history()
        self.commit(history)
        old = history.publications[-1]
        history.revoke()
        history.revoke()
        self.commit(history)
        new = history.publications[-1]
        self.assertEqual(new.first, old.last + 1)
        self.assertEqual(new.serial, old.serial + 3)
        history.audit()


class TimeSealTests(ContractCase):
    def test_lost_response_stays_unknown_after_time_evidence_seals(self):
        history = self.history(clock=True)
        candidate = history.prepare(1, 1, now=3, before=Sample("clock", 1, 2, 2, 2))
        self.assertEqual(history.publish(candidate, response_lost=True), "UNKNOWN")
        sequence, revision = history.sequence, history.revision
        serial = history.serial
        proof = history.observe(1, now=4)
        history.seal_time(proof, Sample("clock", 1, 4, 5, 4))
        self.assertEqual(history.original[candidate.identity], "UNKNOWN")
        self.assertEqual((history.sequence, history.revision), (sequence, revision))
        self.assertEqual(history.serial, serial + 1)

    def test_time_seal_failure_does_not_remove_acknowledged_sequence(self):
        history = self.history(clock=True)
        candidate = self.commit(history, now=3, before=Sample("clock", 1, 2, 2, 2))
        proof = history.observe(1, now=4)
        basis = history.copy_basis()
        self.rejects("TIME_EPOCH", history.seal_time, proof, Sample("clock", 2, 4, 4, 4))
        self.assertEqual(history.copy_basis(), basis)
        self.assertEqual(history.original[candidate.identity], "ACK")

    def test_no_lower_evidence_cannot_be_fabricated_later(self):
        history = self.history()
        self.commit(history)
        self.rejects("TIME_UNAVAILABLE", history.seal_time, history.observe(1, now=4),
                     Sample("clock", 1, 4, 4, 4))

    def test_clock_discontinuity_keeps_sql_with_unavailable_time(self):
        history = self.history(clock=True)
        self.commit(history, now=3, before=Sample("clock", 2, 2, 2, 2))
        self.assertIsNone(history.publications[-1].before)
        self.assertEqual(history.sequence, 1)

    def test_unpublished_object_is_not_proof_of_original_acceptance(self):
        history = self.history(clock=True)
        history.prepare(1, 1, now=3, before=Sample("clock", 1, 2, 2, 2))
        self.rejects("PUBLICATION_NOT_ACCEPTED", history.observe, 1, now=4)

    def test_time_seal_original_candidate_is_not_rebound_after_trim(self):
        history = self.history(clock=True)
        self.commit(history, now=3, before=Sample("clock", 1, 2, 2, 2))
        proof = history.observe(1, now=4)
        history.trim(1)
        self.rejects("ORIGINAL_TIME_SEAL_CONDITION", history.seal_time, proof,
                     Sample("clock", 1, 5, 5, 5))

    def test_sealed_interval_may_only_tighten(self):
        history = self.history(clock=True)
        self.commit(history, now=3, before=Sample("clock", 1, 2, 2, 2))
        history.seal_time(history.observe(1, now=4), Sample("clock", 1, 4, 12, 4))
        history.seal_time(history.observe(1, now=5), Sample("clock", 1, 5, 10, 5))
        proof = history.observe(1, now=6)
        self.rejects("TIME_EVIDENCE_NOT_TIGHTER", history.seal_time, proof,
                     Sample("clock", 1, 6, 11, 6))
        self.assertEqual(history.publications[-1].after.upper, 10)


class RetentionTests(ContractCase):
    def test_trim_preserves_a_complete_first_publication(self):
        history = self.history()
        self.commit(history, 3)
        self.rejects("TRIM_GROUP_BOUNDARY", history.trim, 2)
        history.trim(1)
        self.assertEqual([entry.sequence for entry in history.ring.live(1, 3)], [1, 2, 3])
        self.assertEqual(history.publications[0].roots, tuple(
            entry.root for entry in history.ring.live(1, 3)))

    def test_expired_slot_metadata_is_copied_without_retaining_its_data_root(self):
        history = self.history()
        expired = history.current_root
        self.commit(history, 2)
        history.trim(1)
        self.assertIn(expired, history.index_metadata())
        self.assertNotIn(expired, history.closure())
        history.reclaim()
        self.assertNotIn(expired, history.payloads)
        history.audit()

    def test_binding_digests_do_not_reintroduce_old_index_or_head_versions(self):
        metadata, roots = closure_edge_projection()
        self.assertEqual(metadata, {"index-current", "leaf-current"})
        self.assertEqual(roots, {"root-live", "root-pinned"})
        for field in ("accepted_index_root", "accepted_head_hash", "descriptor_index_root"):
            mutated_metadata, mutated_roots = closure_edge_projection(field)
            self.assertTrue(mutated_metadata - metadata)
            self.assertNotEqual((mutated_metadata, mutated_roots), (metadata, roots))

    def test_expired_metadata_cannot_be_silently_removed_without_new_index_root(self):
        history = self.history()
        for _ in range(3):
            self.commit(history)
        history.trim(3)
        del history.ring.slots[1]
        self.rejects("PHYSICAL_INDEX_GAP", history.audit)

    def test_many_ring_cycles_reuse_only_expired_slots(self):
        history = self.history()
        for _ in range(40):
            self.commit(history, 8)
            history.trim(history.publications[-1].first)
            history.reclaim()
        self.assertEqual(history.sequence, 320)
        self.assertEqual(len(history.ring.slots), 64)
        self.assertEqual(len(history.ring.live(history.first, history.last)), 8)
        self.assertEqual(history.free(), 56)
        history.audit()

    def test_v2_history_capture_separates_source_from_admission_revision(self):
        history = self.history()
        self.commit(history, 3)
        selected = history.select(0)
        descriptor = history.accept_pin(selected)
        self.assertEqual(descriptor.version, 2)
        self.assertLess(descriptor.entry.revision, descriptor.admission_revision)
        self.assertEqual(descriptor.admission_serial, history.serial)
        history.capture(descriptor)
        history.trim(1)
        history.reclaim()
        self.assertIn(descriptor.entry.root, history.payloads)

    def test_selection_before_trim_cannot_be_rebound_to_new_head(self):
        history = self.history()
        self.commit(history, 3)
        selected = history.select(0)
        history.trim(1)
        self.rejects("ORIGINAL_HISTORY_SELECTION", history.accept_pin, selected)

    def test_pending_history_capture_blocks_conflicting_root_changes(self):
        history = self.history()
        self.commit(history, 3)
        descriptor = history.accept_pin(history.select(1))
        self.rejects("HISTORY_CAPTURE_PENDING", history.trim, 1)
        self.rejects("HISTORY_CAPTURE_PENDING", history.prepare, 1, 1)
        history.capture(descriptor)

    def test_revocation_fences_original_capture_and_requires_new_identity(self):
        history = self.history()
        old = history.accept_pin(history.select(0))
        history.revoke()
        self.rejects("ORIGINAL_CAPTURE_CONDITION", history.capture, old)
        history.cancel_capture()
        new = history.accept_pin(history.select(0))
        self.assertNotEqual(new.identity, old.identity)
        history.capture(new)

    def test_copy_basis_binds_time_evidence_and_exact_head10_maintenance(self):
        history = self.history(clock=True)
        self.commit(history, now=3, before=Sample("clock", 1, 2, 2, 2))
        old = history.copy_basis()
        maintenance = history.maintenance
        history.seal_time(history.observe(1, now=4), Sample("clock", 1, 4, 4, 4))
        self.assertNotEqual(history.copy_basis(), old)
        self.assertEqual(history.maintenance, maintenance)

    def test_reenable_requires_explicit_abandon_and_never_reuses_epoch(self):
        history = self.history()
        first_epoch = history.epoch
        old = history.select(0)
        history.seal_history()
        self.rejects("EXPLICIT_ABANDON_REQUIRED", history.enable, 64)
        self.rejects("HISTORY_SEALED", history.prepare, 1, 1)
        history.commit_without_history()
        self.assertEqual((history.last, history.sequence), (0, 1))
        history.abandon()
        history.enable(64)
        self.assertGreater(history.epoch, first_epoch)
        self.assertEqual((history.first, history.last), (1, 1))
        self.rejects("ORIGINAL_HISTORY_SELECTION", history.accept_pin, old)


class SelectorTests(ContractCase):
    def publications(self):
        return (
            Publication(0, 0, 11, ("anchor",), "anchor",
                        Sample("clock", 1, 1, 2, 1), Sample("clock", 1, 2, 3, 2), 2),
            Publication(1, 3, 14, ("a", "b", "c"), "commit",
                        Sample("clock", 1, 8, 9, 8), Sample("clock", 1, 9, 10, 9), 9),
        )

    def test_strict_interval_gap_selects_only_completed_publication_tail(self):
        publications = self.publications()
        self.assertEqual(select_utc(publications, 3), 0)
        self.assertEqual(select_utc(publications, 7), 0)
        self.assertEqual(select_utc(publications, 8), "TIME_AMBIGUOUS")

    def test_latest_requires_lower_bound_strictly_after_target_before_get(self):
        publications = self.publications()
        barrier = Barrier(Sample("clock", 1, 12, 12, 12), 12, 12, 13, 2, 3)
        self.assertEqual(select_utc(publications, 10, barrier), 3)
        self.assertEqual(select_utc(publications, 12, barrier), "TIME_AMBIGUOUS")
        self.assertEqual(select_utc(publications, 13, barrier), "TIME_AMBIGUOUS")
        self.assertNotIn(select_utc(publications, 10, barrier), (1, 2))

    def test_missing_upper_never_uses_deadline_as_a_substitute(self):
        publications = self.publications()
        missing = (publications[0], replace(publications[1], after=None))
        barrier = Barrier(Sample("clock", 1, 12, 12, 12), 12, 12, 13, 2, 3)
        self.assertEqual(select_utc(missing, 10, barrier), "TIME_AMBIGUOUS")

    def test_latest_barrier_does_not_bridge_writes_after_history_was_sealed(self):
        barrier = Barrier(Sample("clock", 1, 12, 12, 12), 12, 12, 13, 2, 4)
        self.assertEqual(select_utc(self.publications(), 10, barrier), "TIME_AMBIGUOUS")

    def test_early_target_is_not_rounded_to_first_retained_point(self):
        self.assertEqual(select_utc(self.publications(), 0), "HISTORY_EXPIRED")

    def test_no_qualified_source_is_explicitly_unavailable(self):
        unavailable = tuple(replace(pub, before=None, after=None) for pub in self.publications())
        self.assertEqual(select_utc(unavailable, 5), "TIME_UNAVAILABLE")

    def test_distinct_time_source_epochs_are_not_spliced(self):
        publications = self.publications()
        second = replace(publications[1], before=Sample("clock", 2, 8, 9, 8),
                         after=Sample("clock", 2, 9, 10, 9))
        self.rejects("TIME_EPOCH", select_utc, (publications[0], second), 5)

    def test_delayed_get_and_post_response_clock_negative_witness(self):
        witness = late_get_counterexample()
        self.assertLess(witness["get_linearizes"], witness["hidden_commit"])
        self.assertLess(witness["hidden_commit"], witness["target"])
        self.assertLess(witness["target"], witness["post_response_clock"])

    def test_independent_true_times_exhaustively_bound_interval_results(self):
        report = interval_soundness()
        self.assertGreater(report["interval_cases"], 1000)
        self.assertGreater(report["selected_cases"], 1000)

    def test_finite_operation_words_preserve_original_authority(self):
        report = state_machine_paths()
        self.assertEqual(report["operation_words"], 4096)
        self.assertEqual(report["accepted_transitions"] + report["rejected_transitions"], 16384)

    def test_all_named_unsafe_projections_are_rejected(self):
        controls = negative_controls()
        self.assertEqual(len(controls), 19)
        self.assertIn("expired_slot_as_data_edge", controls)
        self.assertIn("copy_omits_intermediate_group_root", controls)
        self.assertIn("latest_clock_after_get", controls)


if __name__ == "__main__":
    unittest.main()
