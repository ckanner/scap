"""Directed arithmetic tests; generated inputs are never actual S3 evidence."""
from copy import deepcopy
import unittest

import spec
import stages


def empty():
    return {'version': 1, 'valid': True, 'unit': 'nanoseconds',
        'histogram_upper_bounds_ns': [str(value) for value in spec.BUCKETS_NS],
        'cohorts': [{'cohort': name, **dict.fromkeys(('started', 'returned', 'incomplete', 'active', 'observed_ns', 'returned_ns'), '0'),
            'buckets': ['0'] * 19, 'stages': [{'stage': stage, **dict.fromkeys(('calls', 'returned', 'censored',
                'reached_invocations', 'inclusive_ns', 'returned_inclusive_ns', 'exclusive_ns'), '0'), 'buckets': ['0'] * 19}
                for stage in spec.STAGES]} for name in spec.COHORTS]}


def closed(censored=False, elapsed=10):
    value = empty()
    cohort = value['cohorts'][0]
    cohort.update(started='1', observed_ns=str(elapsed), incomplete=str(int(censored)),
                  returned=str(int(not censored)), returned_ns='0' if censored else str(elapsed))
    cohort['buckets'][0] = str(int(not censored))
    for label, inclusive, exclusive in (('other', elapsed, elapsed // 2),
                                         ('native_sql', elapsed - elapsed // 2, elapsed - elapsed // 2)):
        stage = cohort['stages'][spec.STAGES.index(label)]
        stage.update(calls='1', returned=str(int(not censored)), censored=str(int(censored)), reached_invocations='1',
                     inclusive_ns=str(inclusive), returned_inclusive_ns='0' if censored else str(inclusive),
                     exclusive_ns=str(exclusive))
        stage['buckets'][0] = str(int(not censored))
    return value


def lifecycle(invocations=1, attempts=0, consumed=0):
    return {'groups': {'attempts': attempts, 'consumed': consumed},
            'lanes': {'data': {'intervals': {'invocation': {'completed': invocations}}}}}


class StageContractTests(unittest.TestCase):
    def reject(self, value, rule):
        with self.assertRaises(stages.Invalid) as raised:
            stages.parse(value)
        self.assertEqual(raised.exception.rule, rule)

    def test_complete_zero_duration_and_no_group_are_valid(self):
        for value in (empty(), closed(elapsed=0), closed()):
            parsed = stages.parse(value)
            stages.complete(parsed)
            self.assertEqual(parsed['group_attempt']['started'], 0)

    def test_ordinary_error_return_uses_returned_histogram(self):
        parsed = stages.parse(closed())
        self.assertEqual(parsed['single_execute']['returned'], 1)
        self.assertEqual(sum(parsed['single_execute']['stages']['native_sql']['buckets']), 1)

    def test_censored_prefix_is_structurally_valid_not_attribution(self):
        parsed = stages.parse(closed(censored=True))
        self.assertEqual(parsed['single_execute']['observed_ns'], 10)
        self.assertEqual(parsed['single_execute']['returned_ns'], 0)
        with self.assertRaisesRegex(stages.Invalid, 'invocation-partial-attribution'):
            stages.complete(parsed)

    def test_censored_time_cannot_be_used_as_returned_histogram_time(self):
        value = closed(censored=True)
        value['cohorts'][0]['returned_ns'] = '10'
        self.reject(value, 'invocation-duration-range')

    def test_active_has_only_root_gauge_and_cannot_attribute(self):
        value = empty()
        value['cohorts'][0].update(started='1', active='1')
        parsed = stages.parse(value)
        self.assertEqual(parsed['single_execute']['stages']['other']['calls'], 0)
        with self.assertRaisesRegex(stages.Invalid, 'invocation-nonquiescent'):
            stages.complete(parsed)

    def test_unknown_fields_and_labels_are_rejected(self):
        for rule, change in (
                ('invocation-shape', lambda value: value.update(reset=False)),
                ('invocation-cohorts', lambda value: value['cohorts'].reverse()),
                ('invocation-stages', lambda value: value['cohorts'][0]['stages'].reverse()),
                ('invocation-invalid', lambda value: value.update(valid=False)),
                ('invocation-version', lambda value: value.update(version=True)),
                ('invocation-version', lambda value: value.update(unit='microseconds'))):
            with self.subTest(rule=rule):
                value = empty()
                change(value)
                self.reject(value, rule)

    def test_all_counters_are_canonical_u64_strings(self):
        for counter in (1, True, '01', '-1', '+1', ' 1', '1.0', str(2**64)):
            value = empty()
            value['cohorts'][0]['started'] = counter
            self.reject(value, 'invocation-integer')

    def test_histogram_ranges_use_inclusive_upper_bounds(self):
        for value in (0, spec.BUCKETS_NS[0]):
            self.assertEqual(stages.histogram(['1', *(['0'] * 18)], 1, value)[0], 1)
        with self.assertRaisesRegex(stages.Invalid, 'invocation-duration-range'):
            stages.histogram(['0', '1', *(['0'] * 17)], 1, spec.BUCKETS_NS[0])
        with self.assertRaisesRegex(stages.Invalid, 'invocation-histogram-denominator'):
            stages.histogram(['0'] * 19, 1, 0)

    def test_exclusive_partition_and_root_other_bindings(self):
        value = closed()
        value['cohorts'][0]['stages'][0]['exclusive_ns'] = '4'
        self.reject(value, 'invocation-exclusive-conservation')
        value = closed()
        value['cohorts'][0]['stages'][0]['inclusive_ns'] = '11'
        value['cohorts'][0]['stages'][0]['returned_inclusive_ns'] = '11'
        self.reject(value, 'invocation-other-root')

    def test_reached_counts_roots_not_calls(self):
        value = closed()
        stage = value['cohorts'][0]['stages'][spec.STAGES.index('native_sql')]
        stage.update(calls='2', returned='2')
        stage['buckets'][0] = '2'
        self.assertEqual(stages.parse(value)['single_execute']['stages']['native_sql']['reached_invocations'], 1)
        stage['reached_invocations'] = '2'
        self.reject(value, 'invocation-reached-denominator')

    def test_delta_binds_original_lifecycle(self):
        before, after = stages.parse(empty()), stages.parse(closed())
        value = stages.cohort(before, after, lifecycle())
        self.assertEqual(value['single_execute']['started'], 1)
        with self.assertRaisesRegex(stages.Invalid, 'invocation-single-denominator'):
            stages.cohort(before, after, lifecycle(invocations=2))
        with self.assertRaisesRegex(stages.Invalid, 'invocation-group-denominator'):
            stages.cohort(before, after, lifecycle(attempts=1))

    def test_zero_ack_window_can_have_no_invocations(self):
        result = stages.cohort(stages.parse(empty()), stages.parse(empty()), lifecycle(invocations=0))
        self.assertEqual(result['single_execute']['returned_ns'], 0)

    def test_counter_regression_rejected(self):
        with self.assertRaisesRegex(stages.Invalid, 'invocation-counter-regression'):
            stages.subtract(stages.parse(closed()), stages.parse(empty()))

    def test_delta_revalidates_reached_bound_not_only_cumulative(self):
        before, after = stages.parse(closed()), stages.parse(closed())
        # A second root can add a spurious reached count without adding a call;
        # both snapshots are superficially bounded, but the cohort is invalid.
        after['single_execute']['started'] = after['single_execute']['returned'] = 2
        other = after['single_execute']['stages']['other']
        other.update(calls=2, returned=2, reached_invocations=2)
        other['buckets'][0] = after['single_execute']['buckets'][0] = 2
        before['single_execute']['stages']['native_sql'].update(calls=2, returned=2)
        before['single_execute']['stages']['native_sql']['buckets'][0] = 2
        after['single_execute']['stages']['native_sql'].update(calls=2, returned=2, reached_invocations=2)
        after['single_execute']['stages']['native_sql']['buckets'][0] = 2
        with self.assertRaisesRegex(stages.Invalid, 'invocation-reached-denominator'):
            stages.cohort(before, after, lifecycle())

    def test_group_members_are_not_four_roots(self):
        value = closed()
        value['cohorts'][0], value['cohorts'][1] = deepcopy(empty()['cohorts'][0]), value['cohorts'][0]
        value['cohorts'][1]['cohort'] = 'group_attempt'
        parsed = stages.parse(value)
        result = stages.bind(parsed, lifecycle(invocations=4, attempts=1, consumed=4))
        self.assertEqual(result['group_attempt'], 1)


if __name__ == '__main__':
    unittest.main()
