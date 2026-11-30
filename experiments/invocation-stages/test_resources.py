"""Independent raw sample conservation; these are synthetic checker rows."""
from copy import deepcopy
import unittest

import fault_oracle
import fault_spec


def fixture():
    base = 10**9
    rows = []
    def event(label, offset, **fields):
        row = {'schema': 1, 'sequence': len(rows) + 1, 'event': label, 'monotonic_ns': base + offset, **fields}
        rows.append(row)
        return row
    event('resource_observer_started', 0, target_interval_ms=100, maximum_gap_ms=1000)
    event('resource_sample', 3, sample=1, sample_started_ns=base + 1, sample_completed_ns=base + 2,
          evidence_bytes=10, backend_bytes=0, free_bytes=4*1024**3, child_logs={}, final=False)
    event('backend_started', 4, identities=[{'role': name} for name in ('master', 'volume', 'filer', 's3')])
    event('service_started', 5, worker='primary')
    event('probe_started', 6)
    event('service_stopped', 7, worker='primary')
    event('service_started', 8, worker='restarted')
    event('service_stopped', 9, worker='restarted')
    event('probe_stopped', 10)
    event('backend_stopped', 11)
    event('resource_sample', 100000300, sample=2, sample_started_ns=base + 100000100,
          sample_completed_ns=base + 100000200, evidence_bytes=100, backend_bytes=80, free_bytes=4*1024**3,
          child_logs=dict.fromkeys(fault_spec.CHILD_LOGS, 10), final=False)
    event('resource_observer_stop_requested', 150000000)
    event('resource_sample', 150000030, sample=3, sample_started_ns=base + 150000010,
          sample_completed_ns=base + 150000020, evidence_bytes=200, backend_bytes=90, free_bytes=3*1024**3,
          child_logs=dict.fromkeys(fault_spec.CHILD_LOGS, 20), final=True)
    event('resource_observer_stopped', 150000040, final_sample=3)
    event('resource_sample_summary', 150000050, samples=3, target_interval_ms=100, max_gap_ns=100000099,
          peak_evidence_bytes=200, peak_backend_bytes=90, minimum_free_bytes=3*1024**3,
          final_evidence_bytes=200, final_backend_bytes=90, peak_child_log_bytes=dict.fromkeys(fault_spec.CHILD_LOGS, 20),
          errors=[], hard_cap=False)
    return rows


class ResourceTests(unittest.TestCase):
    def test_original_samples_recompute_summary(self):
        value = fault_oracle.resource_samples(fixture())
        self.assertEqual(value['original_samples_verified'], 3)
        self.assertEqual(value['max_gap_ns'], 100000099)
        self.assertEqual(value['maximum_sample_span_ns'], 100)

    def test_delete_original_sample_is_not_hidden_by_summary(self):
        rows = [row for row in fixture() if row['event'] != 'resource_sample' or row['sample'] != 2]
        with self.assertRaisesRegex(ValueError, 'resource sample denominator'):
            fault_oracle.resource_samples(rows)

    def test_forged_peak_free_gap_summary_rejected(self):
        for field in ('peak_evidence_bytes', 'peak_backend_bytes', 'minimum_free_bytes', 'max_gap_ns'):
            with self.subTest(field=field):
                rows = fixture()
                rows[-1][field] += 1
                with self.assertRaisesRegex(ValueError, 'resource summary differs from original samples'):
                    fault_oracle.resource_samples(rows)

    def test_original_free_reserve_breach_cannot_be_smoothed(self):
        rows = fixture()
        next(row for row in rows if row['event'] == 'resource_sample' and row['sample'] == 2)['free_bytes'] = 0
        with self.assertRaisesRegex(ValueError, 'resource original sample ceiling'):
            fault_oracle.resource_samples(rows)

    def test_gap_cannot_be_hidden_in_summary(self):
        rows = fixture()
        sample = next(row for row in rows if row['event'] == 'resource_sample' and row['sample'] == 2)
        first = next(row for row in rows if row['event'] == 'resource_sample' and row['sample'] == 1)
        sample['sample_started_ns'] = first['sample_started_ns'] + 10**9 + 1
        sample['sample_completed_ns'] = sample['sample_started_ns'] + 1
        sample['monotonic_ns'] = sample['sample_completed_ns'] + 1
        with self.assertRaisesRegex(ValueError, 'resource sample gap'):
            fault_oracle.resource_samples(rows)

    def test_final_sample_must_cover_stop_request(self):
        rows = fixture()
        sample = next(row for row in rows if row['event'] == 'resource_sample' and row['final'])
        stopped = fault_oracle.moment(fault_oracle.one(rows, 'resource_observer_stop_requested'))
        sample.update(sample_started_ns=stopped - 3, sample_completed_ns=stopped - 2, monotonic_ns=stopped - 1)
        with self.assertRaisesRegex(ValueError, 'resource sample tail coverage'):
            fault_oracle.resource_samples(rows)

    def test_owned_child_log_cannot_be_omitted_or_smoothed(self):
        rows = fixture()
        sample = next(row for row in rows if row['event'] == 'resource_sample' and row['final'])
        del sample['child_logs']['restarted.log']
        with self.assertRaisesRegex(ValueError, 'resource live child log missing'):
            fault_oracle.resource_samples(rows)
        rows = fixture()
        sample = next(row for row in rows if row['event'] == 'resource_sample' and row['final'])
        sample['child_logs']['restarted.log'] = fault_spec.BOUNDS['child_log_bytes'] + 1
        with self.assertRaisesRegex(ValueError, 'resource original child log bound'):
            fault_oracle.resource_samples(rows)


if __name__ == '__main__':
    unittest.main()
