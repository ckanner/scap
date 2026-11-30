"""Directed environmental-port units; never database or real ENOSPC evidence."""
import errno
import importlib.util
from pathlib import Path
import unittest
from unittest.mock import patch

import audit_common
import audit_matrix
import spec


path = Path(__file__).with_name('pressure.py')
definition = importlib.util.spec_from_file_location('recovery_pressure_tested', path)
pressure = importlib.util.module_from_spec(definition)
definition.loader.exec_module(pressure)


class FillerTests(unittest.TestCase):
    def test_reader_rejects_excess_allocation_and_changed_failure_probe(self):
        maximum = spec.KERNEL['filler_max_bytes']
        probe = {'offset': maximum, 'bytes': 4096, 'errno': 28}
        audit_matrix.filler_bound({'allocated_bytes': maximum, 'bound_probe': probe})
        audit_matrix.filler_bound({'allocated_bytes': 0, 'bound_probe': None})
        bad = [{'allocated_bytes': value, 'bound_probe': None}
               for value in [-1, True, maximum + 1, str(maximum)]]
        bad += [{'allocated_bytes': maximum, 'bound_probe': changed} for changed in [
            dict(probe, offset=maximum-4096), dict(probe, bytes=65536),
            dict(probe, errno=0), dict(probe, successful=True), []]]
        bad.append({'allocated_bytes': maximum-4096, 'bound_probe': probe})
        for value in bad:
            with self.assertRaises(audit_common.Rejected) as caught:
                audit_matrix.filler_bound(value)
            self.assertEqual(caught.exception.guard, 'daemon-enospc-fd')

    def test_exact_bound_requires_failed_final_page_without_increasing_allocation(self):
        calls = []
        maximum = 64 * 1024 * 1024
        def allocate(fd, offset, size):
            calls.append((fd, offset, size))
            if offset == maximum:
                raise OSError(errno.ENOSPC, 'full original mount')
        with patch.object(pressure.os, 'posix_fallocate', side_effect=allocate), \
                patch.object(pressure, 'space', return_value={'available_blocks': 0}):
            allocated, error, after, probe = pressure.fill_mount(42, maximum, '/owned/cache')
        self.assertEqual((allocated, error, after), (maximum, errno.ENOSPC, {'available_blocks': 0}))
        self.assertEqual(probe, {'offset': maximum, 'bytes': 4096, 'errno': errno.ENOSPC})
        self.assertEqual(len(calls), 1025)
        self.assertEqual(calls[-1], (42, maximum, 4096))
        self.assertEqual(sum(size for _, _, size in calls[:-1]), maximum)

    def test_preoccupied_mount_fills_remaining_pages_and_uses_original_enospc(self):
        calls = []
        available = 3 * 4096
        def allocate(fd, offset, size):
            calls.append((fd, offset, size))
            if offset + size > available:
                raise OSError(errno.ENOSPC, 'occupied mount')
        with patch.object(pressure.os, 'posix_fallocate', side_effect=allocate), \
                patch.object(pressure, 'space', return_value={'available_blocks': 0}):
            allocated, error, _, probe = pressure.fill_mount(42, 64 * 1024 * 1024, '/owned/cache')
        self.assertEqual((allocated, error, probe), (available, errno.ENOSPC, None))
        self.assertEqual(calls, [(42, 0, 65536), (42, 0, 4096), (42, 4096, 4096),
                                 (42, 8192, 4096), (42, 12288, 4096)])

    def test_nonfull_bound_stop_fails_without_extra_probe(self):
        with patch.object(pressure.os, 'posix_fallocate') as allocate, \
                patch.object(pressure, 'space', return_value={'available_blocks': 1}):
            with self.assertRaisesRegex(RuntimeError, 'still has available blocks'):
                pressure.fill_mount(42, 8192, '/owned/cache')
        self.assertEqual(allocate.call_args_list, [unittest.mock.call(42, 0, 4096),
                                                   unittest.mock.call(42, 4096, 4096)])

    def test_successful_failure_only_probe_is_invalid_and_does_not_continue(self):
        with patch.object(pressure.os, 'posix_fallocate') as allocate, \
                patch.object(pressure, 'space', return_value={'available_blocks': 0}):
            with self.assertRaisesRegex(RuntimeError, 'unexpectedly allocated beyond bound'):
                pressure.fill_mount(42, 8192, '/owned/cache')
        self.assertEqual(len(allocate.call_args_list), 3)
        self.assertEqual(allocate.call_args_list[-1], unittest.mock.call(42, 8192, 4096))

    def test_other_fill_or_probe_errors_are_not_enospc(self):
        for error_at in [0, 8192]:
            def allocate(fd, offset, size):
                if offset == error_at:
                    raise OSError(errno.EACCES, 'injected port refusal')
            with patch.object(pressure.os, 'posix_fallocate', side_effect=allocate), \
                    patch.object(pressure, 'space', return_value={'available_blocks': 0}):
                with self.assertRaises(OSError) as caught:
                    pressure.fill_mount(42, 8192, '/owned/cache')
                self.assertEqual(caught.exception.errno, errno.EACCES)

    def test_changed_mount_or_inexact_bound_never_creates_full_witness(self):
        with patch.object(pressure.os, 'posix_fallocate'), \
                patch.object(pressure, 'space', return_value={'available_blocks': 0}):
            with self.assertRaisesRegex(RuntimeError, 'stopped without its bound'):
                pressure.fill_mount(42, 8193, '/owned/cache')
        def allocate(fd, offset, size):
            if offset == 8192:
                raise OSError(errno.ENOSPC, 'full')
        with patch.object(pressure.os, 'posix_fallocate', side_effect=allocate), \
                patch.object(pressure, 'space', side_effect=[{'available_blocks': 0}, {'available_blocks': 1}]):
            with self.assertRaisesRegex(RuntimeError, 'changed during'):
                pressure.fill_mount(42, 8192, '/owned/cache')


if __name__ == '__main__':
    unittest.main()
