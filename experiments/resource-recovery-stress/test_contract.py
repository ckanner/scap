"""Small synthetic units; these never claim an actual SCAP/database PASS."""
from __future__ import annotations

from concurrent.futures import Future
import copy
import errno
import io
import json
import os
from pathlib import Path
import signal
import struct
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import spec
import audit_capacity
import audit_common as audit
import audit_context
import audit_kernel
import audit_matrix
import audit_sdk
import capacity
import capacity_child
import capacity_history
import controls
import evidence
import oracle
import proxy
import runtime
import run


class ContractTests(unittest.TestCase):
    def test_default_quota_and_fixed_matrix_are_not_reduced(self):
        self.assertEqual(spec.CACHE_PAGES * spec.PAGE_BYTES, 10 * spec.GIB)
        self.assertEqual(len(spec.PERMIT_CASES), 10)
        self.assertEqual({(count, len(roles)) for _, count, roles in spec.PERMIT_CASES if roles[0].startswith('cold')},
                         {(1, 2), (1, 3), (2, 2), (2, 3)})
        self.assertEqual(spec.BOUNDS['default_quota_startup_free_bytes'], 64*spec.GIB)
        self.assertEqual(set(spec.NEGATIVE_CONTROLS), set().union(*(set(controls.applicable(profile)) for profile in spec.PLAN['profiles'])))
        self.assertEqual(len(spec.NEGATIVE_CONTROLS), 34)

    def test_strict_original_json_and_path_bounds(self):
        for raw in (b'{"id":1,"id":2}', b'{"value":NaN}', b'{"broken":'):
            with self.assertRaises(audit.Rejected): audit.parse(raw)
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary)
            raw = b'original'; (path / 'body').write_bytes(raw)
            value = {'file': 'body', 'bytes': len(raw), 'sha256': audit.sha(raw)}
            self.assertEqual(audit.descriptor(path, value), raw)
            for changed in (dict(value, file='../body'), dict(value, bytes=7), dict(value, sha256='0'*64)):
                with self.assertRaises(audit.Rejected): audit.descriptor(path, changed)

    def test_head_is_permanent_slot_and_gate_traversal_uses_original_frames(self):
        scope = spec.SCOPES['cold-a']
        self.assertEqual(run.head_path(scope), '/scap-test/scap-object/v1/901/7/101/head')
        with tempfile.TemporaryDirectory() as temporary:
            raw = evidence.RawStore(temporary)
            owner = object.__new__(proxy.Proxy); owner.raw = raw; owner.objects = {}
            prefix = audit.data_prefix(scope) + '1/objects/'
            def frame(payload, data=b''):
                meta = json.dumps({'format': 2, 'scope': {key: int(value) for key, value in scope.items()},
                                   'payload': payload}, separators=(',', ':')).encode()
                body = b'SCAPOBJ2' + struct.pack('<IQ', len(meta), len(data)) + meta + data
                key = audit.sha(body); owner.objects[prefix+key] = raw.save(body)
                return key
            leaf = frame({'kind': 'chunk', 'value': {'first_page': 1, 'bytes': []}}, bytes(4096))
            node = frame({'kind': 'node', 'value': {'children': [leaf], 'level': 0, 'first_chunk': 0}})
            manifest = frame({'kind': 'manifest', 'value': {'root': node, 'page_count': 1}})
            head = {'scope': scope, 'storage': {'active_generation': 1}, 'data_root': manifest}
            owner.objects[run.head_path(scope)] = raw.save(json.dumps(head).encode())
            self.assertEqual(owner.first_chunk(run.head_path(scope)), prefix+leaf)

    def test_raw_capture_reservation_is_bounded_and_deduplicated(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = evidence.RawStore(temporary)
            self.assertEqual(store.save(b'abc'), store.save(b'abc'))
            self.assertEqual((Path(temporary)/'raw-budget').read_text(), '3\n')
            with patch.dict(spec.BOUNDS, raw_bytes=3):
                with self.assertRaisesRegex(ValueError, 'budget'): store.save(b'd')
            self.assertFalse((Path(temporary)/'raw-lock').exists())

    def test_pipe_tee_preserves_actual_line_bytes_without_dict_reserialization(self):
        with tempfile.TemporaryDirectory() as temporary:
            capture = capacity_child.PipeCapture(Path(temporary))
            worker = SimpleNamespace(config={'worker': 7}, process=SimpleNamespace(pid=1234))
            line = '{"z":"\\u4e2d", "a" : 2}\n'
            source = capacity_child.ReadTee(io.StringIO(line), worker, capture)
            self.assertEqual(source.readline(), line)
            target = io.StringIO(); tee = capacity_child.WriteTee(target, worker, capture)
            self.assertEqual(tee.write(line), len(line)); self.assertEqual(target.getvalue(), line)
            rows = audit.lines(Path(temporary)/'capacity-pipes.jsonl')
            self.assertEqual([row['direction'] for row in rows], ['response', 'request'])
            for row in rows: self.assertEqual(audit.descriptor(temporary, row['raw']), line.encode())
            with self.assertRaisesRegex(ValueError, 'full JSON line'): capture.save(worker, 'request', '{}')

    def test_synthetic_and_preflight_records_cannot_be_actual_pass(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            (directory/'plan.json').write_text(audit.canonical(spec.PLAN))
            (directory/'preflight.json').write_text(audit.canonical({'platform': 'linux', 'qualified': True,
                'statvfs': {'required_bytes': 16*spec.GIB, 'available_bytes': 16*spec.GIB}}))
            for status in ('NOT_RUN', 'PREREQUISITES_ONLY_NOT_ACTUAL', 'SYNTHETIC_NOT_ACTUAL'):
                (directory/'run.json').write_text(audit.canonical({'profile': 'permits-v1', 'status': status}))
                with self.assertRaises(audit.Rejected) as caught: oracle.audit(directory)
                self.assertEqual(caught.exception.guard, 'actual-qualified')
            with self.assertRaises(audit.Rejected): audit_context.Context(object(), directory, {})

    def test_cleanup_failure_still_reaps_observer_joins_sampler_and_closes_fd(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            daemon = object.__new__(runtime.Daemon)
            daemon.closed = False; daemon.unit = 'owned.service'; daemon.label = 'synthetic'
            daemon.evidence = root; daemon.proof = {'cgroup_path': str(root/'absent-cgroup')}
            daemon.trace = Mock(); daemon.sample_errors = []; daemon.samples = 1
            daemon.sample_stop = Mock(); daemon.sampler = Mock(); daemon.sampler.is_alive.return_value = False
            daemon.proc_fd = os.open(root, os.O_RDONLY|os.O_DIRECTORY)
            fd = daemon.proc_fd
            daemon.pid_fd = os.open(root, os.O_RDONLY|os.O_DIRECTORY)
            pid_fd = daemon.pid_fd
            daemon.syscall_path = root/'synthetic.syscalls'; daemon.syscall_path.write_text('original')
            daemon.syscall = Mock(); daemon.syscall.pid = 123; daemon.syscall.returncode = 0
            daemon.stdout = io.StringIO(); daemon.stderr = io.StringIO()
            daemon.syscall_stdout = io.StringIO(); daemon.syscall_stderr = io.StringIO()
            daemon.show = Mock(side_effect=RuntimeError('original observation failure'))
            daemon.command = Mock(return_value={'exit_code': 0, 'timed_out': False})
            with self.assertRaisesRegex(ValueError, 'original observation failure'): daemon.close()
            daemon.syscall.wait.assert_called_once_with(timeout=10)
            daemon.sampler.join.assert_called_once_with(timeout=5)
            self.assertTrue(daemon.stdout.closed and daemon.stderr.closed and daemon.syscall_stdout.closed)
            with self.assertRaises(OSError): os.fstat(fd)
            with self.assertRaises(OSError): os.fstat(pid_fd)
            self.assertTrue(any('stop' == call.args[0] for call in daemon.command.call_args_list))

    def test_owned_command_interruption_reaps_original_and_keeps_failed_witness(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            process = Mock(pid=123, returncode=None, stdout=io.BytesIO(b'original stdout\n'),
                           stderr=io.BytesIO(b'original stderr\n'))
            process.poll.return_value = None
            def reaped(*, timeout):
                self.assertEqual(timeout, 10)
                process.returncode = -2
                return -2
            process.wait.side_effect = reaped
            with patch.object(evidence.subprocess, 'Popen', return_value=process), \
                 patch.object(evidence.time, 'sleep', side_effect=KeyboardInterrupt('original controller interruption')), \
                 patch.object(evidence.os, 'killpg') as killed:
                with self.assertRaisesRegex(KeyboardInterrupt, 'original controller interruption'):
                    evidence.owned_command(['owned-test-only'], root, 'synthetic', 10)
            killed.assert_called_once_with(123, signal.SIGINT)
            process.wait.assert_called_once_with(timeout=10)
            recorded = audit.read(root/'synthetic.command.json')
            self.assertEqual(recorded['exit_code'], -2)
            self.assertIn('original controller interruption', recorded['controller_error'])
            self.assertEqual(audit.descriptor(root, recorded['stdout']), b'original stdout\n')
            self.assertEqual(audit.descriptor(root, recorded['stderr']), b'original stderr\n')
            self.assertEqual(recorded['output_capture_errors'], [])


class ProcessMappingTests(unittest.TestCase):
    def fixture(self):
        stat = '20 (scapd) ' + ' '.join(['S', '10'] + ['0']*17 + ['100'] + ['0']*4)
        status = 'Pid:\t20\nTgid:\t20\nNSpid:\t20\nUid:\t1001 1001 1001 1001\nGid:\t1001 1001 1001 1001\n'
        namespaces = {'pid': {'name': 'pid:[2001]', 'inode': 2001},
                      'mnt': {'name': 'mnt:[3001]', 'inode': 3001}}
        peer = {'pid': 20, 'uid': 1001, 'gid': 1001}
        binary = {'path': '/formal/scapd', 'sha256': 'a'*64}
        proof = {'reported_pid': 20, 'uid': 1001, 'gid': 1001, 'boot_id': 'original-boot',
                 'stat': stat, 'binary_sha256': binary['sha256'],
                 'exec_argv': [binary['path'], '/evidence/original.config.json'],
                 'pid_namespace': 'pid:[2001]', 'pid_namespace_inode': 2001,
                 'mount_namespace': 'mnt:[3001]', 'mount_namespace_inode': 3001,
                 'cgroup_membership': '0::/system.slice/owned.service\n',
                 'procfs_identity': {'device': 51, 'inode': 10001}}
        view = {'procfs_identity': copy.deepcopy(proof['procfs_identity']), 'stat': stat,
                'status': status, 'cmdline': '\0'.join(proof['exec_argv'])+'\0',
                'cgroup_membership': proof['cgroup_membership'], 'exe_sha256': binary['sha256'],
                'namespaces': copy.deepcopy(namespaces)}
        mapping = {'source': 'owned_SO_PEERCRED_and_passed_proc_fd', 'candidate': '/proc/20',
                   'boot_id': proof['boot_id'], 'peer_credentials': copy.deepcopy(peer),
                   'controller_pid_namespace': copy.deepcopy(namespaces['pid']),
                   'views': {'passed_fd': copy.deepcopy(view), 'controller_proc': copy.deepcopy(view)}}
        mapping['views']['controller_proc']['procfs_identity'] = {'device': 26, 'inode': 20002}
        return mapping, proof, {'peer_credentials': peer}, binary

    def test_distinct_procfs_mounts_keep_exact_original_task_binding(self):
        mapping, proof, process, binary = self.fixture()
        self.assertNotEqual(mapping['views']['passed_fd']['procfs_identity'],
                            mapping['views']['controller_proc']['procfs_identity'])
        runtime.validate_process_mapping(mapping, proof, binary['sha256'])
        audit_kernel.process_mapping(mapping, proof, process, binary)

    def test_peer_starttime_namespace_credentials_cgroup_argv_and_exe_cannot_change(self):
        changes = [lambda value: value['peer_credentials'].update(pid=21),
                   lambda value: value['peer_credentials'].update(uid=1002),
                   lambda value: value['peer_credentials'].update(gid=1002),
                   lambda value: value.update(boot_id='different-boot'),
                   lambda value: value['controller_pid_namespace'].update(inode=2002),
                   lambda value: value['views']['passed_fd']['procfs_identity'].update(inode=10002)]
        for name in ('passed_fd', 'controller_proc'):
            def at(function, key=name):
                return lambda value: function(value['views'][key])
            changes += [at(lambda view: view.update(stat=view['stat'].replace('100', '101'))),
                        at(lambda view: view.update(stat=view['stat'].replace('20 (scapd)', '21 (scapd)'))),
                        at(lambda view: view.update(status=view['status'].replace('Pid:\t20', 'Pid:\t21'))),
                        at(lambda view: view.update(status=view['status'].replace('Tgid:\t20', 'Tgid:\t21'))),
                        at(lambda view: view.update(status=view['status'].replace('NSpid:\t20', 'NSpid:\t20 1'))),
                        at(lambda view: view.update(status=view['status'].replace('Uid:\t1001', 'Uid:\t1002'))),
                        at(lambda view: view.update(status=view['status'].replace('Gid:\t1001', 'Gid:\t1002'))),
                        at(lambda view: view['namespaces']['pid'].update(inode=2002)),
                        at(lambda view: view['namespaces']['mnt'].update(inode=3002)),
                        at(lambda view: view.update(cgroup_membership='0::/another.service\n')),
                        at(lambda view: view.update(cmdline='/formal/scapd\0/different.config.json\0')),
                        at(lambda view: view.update(exe_sha256='b'*64))]
        for index, change in enumerate(changes):
            with self.subTest(binding=index):
                mapping, proof, process, binary = self.fixture(); change(mapping)
                with self.assertRaises(ValueError): runtime.validate_process_mapping(mapping, proof, binary['sha256'])
                with self.assertRaises(audit.Rejected) as caught:
                    audit_kernel.process_mapping(mapping, proof, process, binary)
                self.assertEqual(caught.exception.guard, 'daemon-proc-mapping')

    def test_reader_rejects_missing_view_wrong_source_and_receipt_peer(self):
        for change in (lambda value: value['views'].pop('controller_proc'),
                       lambda value: value.update(candidate='/proc/21'),
                       lambda value: value.update(source='guessed_PID'),
                       lambda value: value['views']['controller_proc'].update(procfs_identity={})):
            mapping, proof, process, binary = self.fixture(); change(mapping)
            with self.assertRaises(audit.Rejected): audit_kernel.process_mapping(mapping, proof, process, binary)
        mapping, proof, process, binary = self.fixture(); process['peer_credentials']['pid'] = 21
        with self.assertRaises(audit.Rejected): audit_kernel.process_mapping(mapping, proof, process, binary)


class SamplingTests(unittest.TestCase):
    @staticmethod
    def sample(second, *, state='S', pid=20, ticks=100, measured=True):
        tail = [state, '10'] + ['0']*17 + [str(ticks)] + ['0']*4
        return {'label': 'original', 'monotonic_ns': str(int(second*1_000_000_000)),
                'stat': str(pid) + ' (scapd) ' + ' '.join(tail), 'fds': 7,
                'status': 'State:\t' + state + '\nThreads:\t3\n' +
                          ('VmRSS:\t32 kB\nVmHWM:\t64 kB\n' if measured else '')}

    def audit(self, rows):
        return audit_kernel.sample_span(rows, ('original-boot', 20, 100), 'original',
                                        10_000_000_000, 15_000_000_000)

    def test_complete_original_lifetime_keeps_terminal_unavailable_separate(self):
        rows = [self.sample(second) for second in (10, 11, 13, 14)]
        rows.append(self.sample(15, state='Z', measured=False))
        value = self.audit(rows)
        self.assertEqual(value['samples'], 5)
        self.assertEqual(value['rss_samples'], 4)
        self.assertEqual(value['terminal_unavailable_samples'], 1)
        self.assertEqual(value['maximum_sample_gap_ns'], 2_000_000_000)
        self.assertEqual(value['rss_sampled_max_bytes'], 32*1024)
        self.assertEqual(value['vmhwm_observed_max_bytes'], 64*1024)

    def test_missing_endpoints_large_gap_and_duplicate_clock_reject(self):
        for seconds in ((13, 14, 15), (10, 11, 12), (10, 13, 15), (10, 12, 12, 14, 15)):
            with self.subTest(seconds=seconds), self.assertRaises(audit.Rejected) as caught:
                self.audit([self.sample(second) for second in seconds])
            self.assertEqual(caught.exception.guard, 'daemon-resources')

    def test_live_missing_rss_reused_pid_and_only_terminal_values_reject(self):
        for changed in (self.sample(12, measured=False), self.sample(12, pid=21), self.sample(12, ticks=101)):
            with self.assertRaises(audit.Rejected) as caught:
                self.audit([self.sample(10), changed, self.sample(14), self.sample(15)])
            self.assertEqual(caught.exception.guard, 'daemon-resources')
        with self.assertRaises(audit.Rejected) as caught:
            self.audit([self.sample(second, state='Z', measured=False) for second in (10, 12, 14, 15)])
        self.assertEqual(caught.exception.guard, 'daemon-resources')


class SamplerTerminationTests(unittest.TestCase):
    def test_kernel_pidfd_tracks_only_its_owned_child_through_reap(self):
        child = subprocess.Popen([sys.executable, '-c', 'import sys; sys.stdin.buffer.read(1)'],
                                 stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        descriptor = None
        try:
            descriptor = os.pidfd_open(child.pid, 0)
            info = runtime.status_fields((Path('/proc/self/fdinfo') / str(descriptor)).read_text())
            self.assertEqual(info['Pid'].strip(), str(child.pid))
            self.assertEqual(info['NSpid'].split(), [str(child.pid)])
            self.assertEqual(runtime.pidfd_poll(descriptor, 0), 0)
            child.stdin.close()
            self.assertIn(runtime.pidfd_poll(descriptor, 2000), (1, 17))
            self.assertEqual(child.wait(timeout=2), 0)
            self.assertIn(runtime.pidfd_poll(descriptor, 0), (1, 17))
        finally:
            if child.poll() is None:
                child.kill(); child.wait(timeout=2)
            if not child.stdin.closed:
                child.stdin.close()
            if descriptor is not None:
                os.close(descriptor)

    def runtime_sample(self, error, flags, operation='stat'):
        with tempfile.TemporaryDirectory() as temporary:
            daemon = object.__new__(runtime.Daemon)
            daemon.proc_fd = os.open(temporary, os.O_RDONLY|os.O_DIRECTORY)
            daemon.pid_fd = 99; daemon.pid = 20; daemon.label = 'original'
            daemon.sample_stop = Mock(); daemon.sample_stop.is_set.return_value = False
            daemon.samples = 4; daemon.sample_errors = []; daemon.trace = Mock()
            daemon.sample_path = Path(temporary)/'samples'
            sample = SamplingTests.sample(10)
            daemon.proof = {'stat': sample['stat'], 'boot_id': 'original-boot'}
            reads = {'stat': [error], 'status': [sample['stat'], error],
                     'fd': [sample['stat'], sample['status']],
                     'persist': [sample['stat'], sample['status']]}[operation]
            try:
                with patch.object(runtime, 'proc_read', side_effect=reads), \
                     patch.object(runtime, 'pidfd_poll', return_value=flags) as poll, \
                     patch.object(runtime.os, 'listdir', side_effect=error if operation == 'fd' else None,
                                  return_value=[]), \
                     patch.object(runtime, 'append', side_effect=error if operation == 'persist' else None):
                    daemon._sample()
                return daemon, poll
            finally:
                os.close(daemon.proc_fd)

    def test_missing_procfs_and_exit_permission_races_require_original_pidfd_exit(self):
        for number in (errno.ENOENT, errno.ESRCH, errno.EACCES):
            for operation in ('stat', 'status', 'fd'):
                for flags in (1, 17):
                    with self.subTest(errno=number, operation=operation, flags=flags):
                        daemon, poll = self.runtime_sample(OSError(number, 'original failure'), flags, operation)
                        self.assertEqual(daemon.sample_errors, [])
                        self.assertEqual(daemon.samples, 4)
                        poll.assert_called_once_with(99, spec.BOUNDS['sample_interval_ms'])
                        args = daemon.trace.emit.call_args
                        self.assertEqual(args.args, ('daemon_sampler_proc_unavailable',))
                        self.assertEqual((args.kwargs['operation'], args.kwargs['errno']), (operation, number))
                        self.assertEqual(args.kwargs['samples'], 4)

    def test_live_permission_missing_file_invalid_handle_and_evidence_errors_fail(self):
        for number, flags, operation in ((errno.EACCES, 0, 'fd'), (errno.ENOENT, 0, 'stat'),
                                        (errno.ESRCH, 32, 'status'), (errno.EIO, 1, 'stat'),
                                        (errno.ENOENT, 1, 'persist')):
            with self.subTest(errno=number, flags=flags, operation=operation):
                daemon, _ = self.runtime_sample(OSError(number, 'original failure'), flags, operation)
                self.assertEqual(len(daemon.sample_errors), 1)
                self.assertEqual(daemon.samples, 4)

    def fixture(self):
        samples = [SamplingTests.sample(second) for second in (10, 11, 13, 14, 14.9)]
        proof = {'reported_pid': 20, 'stat': samples[0]['stat'], 'boot_id': 'original-boot',
                 'procfs_identity': {'device': 51, 'inode': 1001}}
        opened = {'event': 'daemon_lifetime_handle_opened', 'label': 'original', 'pid': 20,
                  'source': 'owned_pidfd_open_after_original_proc_mapping', 'pidfd': 99,
                  'start_ticks': 100, 'boot_id': 'original-boot', 'fdinfo': 'Pid:\t20\nNSpid:\t20\n',
                  'poll_flags': 0, 'monotonic_ns': '9500000000'}
        stopped = {'event': 'daemon_sampler_proc_unavailable', 'label': 'original', 'pid': 20,
                   'start_ticks': 100, 'boot_id': 'original-boot', 'pidfd': 99,
                   'procfs_identity': copy.deepcopy(proof['procfs_identity']),
                   'operation': 'stat', 'errno': 3, 'samples': len(samples),
                   'observed_monotonic_ns': '15000000000', 'monotonic_ns': '15010000000',
                   'poll_flags': 1, 'poll_timeout_ms': spec.BOUNDS['sample_interval_ms']}
        return [opened, stopped], proof, samples

    def read(self, events, proof, samples):
        return audit_kernel.sampler_termination(events, proof, 'original', samples,
            10_000_000_000, 15_000_000_000, 9_000_000_000, 9_750_000_000)

    def test_reader_keeps_censored_exit_out_of_actual_resource_samples(self):
        events, proof, samples = self.fixture()
        for number in (2, 3, 13):
            events[1]['errno'] = number
            for flags in (1, 17):
                events[1]['poll_flags'] = flags
                value = self.read(events, proof, samples)
                self.assertEqual(value['errno'], number)
                self.assertEqual(value['pidfd_poll_flags'], flags)
        self.assertIsNone(self.read(events[:1], proof, samples))

    def test_reader_rejects_each_lifetime_binding_and_unproved_or_early_termination(self):
        opened_changes = ({'pid': 21}, {'start_ticks': 101}, {'boot_id': 'other'},
                          {'source': 'guessed_PID'}, {'pidfd': -1}, {'poll_flags': 1},
                          {'fdinfo': 'Pid:\t21\nNSpid:\t20\n'},
                          {'fdinfo': 'Pid:\t20\nNSpid:\t20 1\n'},
                          {'monotonic_ns': '11000000000'})
        stopped_changes = ({'pid': 21}, {'start_ticks': 101}, {'boot_id': 'other'},
                           {'pidfd': 100}, {'procfs_identity': {'device': 26, 'inode': 2001}},
                           {'operation': 'persist'}, {'errno': 5}, {'poll_flags': 0},
                           {'poll_flags': 32}, {'poll_timeout_ms': 2000}, {'samples': 4},
                           {'observed_monotonic_ns': '12000000000'},
                           {'observed_monotonic_ns': '16000000000'},
                           {'monotonic_ns': '18000000000'})
        for index, changes in ((0, opened_changes), (1, stopped_changes)):
            for change in changes:
                with self.subTest(index=index, change=change):
                    events, proof, samples = self.fixture(); events[index].update(change)
                    with self.assertRaises(audit.Rejected) as caught: self.read(events, proof, samples)
                    self.assertEqual(caught.exception.guard, 'daemon-resources')
        for select_events in (lambda rows: rows[1:], lambda rows: rows+[rows[1]]):
            events, proof, samples = self.fixture()
            with self.assertRaises(audit.Rejected): self.read(select_events(events), proof, samples)


class ManagementInputTests(unittest.TestCase):
    def test_copy_and_snapshot_wire_bind_exact_original_references(self):
        scope = spec.SCOPES['copy']
        command = {'operation': 'compact_copy', 'scope': scope, 'input': {'planSerial': '11'}}
        body = {'version': 1, 'operation': 'compact_copy', 'scope': scope, 'plan_serial': '11'}
        audit_sdk.command_body(command, body)
        body['plan_serial'] = '12'
        with self.assertRaises(audit.Rejected) as caught: audit_sdk.command_body(command, body)
        self.assertEqual(caught.exception.guard, 'original-identity')
        command = {'operation': 'snapshot_capture', 'scope': scope,
                   'prepared': {'reference': {'creator': '11', 'operation': '9001', 'descriptor_hash': 'a'*64}}}
        body = {'version': 1, 'operation': 'snapshot_capture', 'scope': scope,
                'reference': copy.deepcopy(command['prepared']['reference'])}
        audit_sdk.command_body(command, body)
        body['reference']['descriptor_hash'] = 'b'*64
        with self.assertRaises(audit.Rejected): audit_sdk.command_body(command, body)

    def test_query_range_and_s2_creation_input_cannot_be_rewritten(self):
        scope = spec.SCOPES['s2']
        command = {'operation': 'query', 'scope': scope, 'kind': 'rows', 'first': 0, 'last': 64}
        body = {'version': 1, 'operation': 'query', 'scope': scope, 'statements': [{
            'sql': 'SELECT id,payload FROM recovery_rows WHERE id>=? AND id<? ORDER BY id',
            'params': [{'type': 'integer', 'value': '0'}, {'type': 'integer', 'value': '64'}]}]}
        audit_sdk.command_body(command, body)
        body['statements'][0]['params'][1]['value'] = '1'
        with self.assertRaises(audit.Rejected): audit_sdk.command_body(command, body)
        command = {'operation': 'prepare_restore', 'scope': scope, 'input': {
            'name': 'r3-original', 'source_scope': scope, 'restore_operation': '10001',
            'snapshot': {'descriptor_hash': 'a'*64}, 'expected_name_revision': None,
            'options': {'quota': {'mode': 'default'}}}}
        body = {'version': 1, 'operation': 'prepare_restore', **copy.deepcopy(command['input'])}
        audit_sdk.command_body(command, body)
        body['options']['quota']['mode'] = 'unlimited'
        with self.assertRaises(audit.Rejected): audit_sdk.command_body(command, body)


class HelperIdentityTests(unittest.TestCase):
    def fixture(self):
        stat = '30 (python3) ' + ' '.join(['S', '20'] + ['0']*17 + ['101'] + ['0']*4)
        argv = ['/usr/bin/python3', '-I', '-B', '/owned/pressure.py', '--mode', 'memory']
        group = {'device': 7, 'inode': 101}
        proof = {'reported_pid': 20, 'cgroup_membership': '0::/owned.service\n',
                 'cgroup_identity': group, 'mount_namespace': 'mnt:[1001]', 'mount_namespace_inode': 1001,
                 'scheduler': 0, 'oom_score_adj': '0\n'}
        proof['owned_helper'] = {'source': 'owned_pre_exec_Popen_child_same_unit',
            'pid': 30, 'argv': argv, 'stat': stat, 'start_ticks': 101,
            **{key: copy.deepcopy(proof[key]) for key in ('cgroup_membership', 'cgroup_identity',
                                                        'mount_namespace', 'mount_namespace_inode')}}
        ready = {'pid': 30, 'parent_pid': 20, 'stat': stat, 'cmdline': copy.deepcopy(argv), 'argv': argv[3:],
                 'cgroup': proof['cgroup_membership'], 'cgroup_procs': '20\n30\n',
                 **{key: copy.deepcopy(proof[key]) for key in ('cgroup_identity', 'mount_namespace',
                        'mount_namespace_inode', 'scheduler', 'oom_score_adj')}}
        return proof, ready

    def test_unique_original_helper_has_actual_parent_namespace_and_cgroup_proofs(self):
        proof, ready = self.fixture()
        audit_matrix.pressure_identity(proof, ready)

    def test_recycled_pid_different_namespace_cgroup_or_extra_helper_rejects(self):
        for change in (lambda ready: ready.update(mount_namespace_inode=1002),
                       lambda ready: ready['cgroup_identity'].update(inode=102),
                       lambda ready: ready.update(cgroup_procs='20\n30\n31\n'),
                       lambda ready: ready.update(stat=ready['stat'].replace('101', '102')),
                       lambda ready: ready.update(parent_pid=19),
                       lambda ready: ready['cmdline'].append('--unplanned')):
            proof, ready = self.fixture(); change(ready)
            with self.assertRaises(audit.Rejected) as caught: audit_matrix.pressure_identity(proof, ready)
            self.assertEqual(caught.exception.guard, 'daemon-kernel-fault')


class QuotaEvidenceTests(unittest.TestCase):
    def fixture(self):
        maximum = spec.CACHE_PAGES
        def call(operation, time, value=None, ok=True, **fields):
            return {'begin': {'worker': 1, 'monotonic_ns': time}, 'end': {'monotonic_ns': time+1},
                    'request': {'op': operation, **fields}, 'response': {'ok': ok, 'value': value}}
        information = [call('session_info', time, {'page_count': pages}) for time, pages in (
            (10, maximum-50), (14, maximum-2), (16, maximum-2), (20, maximum-1),
            (24, maximum), (26, maximum), (28, maximum))]
        authorities = [call('authority_info', time, {'database_bytes': 10*spec.GIB,
            'head': {'quota': {'max_bytes': 10*spec.GIB}, 'data_root': 'original-root'}}) for time in (30, 40, 60, 70)]
        calls = sorted(information + authorities + [call('session_execute', 12, id=1),
            call('session_execute', 18, id=2), call('session_execute', 22, id=3),
            call('session_execute', 50, ok=False, id=4)], key=lambda row: row['begin']['monotonic_ns'])
        inputs = [{'operation': 'insert', 'id': 1, 'changes': [{}]},
                  {'operation': 'create_padding_001', 'id': 2}, {'operation': 'create_padding_002', 'id': 3}]
        return calls, inputs, information, authorities

    def test_original_page_boundary_and_unchanged_complete_authority_are_accepted(self):
        calls, inputs, _, _ = self.fixture()
        audit_capacity.progression(calls, inputs, {}, [])

    def test_fabricated_page_count_and_changed_quota_authority_are_rejected(self):
        calls, inputs, information, _ = self.fixture()
        information[0]['response']['value']['page_count'] += 18
        with self.assertRaises(audit.Rejected) as caught: audit_capacity.progression(calls, inputs, {}, [])
        self.assertEqual(caught.exception.guard, 'capacity-page-progression')
        calls, inputs, _, authorities = self.fixture()
        authorities[2]['response']['value']['head']['data_root'] = 'changed-root'
        with self.assertRaises(audit.Rejected) as caught: audit_capacity.progression(calls, inputs, {}, [])
        self.assertEqual(caught.exception.guard, 'capacity-quota-authority')
        calls, inputs, information, _ = self.fixture()
        information[-1]['response']['value']['page_count'] -= 1
        with self.assertRaises(audit.Rejected) as caught: audit_capacity.progression(calls, inputs, {}, [])
        self.assertEqual(caught.exception.guard, 'capacity-default-quota')

    def test_random_negative_control_changes_original_i64_not_footer(self):
        name = b'original_nonce'
        raw = (b'SCAPRES1' + struct.pack('<I', 2) + struct.pack('<IIQq', 0, 0, 0, 0)
               + struct.pack('<II', 1, len(name)) + name + struct.pack('<IBqQq', 1, 1, 42, 0, 17))
        changed = controls.changed_original_random(raw)
        self.assertEqual(changed[:-24], raw[:-24])
        self.assertEqual(changed[-16:], raw[-16:])
        self.assertEqual(struct.unpack('<q', changed[-24:-16]), (43,))


class SyscallTests(unittest.TestCase):
    def parse(self, lines):
        return audit_kernel.parse_syscalls(lines, {'original_threads': [20], 'original_fds': {}},
                                           {'reported_pid': 20}, '/private/cache')

    def test_fd_binding_survives_dup_and_interleaved_thread_clone(self):
        raw = ('20 100.001 openat(AT_FDCWD, "/private/cache/one/database.sqlite", O_RDWR|O_CREAT|O_EXCL, 0600) = 8 <0.001>\n'
               '20 100.002 clone3({flags=CLONE_FILES|CLONE_THREAD}, 88 <unfinished ...>\n'
               '21 100.003 dup(8) = 9 <0.001>\n'
               '20 100.004 <... clone3 resumed>) = 21 <0.001>\n'
               '21 100.005 close(8) = 0 <0.001>\n'
               '21 100.006 pwrite64(0x9, 0x7fffaabb, 0x1000, 0) = -1 ENOSPC (No space left on device) <0.001>\n')
        result = self.parse(raw)
        self.assertEqual(len(result['created']), 1)
        self.assertEqual(result['records'][-1]['path'], '/private/cache/one/database.sqlite')
        self.assertEqual(result['records'][-1]['errno'], 'ENOSPC')
        self.assertEqual(result['original_threads'], [20, 21])

    def test_unknown_fd_truncated_path_and_unowned_thread_are_rejected(self):
        values = (
            '20 100.001 pwrite64(0x8, 0x7ff, 0x1000, 0) = -1 ENOSPC (No space) <0.001>\n',
            '20 100.001 openat(AT_FDCWD, "/private"..., O_RDWR|O_CREAT, 0600) = 8 <0.001>\n',
            '99 100.001 openat(AT_FDCWD, "/private/cache/database.sqlite", O_RDWR|O_CREAT, 0600) = 8 <0.001>\n')
        for value in values:
            with self.assertRaises(audit.Rejected): self.parse(value)

    def test_closed_fd_cannot_supply_a_later_enospc_witness(self):
        raw = ('20 100.001 openat(AT_FDCWD, "/private/cache/database.sqlite-wal", O_RDWR|O_CREAT, 0600) = 8 <0.001>\n'
               '20 100.002 close(8) = 0 <0.001>\n'
               '20 100.003 write(0x8, 0x1000, 0x4) = -1 ENOSPC (No space) <0.001>\n')
        with self.assertRaises(audit.Rejected) as caught: self.parse(raw)
        self.assertEqual(caught.exception.guard, 'daemon-enospc-fd')


class StreamingHistoryTests(unittest.TestCase):
    def test_capture_selects_only_original_bounded_exit_witnesses(self):
        rows = ([{'event': 'worker_started', 'worker': 1, 'pid': 20}]
                + [{'event': 'object_request', 'request_serial': index} for index in range(100)]
                + [{'event': 'worker_stopped', 'worker': 1, 'pid': 20}, {'event': 'backend_stopped'}])
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary)/'history.jsonl'
            path.write_text(''.join(audit.canonical(row)+'\n' for row in rows))
            self.assertEqual(capacity.closure_records(path, audit.parse), [rows[0], rows[-2], rows[-1]])
            path.write_text(''.join(audit.canonical({'event': 'worker_stopped'})+'\n' for _ in range(8)))
            with self.assertRaises(ValueError): capacity.closure_records(path, audit.parse)

    def fixture(self):
        head = capacity_history.HEAD
        rows = []
        def event(kind, serial, time, method='GET', phase='cold_recovery', **fields):
            row = {'event': kind, 'request_serial': serial, 'monotonic_ns': time,
                   'phase': phase, 'method': method, 'path': head, 'request_bytes': 0,
                   'request_sha256': audit.sha(b''), 'if_match': None, 'if_none_match': None,
                   **fields}
            rows.append(row)
            return row
        event('object_request', 1, 10)
        event('object_forwarded', 1, 11)
        response = {'status': 200, 'response_bytes': 4, 'response_sha256': audit.sha(b'head'), 'etag': 'original'}
        event('object_response', 1, 12, response_origin='backend', suppressed=False, **response)
        event('object_response_delivered', 1, 13, **response)
        event('object_request', 2, 14, phase='hot_cache_head_blackhole')
        return rows

    def run_scan(self, rows):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary)/'history.jsonl'
            path.write_text(''.join(audit.canonical(row)+'\n' for row in rows))
            return capacity_history.scan(path, set())

    def test_complete_pairs_and_only_fixed_blackhole_are_accepted(self):
        rows = self.fixture()
        observed, summary = self.run_scan(rows)
        self.assertEqual(observed, [])
        self.assertEqual(summary['requests'], 2)
        self.assertEqual(summary['phases']['cold_recovery']['get_bytes'], 4)

    def test_missing_response_or_changed_body_pair_rejects(self):
        rows = self.fixture()
        with self.assertRaises(audit.Rejected): self.run_scan(rows[:2] + rows[3:])
        rows = self.fixture(); rows[3]['response_sha256'] = '0'*64
        with self.assertRaises(audit.Rejected): self.run_scan(rows)

    def test_missing_original_request_serial_rejects(self):
        rows = self.fixture(); rows[-1]['request_serial'] = 3
        with self.assertRaises(audit.Rejected): self.run_scan(rows)


class PermitWitnessTests(unittest.TestCase):
    def fixture(self):
        source = spec.SCOPES['s2']
        target = dict(source, database='999')
        creation = {'scope': target, 'creator': '11', 'operation': '10001', 'name': 'original'}
        prepared = {'reference': {'creation': creation}}
        call = {'request': {'monotonic_ns': '10', 'wall_ns': '10000000000'},
                'terminal': {'monotonic_ns': '20', 'wall_ns': '10010000000'},
                'finish': {'error': {'code': 'RECOVERY_BUSY'}}}
        prefix = '/scap-test/scap-object/v1/901/7/catalogue/v1/'
        paths = [prefix+'create/11/10001', prefix+'name/'+audit.sha(b'original'),
                 prefix+'abort-proof/11/10001', prefix+'restore-completion/11/10001', audit.head_path(target)]
        requests = {index: {'method': 'GET', 'path': path, 'request_serial': index, 'monotonic_ns': str(11+index)}
                    for index, path in enumerate(paths, 1)}
        responses = {index: {'response': {'bytes': 8}, 'status': 404} for index in requests}
        context = SimpleNamespace(network={'request': requests, 'response': responses},
                                  daemons={'original': {'syscalls': {'created': []}}})
        return context, call, source, prepared

    def test_original_s2_abort_and_completion_absence_are_allowed_metadata(self):
        context, call, source, prepared = self.fixture()
        audit_matrix.permit_rejection(context, call, 's2', source, prepared, 'original')

    def test_payload_target_write_and_unrelated_metadata_are_distinct_rejections(self):
        for mutation, guard in (
            (lambda ctx: ctx.network['request'][1].update(path=audit.data_prefix(spec.SCOPES['s2'])+'1/objects/'+'a'*64), 'recovery-payload-io'),
            (lambda ctx: ctx.network['request'][1].update(method='PUT'), 'recovery-target-put'),
            (lambda ctx: ctx.network['request'][1].update(path='/scap-test/scap-object/v1/901/7/catalogue/v1/create/11/99999'), 's2-prepermit-metadata')):
            context, call, source, prepared = self.fixture(); mutation(context)
            with self.assertRaises(audit.Rejected) as caught:
                audit_matrix.permit_rejection(context, call, 's2', source, prepared, 'original')
            self.assertEqual(caught.exception.guard, guard)

    def test_excess_image_is_rejected_even_without_payload_io(self):
        context, call, source, prepared = self.fixture()
        context.daemons['original']['syscalls']['created'].append({'wall_ns': 10005000000})
        with self.assertRaises(audit.Rejected) as caught:
            audit_matrix.permit_rejection(context, call, 's2', source, prepared, 'original')
        self.assertEqual(caught.exception.guard, 'recovery-local-image')

    def test_metadata_budgets_cannot_be_silently_relaxed(self):
        context, call, source, prepared = self.fixture()
        context.network['response'][1]['response']['bytes'] = spec.MIB+1
        with self.assertRaises(audit.Rejected) as caught:
            audit_matrix.permit_rejection(context, call, 's2', source, prepared, 'original')
        self.assertEqual(caught.exception.guard, 's2-prepermit-metadata')


if __name__ == '__main__':
    unittest.main()
