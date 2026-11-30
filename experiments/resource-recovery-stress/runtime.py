"""Owned daemon, Node, syscall observer and finite kernel deployment assembly."""
from __future__ import annotations

import array
import concurrent.futures
import errno
import hashlib
import json
import os
from pathlib import Path
import secrets
import select
import shutil
import signal
import socket
import struct
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid

import spec
from evidence import (HERE, ROOT, append, bound_outputs, digest, owned_command,
                      persist, require, safe_path, verify_command)


def proc_read(descriptor, name, maximum=256 * 1024):
    child = os.open(name, os.O_RDONLY | os.O_CLOEXEC, dir_fd=descriptor)
    try:
        raw = os.read(child, maximum + 1)
        require(len(raw) <= maximum, 'original procfs observation bound')
        return raw.decode()
    finally:
        os.close(child)


def start_ticks(raw):
    return int(raw.rsplit(')', 1)[1].split()[19])


def status_fields(raw):
    return dict(line.split(':', 1) for line in raw.splitlines() if ':' in line)


def pidfd_poll(descriptor, timeout_ms):
    poller = select.poll()
    poller.register(descriptor, select.POLLIN)
    events = poller.poll(timeout_ms)
    require(not events or (len(events) == 1 and events[0][0] == descriptor),
            'unexpected original pidfd poll result')
    return events[0][1] if events else 0


def proc_namespace(descriptor, name):
    path = 'ns/' + name
    return {'name': os.readlink(path, dir_fd=descriptor),
            'inode': os.stat(path, dir_fd=descriptor).st_ino}


def proc_view(descriptor):
    info = os.fstat(descriptor)
    executable = os.open('exe', os.O_RDONLY | os.O_CLOEXEC, dir_fd=descriptor)
    with os.fdopen(executable, 'rb') as stream:
        checksum = hashlib.file_digest(stream, 'sha256').hexdigest()
    return {'procfs_identity': {'device': info.st_dev, 'inode': info.st_ino},
            'stat': proc_read(descriptor, 'stat'), 'status': proc_read(descriptor, 'status'),
            'cmdline': proc_read(descriptor, 'cmdline'),
            'cgroup_membership': proc_read(descriptor, 'cgroup'), 'exe_sha256': checksum,
            'namespaces': {name: proc_namespace(descriptor, name) for name in ('pid', 'mnt')}}


def validate_process_mapping(value, proof, binary_sha256):
    peer = value['peer_credentials']
    require(peer == {'pid': proof['reported_pid'], 'uid': proof['uid'], 'gid': proof['gid']},
            'original socket peer credentials do not identify the owned daemon')
    pid_namespace = {'name': proof['pid_namespace'], 'inode': proof['pid_namespace_inode']}
    require(value['controller_pid_namespace'] == pid_namespace,
            'NOT_RUN: syscall observer and daemon require the same PID namespace')
    require(value['boot_id'] == proof['boot_id'], 'original daemon boot identity changed')
    for view in value['views'].values():
        fields = status_fields(view['status'])
        require(int(view['stat'].split(' ', 1)[0]) == peer['pid']
                and start_ticks(view['stat']) == start_ticks(proof['stat'])
                and int(fields['Pid']) == int(fields['Tgid']) == peer['pid']
                and fields['NSpid'].split() == [str(peer['pid'])]
                and fields['Uid'].split() == [str(peer['uid'])] * 4
                and fields['Gid'].split() == [str(peer['gid'])] * 4,
                'original syscall target process identity changed')
        require(view['namespaces']['pid'] == pid_namespace
                and view['namespaces']['mnt'] == {'name': proof['mount_namespace'],
                                                 'inode': proof['mount_namespace_inode']}
                and view['cgroup_membership'] == proof['cgroup_membership']
                and view['cmdline'] == '\0'.join(proof['exec_argv']) + '\0'
                and view['exe_sha256'] == binary_sha256 == proof['binary_sha256'],
                'original syscall target namespace/cgroup/executable changed')
    require(value['views']['passed_fd']['procfs_identity'] == proof['procfs_identity'],
            'original passed proc directory identity changed')


def free_port():
    with socket.socket() as channel:
        channel.bind(('127.0.0.1', 0))
        return channel.getsockname()[1]


class Probe:
    def __init__(self, node, private, evidence, source_config, trace):
        self.trace, self.pending, self.lock = trace, {}, threading.Lock()
        config = Path(private) / 'probe.private.json'
        persist(config, source_config)
        self.stderr_path = Path(evidence) / 'probe.stderr'
        self.stderr = self.stderr_path.open('xb')
        self.process = subprocess.Popen([str(node), str(HERE / 'probe.mjs'), str(config), str(evidence)],
                                        cwd=ROOT, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                        stderr=self.stderr, text=True, bufsize=1, start_new_session=True,
                                        preexec_fn=bound_outputs)
        self.trace.emit('probe_spawned', pid=self.process.pid,
                        argv=[str(node), str(HERE / 'probe.mjs'), str(config), str(evidence)])
        self.reader = threading.Thread(target=self._read, name='recovery-sdk-reader')
        self.reader.start()

    def _read(self):
        error = None
        try:
            for line in self.process.stdout:
                require(len(line) <= 1024 * 1024, 'probe command response bound')
                value = json.loads(line)
                with self.lock:
                    future = self.pending.pop(value['id'])
                future.set_result(value)
        except BaseException as failure:
            error = failure
        finally:
            with self.lock:
                for future in self.pending.values():
                    future.set_exception(error or RuntimeError('owned SDK probe exited with requests pending'))
                self.pending.clear()

    def submit(self, command):
        future = concurrent.futures.Future()
        with self.lock:
            require(command['id'] not in self.pending and len(self.pending) < spec.BOUNDS['sdk_parallel'], 'probe command capacity')
            self.pending[command['id']] = future
        self.trace.emit('sdk_command_issued', command=command)
        self.process.stdin.write(json.dumps(command, separators=(',', ':')) + '\n')
        self.process.stdin.flush()
        return future

    def call(self, command, timeout=None):
        return self.submit(command).result(timeout or (spec.DEADLINES['client_ms'] / 1000 + 5))

    def close(self):
        if self.process.poll() is None:
            self.process.stdin.close()
            try:
                self.process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                os.killpg(self.process.pid, signal.SIGKILL)
                self.process.wait(timeout=10)
        self.reader.join(timeout=5)
        require(not self.reader.is_alive(), 'probe reader did not finish')
        self.stderr.close()
        self.trace.emit('probe_reaped', pid=self.process.pid, exit_code=self.process.returncode,
                        stderr_sha256=digest(self.stderr_path))
        require(self.process.returncode == 0, 'owned SDK recorder failed')


def command_text(argv):
    values = [str(item) for item in argv]
    require(all(value and not any(char.isspace() or char in "'\"\\;$`" for char in value)
                for value in values), 'ambiguous systemd exec argument')
    return ' '.join(values)


class Daemon:
    def __init__(self, label, server, configuration, environment, private, evidence, trace,
                 *, kernel_fault=None):
        self.label, self.trace, self.server = label, trace, Path(server)
        self.private = Path(private) / label
        self.private.mkdir(mode=0o700)
        self.evidence = Path(evidence)
        self.configuration = configuration
        self.endpoint = 'http://' + configuration['listen']
        self.environment = environment
        self.kernel_fault = kernel_fault
        self.unit = 'scap-recovery-' + uuid.uuid4().hex + '.service' if kernel_fault else None
        self.nonce = secrets.token_hex(24)
        self.process = None
        self.proc_fd = None
        self.pid_fd = None
        self.observer = None
        self.sample_stop = threading.Event()
        self.samples = 0
        self.sample_errors = []
        self.sampler = None
        self.closed = False
        self.syscall = None
        self.syscall_path = self.evidence / f'{label}.syscalls'
        self.config_path = self.evidence / f'{label}.config.json'
        self.preexec_path = self.evidence / f'{label}.preexec.json'
        self.postexec_path = self.evidence / f'{label}.postexec.json'
        self.pressure_path = self.evidence / f'{label}.pressure.jsonl'
        self.sample_path = self.evidence / f'{label}.resources.jsonl'
        self.pressure_nonce = secrets.token_hex(24)
        self._command_serial = 0

    def command(self, label, argv, timeout=10):
        self._command_serial += 1
        return owned_command(argv, self.evidence,
                             f'{self.label}-{self._command_serial:03}-{label}', timeout)

    def start(self):
        socket_path = self.private / 'observer.sock'
        require(len(str(socket_path).encode()) < 108, 'owned Unix observer socket path bound')
        channel = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        channel.bind(str(socket_path))
        channel.listen(1)
        channel.settimeout(spec.DEADLINES['startup_ms'] / 1000)
        config = self.configuration
        if self.unit:
            config['cache_directory'] = '/run/' + self.unit.removesuffix('.service')
            config['resource_envelope'] = {
                'version': 1,
                'memory_bytes': spec.KERNEL['oom_memory_bytes'] if self.kernel_fault.startswith('memory') else spec.KERNEL['ordinary_memory_bytes'],
                'swap_bytes': 0, 'cpu_millis_per_second': 2000, 'tasks': spec.KERNEL['tasks'],
                'temporary_bytes': spec.KERNEL['cache_bytes'] + spec.KERNEL['tmp_bytes'] + spec.KERNEL['var_tmp_bytes'],
                'temporary_inodes': spec.KERNEL['cache_inodes'] + spec.KERNEL['tmp_inodes'] + spec.KERNEL['var_tmp_inodes'],
            }
        else:
            Path(config['cache_directory']).mkdir(mode=0o700)
        persist(self.config_path, config)
        argv = [sys.executable, '-I', '-B', HERE / 'observe_exec.py', '--record', self.preexec_path,
                '--socket', socket_path, '--nonce', self.nonce, '--', self.server, self.config_path]
        if self.kernel_fault in ('memory', 'disk'):
            pressure = [sys.executable, '-I', '-B', HERE / 'pressure.py', '--mode', self.kernel_fault,
                        '--private', self.private, '--cache', config['cache_directory'],
                        '--record', self.pressure_path, '--case', self.label, '--nonce', self.pressure_nonce,
                        '--maximum', spec.KERNEL['pressure_max_bytes'] if self.kernel_fault == 'memory'
                        else spec.KERNEL['filler_max_bytes']]
            helper_path = self.private / 'helper-command.json'
            persist(helper_path, [str(value) for value in pressure])
            argv[argv.index('--'):argv.index('--')] = ['--helper-command-file', helper_path]
        for stream in ('stdout', 'stderr'):
            (self.evidence / f'{self.label}.{stream}').touch(mode=0o600, exist_ok=False)
        if self.unit:
            self._start_unit(argv)
        else:
            self.stdout = (self.evidence / f'{self.label}.stdout').open('ab')
            self.stderr = (self.evidence / f'{self.label}.stderr').open('ab')
            self.process = subprocess.Popen([str(item) for item in argv], cwd=ROOT, env=self.environment,
                                            stdin=subprocess.DEVNULL, stdout=self.stdout, stderr=self.stderr,
                                            start_new_session=True)
            self.trace.emit('daemon_spawned', label=self.label, pid=self.process.pid,
                            pid_source='owned_Popen_child', argv=[str(item) for item in argv])
        try:
            connected, _ = channel.accept()
            with connected:
                peer = struct.unpack('3i', connected.getsockopt(socket.SOL_SOCKET,
                                                               socket.SO_PEERCRED, struct.calcsize('3i')))
                self.peer_credentials = dict(zip(('pid', 'uid', 'gid'), peer))
                raw, ancillary, flags, _ = connected.recvmsg(8192, socket.CMSG_SPACE(array.array('i').itemsize))
            require(not flags, 'truncated original process proof')
            value = json.loads(raw)
            require(value['nonce'] == self.nonce and value['record'] == str(self.preexec_path),
                    'owned process nonce/source mismatch')
            require(value['reported_pid'] == self.peer_credentials['pid'],
                    'NOT_RUN: original peer and exec daemon require the same PID namespace')
            descriptors = array.array('i')
            for level, kind, data in ancillary:
                require(level == socket.SOL_SOCKET and kind == socket.SCM_RIGHTS, 'unexpected process proof ancillary')
                descriptors.frombytes(data[:len(data) - len(data) % descriptors.itemsize])
            require(len(descriptors) == 1, 'exactly one original proc directory required')
            self.proc_fd = descriptors[0]
            os.set_inheritable(self.proc_fd, False)
        finally:
            channel.close()
            socket_path.unlink(missing_ok=True)
        self.proof = json.loads(self.preexec_path.read_text())
        require(self.proof['nonce'] == self.nonce and self.proof['binary_sha256'] == digest(self.server),
                'original daemon binary proof')
        require(start_ticks(proc_read(self.proc_fd, 'stat')) == start_ticks(self.proof['stat']),
                'process identity changed across exec')
        self.pid = self.proof['reported_pid']
        self.trace.emit('daemon_proof_received', label=self.label, pid=self.pid,
                        start_ticks=start_ticks(self.proof['stat']), preexec_file=self.preexec_path.name,
                        binary_sha256=self.proof['binary_sha256'], unit=self.unit,
                        peer_credentials=self.peer_credentials)
        until = time.monotonic() + spec.DEADLINES['startup_ms'] / 1000
        while time.monotonic() < until:
            try:
                with urllib.request.urlopen(self.endpoint + '/healthz', timeout=.5) as response:
                    body = response.read(4097)
                    self.trace.emit('health_response', label=self.label, status=response.status,
                                    bytes=len(body), sha256=hashlib.sha256(body).hexdigest())
                    if response.status == 200:
                        break
            except (OSError, urllib.error.URLError):
                pass
            time.sleep(.05)
        else:
            raise TimeoutError('actual daemon did not become ready within fixed startup bound')
        descriptor = os.open('exe', os.O_RDONLY | os.O_CLOEXEC, dir_fd=self.proc_fd)
        with os.fdopen(descriptor, 'rb') as stream:
            require(hashlib.file_digest(stream, 'sha256').hexdigest() == digest(self.server),
                    'exec did not produce the original daemon')
        self.start_syscalls()
        self.sampler = threading.Thread(target=self._sample, name=f'{self.label}-sampler')
        self.sampler.start()
        self.trace.emit('daemon_ready', label=self.label, endpoint=self.endpoint,
                        worker_instance=config['worker_instance'], cache=config['cache_directory'])
        return self

    def _start_unit(self, argv):
        environment_path = self.private / 'credentials.env'
        with environment_path.open('x') as stream:
            os.chmod(environment_path, 0o600)
            for name in ('SCAP_RECOVERY_ACCESS', 'SCAP_RECOVERY_SECRET'):
                stream.write(name + '=' + self.environment[name] + '\n')
        config = self.configuration
        mount = f'uid={os.getuid()},gid={os.getgid()},mode=0700'
        finalize = [sys.executable, '-I', '-B', HERE / 'observe_exec.py', '--finalize',
                    '--record', self.postexec_path]
        properties = {
            'User': str(os.getuid()), 'Group': str(os.getgid()), 'Type': 'exec',
            'MemoryMax': str(config['resource_envelope']['memory_bytes']), 'MemorySwapMax': '0',
            'CPUQuota': '200%', 'CPUQuotaPeriodSec': '100ms', 'TasksMax': '256',
            'OOMPolicy': 'kill', 'OOMScoreAdjust': '0', 'RuntimeMaxSec': str(spec.KERNEL['unit_runtime_seconds']) + 's',
            'RemainAfterExit': 'yes', 'NoNewPrivileges': 'yes', 'CapabilityBoundingSet': '',
            'ProtectControlGroups': 'yes', 'CPUSchedulingPolicy': 'other', 'LimitRTPRIO': '0',
            'RestrictRealtime': 'yes', 'WorkingDirectory': config['cache_directory'],
            'LimitFSIZE': str(spec.BOUNDS['file_bytes']),
            'EnvironmentFile': str(environment_path), 'Environment': 'SQLITE_TMPDIR=/tmp TMPDIR=/tmp',
            'TemporaryFileSystem': f"{config['cache_directory']}:size=64M,nr_inodes=4096,{mount} "
                                   f'/tmp:size=16M,nr_inodes=1024,{mount} '
                                   f'/var/tmp:size=16M,nr_inodes=1024,{mount}',
            'StandardOutput': 'append:' + str(self.evidence / f'{self.label}.stdout'),
            'StandardError': 'append:' + str(self.evidence / f'{self.label}.stderr'),
            'ExecStopPost': command_text(finalize),
        }
        self.properties = properties
        invocation = ['sudo', '-n', 'systemd-run', '--quiet', '--no-block', '--unit', self.unit,
                      *[f'--property={key}={value}' for key, value in properties.items()],
                      *[str(item) for item in argv]]
        persist(self.evidence / f'{self.label}.unit-input.json',
                {'unit': self.unit, 'properties': properties, 'argv': invocation})
        verify_command(self.command('launch', invocation, 15))

    def _sample(self):
        while not self.sample_stop.is_set():
            operation = 'stat'
            try:
                raw_stat = proc_read(self.proc_fd, 'stat')
                require(start_ticks(raw_stat) == start_ticks(self.proof['stat']), 'owned sample start ticks')
                operation = 'status'
                raw_status = proc_read(self.proc_fd, 'status')
                operation = 'fd'
                value = {'label': self.label, 'monotonic_ns': str(time.monotonic_ns()),
                         'stat': raw_stat, 'status': raw_status,
                         'fds': len(os.listdir(self.proc_fd_path('fd')))}
                operation = 'persist'
                require(self.samples < spec.BOUNDS['samples'], 'resource sample count bound')
                append(self.sample_path, value)
                self.samples += 1
            except OSError as error:
                try:
                    require(operation in ('stat', 'status', 'fd')
                            and error.errno in (errno.ENOENT, errno.ESRCH, errno.EACCES),
                            'unexpected original procfs sample failure: ' + repr(error))
                    observed = time.monotonic_ns()
                    # A disappearing proc file, or a permission change during
                    # exit, is not by itself evidence that the task has died.
                    # This handle was bound while the proven original task was
                    # alive. One existing sample interval permits the kernel's
                    # exit/procfs teardown race, without retrying a live error.
                    flags = pidfd_poll(self.pid_fd, spec.BOUNDS['sample_interval_ms'])
                    info = os.fstat(self.proc_fd)
                    self.trace.emit('daemon_sampler_proc_unavailable', label=self.label,
                                    pid=self.pid, start_ticks=start_ticks(self.proof['stat']),
                                    boot_id=self.proof['boot_id'], pidfd=self.pid_fd,
                                    procfs_identity={'device': info.st_dev, 'inode': info.st_ino},
                                    operation=operation, errno=error.errno, samples=self.samples,
                                    observed_monotonic_ns=str(observed), poll_flags=flags,
                                    poll_timeout_ms=spec.BOUNDS['sample_interval_ms'])
                    require(flags in (select.POLLIN, select.POLLIN | select.POLLHUP),
                            'original procfs sample disappeared while pidfd did not confirm exit')
                except BaseException as failure:
                    self.sample_errors.append(repr(failure))
                break
            except BaseException as error:
                self.sample_errors.append(repr(error))
                break
            self.sample_stop.wait(spec.BOUNDS['sample_interval_ms'] / 1000)

    def proc_fd_path(self, name):
        # This path names the already-proven original directory fd, never Popen.pid.
        return f'/proc/self/fd/{self.proc_fd}/{name}'

    def start_syscalls(self):
        # procfs directory inodes belong to a mount, not to the task globally.
        # systemd can mount a distinct /proc in the daemon's private namespace.
        # Bind the controller's numeric target through the original socket's
        # kernel peer credentials, and preserve both live views for the reader.
        candidate = Path('/proc') / str(self.peer_credentials['pid'])
        mapping = {'source': 'owned_SO_PEERCRED_and_passed_proc_fd',
                   'monotonic_ns': str(time.monotonic_ns()),
                   'peer_credentials': self.peer_credentials, 'candidate': str(candidate),
                   'boot_id': Path('/proc/sys/kernel/random/boot_id').read_text().strip(),
                   'controller_pid_namespace': {'name': os.readlink('/proc/self/ns/pid'),
                                                'inode': os.stat('/proc/self/ns/pid').st_ino},
                   'views': {'passed_fd': proc_view(self.proc_fd)}}
        candidate_fd = os.open(candidate, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
        try:
            mapping['views']['controller_proc'] = proc_view(candidate_fd)
        finally:
            os.close(candidate_fd)
        mapping_file = persist(self.evidence / f'{self.label}.proc-mapping.json', mapping)
        validate_process_mapping(mapping, self.proof, digest(self.server))
        self.pid_fd = os.pidfd_open(self.pid, 0)
        # Revalidate the still-open original proc directory after opening the
        # numeric PID handle, so PID reuse cannot substitute another task.
        require(start_ticks(proc_read(self.proc_fd, 'stat')) == start_ticks(self.proof['stat']),
                'original task changed while opening lifetime handle')
        pidfd_info = Path('/proc/self/fdinfo') / str(self.pid_fd)
        raw_pidfd_info = pidfd_info.read_text()
        fields = status_fields(raw_pidfd_info)
        require(fields.get('Pid', '').strip() == str(self.pid)
                and fields.get('NSpid', '').split() == [str(self.pid)]
                and pidfd_poll(self.pid_fd, 0) == 0,
                'original lifetime handle does not identify a live daemon')
        self.trace.emit('daemon_lifetime_handle_opened', label=self.label, pid=self.pid,
                        source='owned_pidfd_open_after_original_proc_mapping', pidfd=self.pid_fd,
                        start_ticks=start_ticks(self.proof['stat']), boot_id=self.proof['boot_id'],
                        fdinfo=raw_pidfd_info, poll_flags=0)
        initial_threads = sorted(int(name) for name in os.listdir(self.proc_fd_path('task')))
        initial_fds = {}
        for name in os.listdir(self.proc_fd_path('fd')):
            try:
                initial_fds[name] = os.readlink(self.proc_fd_path('fd/' + name))
            except FileNotFoundError:
                pass
        self.syscall_path.touch(mode=0o600, exist_ok=False)
        argv = ['sudo', '-n', 'strace', '-f', '-qq', '-ttt', '-T', '-s', str(spec.BOUNDS['syscall_path_bytes']),
                '-e', 'trace=open,openat,openat2,close,dup,dup2,dup3,mkdir,mkdirat,unlink,unlinkat,write,writev,pwrite64,fsync,fdatasync,ftruncate,fallocate,clone,clone3',
                '-e', 'raw=write,writev,pwrite64', '-o', str(self.syscall_path), '-p', str(self.pid)]
        self.syscall_stdout = (self.evidence / f'{self.label}.strace.stdout').open('xb')
        self.syscall_stderr = (self.evidence / f'{self.label}.strace.stderr').open('xb')
        self.syscall = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=self.syscall_stdout,
                                        stderr=self.syscall_stderr, start_new_session=True,
                                        preexec_fn=bound_outputs)
        self.trace.emit('syscall_observer_spawned', label=self.label, pid=self.syscall.pid, argv=argv,
                        original_threads=initial_threads, original_fds=initial_fds,
                        process_mapping=mapping_file)
        until = time.monotonic() + 5
        while time.monotonic() < until:
            fields = status_fields(proc_read(self.proc_fd, 'status'))
            if int(fields.get('TracerPid', '0')) > 0:
                self.trace.emit('syscall_observer_attached', label=self.label,
                                tracer_pid=int(fields['TracerPid']), daemon_pid=self.pid,
                                original_threads=sorted(int(name) for name in os.listdir(self.proc_fd_path('task'))))
                return
            require(self.syscall.poll() is None, 'syscall observer could not attach to owned daemon')
            time.sleep(.01)
        raise TimeoutError('actual syscall observer did not attach')

    def trigger(self):
        require(self.unit is not None, 'kernel fault requires owned systemd unit')
        persist(self.private / 'pressure-trigger.json', {'case': self.label, 'nonce': self.pressure_nonce})
        self.trace.emit('pressure_trigger_written', label=self.label, nonce=self.pressure_nonce)

    def wait_pressure(self, event, timeout=10):
        until = time.monotonic() + timeout
        while time.monotonic() < until:
            if self.pressure_path.exists():
                rows = [json.loads(line) for line in self.pressure_path.read_text().splitlines()]
                if any(row['event'] == event for row in rows):
                    return rows
            time.sleep(.01)
        raise TimeoutError('owned pressure witness missing: ' + event)

    def release_pressure(self):
        persist(self.private / 'pressure-release.json', {'case': self.label, 'nonce': self.pressure_nonce})
        self.trace.emit('pressure_release_written', label=self.label, nonce=self.pressure_nonce)
        self.wait_pressure('private_filler_removed')

    def show(self, label):
        require(self.unit is not None, 'systemd observation requires owned unit')
        return self.command(label, ['sudo', '-n', 'systemctl', 'show', '--all', self.unit])

    def wait_oom(self):
        until = time.monotonic() + 10
        while time.monotonic() < until:
            if self.postexec_path.exists():
                result = self.show('oom-original-systemd')
                raw = (self.evidence / result['stdout']['file']).read_text()
                require('Result=oom-kill\n' in raw and 'ExecMainStatus=9\n' in raw,
                        'actual daemon must die from group OOM, not an injected signal')
                self.trace.emit('daemon_kernel_oom_observed', label=self.label, pid=self.pid,
                                command_file=f'{self.label}-{self._command_serial:03}-oom-original-systemd.command.json')
                return
            time.sleep(.02)
        raise TimeoutError('actual daemon group OOM did not occur')

    def close(self):
        if self.closed:
            return
        errors = []

        def attempt(action):
            try:
                action()
            except BaseException as error:
                errors.append(type(error).__name__ + ': ' + str(error))

        def stop_unit():
            attempt(lambda: self.show('before-stop-systemd'))
            stopped = self.command('stop', ['sudo', '-n', 'systemctl', 'stop', self.unit])
            if stopped['exit_code'] != 0 or stopped['timed_out']:
                # This is failed-run cleanup, never an OOM witness. Preserve
                # both commands and fail the contract even when cleanup works.
                errors.append('owned systemd stop failed')
                self.command('failed-cleanup-kill', ['sudo', '-n', 'systemctl', 'kill',
                             '--kill-whom=all', '--signal=KILL', self.unit])
                verify_command(self.command('failed-cleanup-stop', ['sudo', '-n', 'systemctl', 'stop', self.unit]))
            self.command('is-active', ['sudo', '-n', 'systemctl', 'is-active', self.unit])
            attempt(lambda: self.show('after-stop-systemd'))
            cgroup = Path(self.proof['cgroup_path']) if hasattr(self, 'proof') else Path('/sys/fs/cgroup/system.slice') / self.unit
            try:
                info = cgroup.stat()
                cleanup = {'path': str(cgroup), 'device': info.st_dev, 'inode': info.st_ino,
                           'procs': (cgroup / 'cgroup.procs').read_text(),
                           'events': (cgroup / 'cgroup.events').read_text()}
                require(not cleanup['procs'].strip() and 'populated 0' in cleanup['events'], 'owned cgroup still populated')
            except FileNotFoundError as error:
                cleanup = {'path': str(cgroup), 'missing_errno': error.errno}
            persist(self.evidence / f'{self.label}.cleanup.json', cleanup)
            self.command('reset-failed', ['sudo', '-n', 'systemctl', 'reset-failed', self.unit])
            self.trace.emit('daemon_unit_reaped', label=self.label, unit=self.unit,
                            cache_namespace_destroyed=True, cleanup_file=f'{self.label}.cleanup.json')

        def stop_process():
            if self.process.poll() is None:
                os.killpg(self.process.pid, signal.SIGKILL)
            code = self.process.wait(timeout=10)
            self.trace.emit('daemon_reaped', label=self.label, pid=self.process.pid, exit_code=code)

        def remove_cache():
            cache = Path(self.configuration['cache_directory'])
            if cache.exists():
                shutil.rmtree(cache)
            require(not cache.exists(), 'owned compute cache survived')
            self.trace.emit('cache_deleted', label=self.label, cache=str(cache), absent=True)

        def stop_observer():
            try:
                self.syscall.wait(timeout=10)
            except subprocess.TimeoutExpired:
                errors.append('syscall observer needed failed-run cleanup')
                os.killpg(self.syscall.pid, signal.SIGKILL)
                self.syscall.wait(timeout=10)
            self.trace.emit('syscall_observer_reaped', label=self.label, pid=self.syscall.pid,
                            exit_code=self.syscall.returncode, file=self.syscall_path.name,
                            sha256=digest(self.syscall_path))
            require(self.syscall.returncode == 0, 'owned syscall observer failed')

        try:
            if self.unit:
                attempt(stop_unit)
            elif self.process is not None:
                attempt(stop_process)
                if self.process.poll() is not None:
                    attempt(remove_cache)
            if self.syscall is not None:
                attempt(stop_observer)
        finally:
            self.sample_stop.set()
            if self.sampler is not None:
                attempt(lambda: self.sampler.join(timeout=5))
                if self.sampler.is_alive():
                    errors.append('resource sampler did not finish')
            if self.proc_fd is not None:
                attempt(lambda: os.close(self.proc_fd))
                self.proc_fd = None
            if self.pid_fd is not None:
                attempt(lambda: os.close(self.pid_fd))
                self.pid_fd = None
            for name in ('stdout', 'stderr', 'syscall_stdout', 'syscall_stderr'):
                stream = getattr(self, name, None)
                if stream is not None:
                    attempt(stream.close)
        if self.sample_errors or self.samples == 0:
            errors.append('original daemon samples missing or failed: ' + repr(self.sample_errors))
        self.closed = not errors
        require(not errors, 'owned cleanup failed: ' + repr(errors))
