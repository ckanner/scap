"""Independent owned process, finite deployment and file-syscall witnesses."""
from __future__ import annotations

from decimal import Decimal
import ast
import os
from pathlib import Path
import re

import spec
from audit_common import (descriptor, digest, equal, lines, moment, only, read,
                          number, parse, require, seconds_fields, stat_fields)


def process_mapping(value, proof, process, binary):
    """Bind an actual strace target across distinct procfs mounts, never PID alone."""
    guard = 'daemon-proc-mapping'
    peer = {'pid': proof['reported_pid'], 'uid': proof['uid'], 'gid': proof['gid']}
    equal(value['peer_credentials'], peer, guard, 'original Unix peer is not the exec daemon')
    equal(process['peer_credentials'], peer, guard, 'socket receipt and target peer differ')
    require(value['source'] == 'owned_SO_PEERCRED_and_passed_proc_fd'
            and value['candidate'] == '/proc/' + str(peer['pid'])
            and value['boot_id'] == proof['boot_id'], guard, 'target origin/path/boot changed')
    namespace = {'name': proof['pid_namespace'], 'inode': proof['pid_namespace_inode']}
    equal(value['controller_pid_namespace'], namespace, guard, 'unsupported cross-PID-namespace target')
    require(set(value['views']) == {'passed_fd', 'controller_proc'}, guard, 'two original proc views required')
    for view in value['views'].values():
        require(set(view['procfs_identity']) == {'device', 'inode'}
                and all(type(part) is int and part > 0 for part in view['procfs_identity'].values()),
                guard, 'missing original procfs mount identity')
        stat = stat_fields(view['stat'])
        require(stat['pid'] == peer['pid'] and stat['start_ticks'] == stat_fields(proof['stat'])['start_ticks'],
                guard, 'reused PID or helper substituted for the exec daemon')
        fields = {key: item.strip() for key, item in
                  (line.split(':', 1) for line in view['status'].splitlines() if ':' in line)}
        require(fields['Pid'] == fields['Tgid'] == str(peer['pid'])
                and fields['NSpid'].split() == [str(peer['pid'])]
                and fields['Uid'].split() == [str(peer['uid'])] * 4
                and fields['Gid'].split() == [str(peer['gid'])] * 4,
                guard, 'raw procfs PID namespace or credentials changed')
        equal(view['namespaces']['pid'], namespace, guard, 'target PID namespace changed')
        equal(view['namespaces']['mnt'], {'name': proof['mount_namespace'], 'inode': proof['mount_namespace_inode']},
              guard, 'target private mount namespace changed')
        require(view['cgroup_membership'] == proof['cgroup_membership']
                and view['cmdline'] == '\0'.join(proof['exec_argv']) + '\0'
                and view['exe_sha256'] == binary['sha256'] == proof['binary_sha256'],
                guard, 'target cgroup, original argv or executable changed')
    equal(value['views']['passed_fd']['procfs_identity'], proof['procfs_identity'],
          guard, 'transferred original proc directory changed')


def command(directory, path):
    value = read(directory / path)
    require(value['pid_source'] == 'owned_Popen_child' and type(value['pid']) is int
            and int(value['spawn_monotonic_ns']) < int(value['wait_monotonic_ns'])
            and not value['timed_out'] and not value.get('output_bound_exceeded')
            and not value.get('output_capture_errors') and not value.get('controller_error'),
            'owned-command', 'command lacks original owned lifetime')
    output = descriptor(directory, value['stdout'], maximum=spec.BOUNDS['file_bytes']).decode()
    descriptor(directory, value['stderr'], maximum=spec.BOUNDS['file_bytes'])
    return value, output


def parse_syscalls(raw, spawn, proof, cache):
    """Track actual open/dup/close relationships. write buffers remain raw addresses."""
    threads = set(spawn['original_threads'])
    require(proof['reported_pid'] in threads and threads, 'daemon-syscalls', 'no original daemon thread set')
    files = {int(key): value for key, value in spawn['original_fds'].items()}
    pending, records, created, clones, observed_threads = {}, [], [], [], set()
    require(not any(value.endswith('database.sqlite') for value in files.values()),
            'cold-cache-empty', 'syscall observer began after a native image was open')
    for line in raw.splitlines():
        match = re.fullmatch(r'(?:\[pid\s+)?(\d+)(?:\])?\s+(\d+\.\d+)\s+(.*)', line)
        if not match:
            match = re.fullmatch(r'(\d+\.\d+)\s+(.*)', line)
            require(match is not None, 'daemon-syscalls', 'unparsed original syscall line')
            pid, clock, text = proof['reported_pid'], match[1], match[2]
        else:
            pid, clock, text = int(match[1]), match[2], match[3]
        wall = int(Decimal(clock) * 1_000_000_000)
        observed_threads.add(pid)
        if text.startswith(('--- ', '+++ ')):
            continue
        if '<unfinished ...>' in text:
            require(pid not in pending, 'daemon-syscalls', 'overlapping unfinished original syscall')
            pending[pid] = (wall, text.split('<unfinished ...>', 1)[0])
            continue
        if text.startswith('<... '):
            resumed = re.fullmatch(r'<\.\.\. (\w+) resumed>(.*)', text)
            require(resumed is not None and pid in pending, 'daemon-syscalls', 'orphan resumed syscall')
            wall, prefix = pending.pop(pid)
            text = prefix + resumed[2]
        call = re.fullmatch(r'(\w+)\((.*)\)\s+=\s+(.+?)(?:\s+<\d+\.\d+>)?', text)
        require(call is not None, 'daemon-syscalls', 'invalid original syscall shape')
        name, args, returned = call.groups()
        result = re.match(r'(-?\d+|0x[0-9a-f]+)', returned)
        if result is None and returned.startswith('?'):
            continue  # Tracee died with this original call incomplete.
        require(result is not None, 'daemon-syscalls', 'missing syscall return value')
        value = int(result[1], 0) if result[1].startswith('0x') else int(result[1])
        record = {'pid': pid, 'wall_ns': wall, 'name': name, 'args': args,
                  'returned': value, 'errno': 'ENOSPC' if 'ENOSPC' in returned else None, 'path': None}
        if name in ('clone', 'clone3') and value > 0:
            require('CLONE_FILES' in args and 'CLONE_THREAD' in args,
                    'daemon-syscalls', 'unexpected process fork or independent file table')
            clones.append((pid, value))
        elif name in ('open', 'openat', 'openat2', 'mkdir', 'mkdirat', 'unlink', 'unlinkat'):
            quoted = re.search(r'"(?:[^"\\]|\\.)*"', args)
            require(quoted is not None and args[quoted.end():quoted.end()+3] != '...',
                    'daemon-syscalls', 'missing or truncated original pathname')
            path = ast.literal_eval(quoted[0])
            require(len(path.encode()) < spec.BOUNDS['syscall_path_bytes'], 'daemon-syscalls', 'pathname at truncation bound')
            if not path.startswith('/'):
                base = proof.get('cwd', cache)
                first = args.split(',', 1)[0]
                if name.endswith('at') or name == 'openat2':
                    if first != 'AT_FDCWD':
                        require(first.isdigit() and int(first) in files, 'daemon-syscalls', 'unknown relative directory fd')
                        base = files[int(first)]
                path = os.path.normpath(base + '/' + path)
            record['path'] = path
            if name.startswith('open') and value >= 0:
                files[value] = path
                if 'O_CREAT' in args and path.endswith('database.sqlite'):
                    created.append(record)
        elif name in ('dup', 'dup2', 'dup3') and value >= 0:
            source = int(args.split(',', 1)[0], 0)
            require(source in files, 'daemon-syscalls', 'duplicate of unknown original fd')
            files[value] = files[source]
        elif name == 'close' and value == 0:
            files.pop(int(args, 0), None)
        elif name in ('write', 'writev', 'pwrite64', 'fsync', 'fdatasync', 'ftruncate', 'fallocate'):
            descriptor_number = int(args.split(',', 1)[0], 0)
            record['path'] = files.get(descriptor_number)
            if record['errno'] == 'ENOSPC':
                require(record['path'] is not None, 'daemon-enospc-fd', 'ENOSPC fd has no original open/dup witness')
        records.append(record)
    for _ in range(len(clones) + 1):
        changed = False
        for parent, child in clones:
            if parent in threads and child not in threads:
                threads.add(child); changed = True
        if not changed:
            break
    require(observed_threads <= threads, 'daemon-syscalls', 'syscall TID is not the original daemon or an observed clone')
    require(records, 'daemon-syscalls', 'empty original daemon syscall capture')
    return {'records': records, 'created': created, 'original_threads': sorted(threads)}


def within(call, row):
    # Node's wall clock is millisecond-granularity; retain that uncertainty.
    return int(call['request']['wall_ns']) - 1_000_000 <= row['wall_ns'] <= int(call['terminal']['wall_ns']) + 1_000_000


def deployment(proof, config, mode):
    memory = spec.KERNEL['oom_memory_bytes'] if mode.startswith('memory') else spec.KERNEL['ordinary_memory_bytes']
    expected = {'memory.max': str(memory), 'memory.swap.max': '0', 'memory.oom.group': '1',
                'cpu.max': '200000 100000', 'cpu.max.burst': '0', 'pids.max': '256', 'cgroup.type': 'domain'}
    for key, value in expected.items():
        require(proof['controls'][key] == {'text': value + '\n'}, 'fixed-kernel-budget', key + ' differs from actual kernel input')
    require(proof['scheduler'] == 0 and proof['oom_score_adj'].strip() == '0',
            'fixed-kernel-budget', 'unplanned scheduler/OOM exemption')
    for name, size, inodes in ((config['cache_directory'], spec.KERNEL['cache_bytes'], spec.KERNEL['cache_inodes']),
                               ('/tmp', spec.KERNEL['tmp_bytes'], spec.KERNEL['tmp_inodes']),
                               ('/var/tmp', spec.KERNEL['var_tmp_bytes'], spec.KERNEL['var_tmp_inodes'])):
        observed = proof['mounts'][name]
        require(observed['blocks'] * observed['block_size'] == size and observed['inodes'] == inodes,
                'fixed-kernel-budget', 'private mount geometry differs')
        mount = [line for line in proof['mountinfo'].splitlines() if line.split()[4] == name]
        require(len(mount) == 1 and ' - tmpfs ' in mount[0], 'fixed-kernel-budget', 'mount not actual private tmpfs')
    equal(config['resource_envelope'], {'version': 1, 'memory_bytes': memory, 'swap_bytes': 0,
          'cpu_millis_per_second': 2000, 'tasks': 256, 'temporary_bytes': 96 * spec.MIB,
          'temporary_inodes': 6144}, 'fixed-kernel-budget', 'declaration differs from actual fixed mounts/cgroup')


def sample_span(samples, identity, label, ready, terminal):
    require(0 < len(samples) <= spec.BOUNDS['samples'] and terminal > ready,
            'daemon-resources', 'missing original bounded daemon lifetime samples')
    slack = spec.BOUNDS['sample_endpoint_slack_ms'] * 1_000_000
    require(ready-slack <= moment(samples[0]) <= ready+slack
            and terminal-slack <= moment(samples[-1]) <= terminal+slack,
            'daemon-resources', 'original samples do not cover ready/terminal endpoints')
    gaps, rss, hwm, threads, fds, terminal_unavailable = [], [], [], [], [], 0
    for index, sample in enumerate(samples):
        stat = stat_fields(sample['stat'])
        require(sample['label'] == label and stat['start_ticks'] == identity[2] and stat['pid'] == identity[1]
                and type(sample['fds']) is int and sample['fds'] >= 0,
                'daemon-resources', 'sample belongs to another original process')
        if index:
            gap = moment(sample)-moment(samples[index-1])
            require(0 < gap <= spec.BOUNDS['sample_max_gap_ms']*1_000_000,
                    'daemon-resources', 'original sample gap exceeds fixed measurement qualification')
            gaps.append(gap)
        fields = {key: value.strip() for key, value in (line.split(':', 1) for line in sample['status'].splitlines() if ':' in line)}
        if 'VmRSS' not in fields or 'VmHWM' not in fields:
            require(stat['state'] == 'Z' or fields.get('State', '').startswith('Z'),
                    'daemon-resources', 'live original daemon sample has no RSS/HWM')
            terminal_unavailable += 1
            continue
        require(fields['VmRSS'].endswith(' kB') and fields['VmHWM'].endswith(' kB'),
                'daemon-resources', 'unknown original procfs memory unit')
        resident, high = int(fields['VmRSS'].split()[0])*1024, int(fields['VmHWM'].split()[0])*1024
        count = int(fields['Threads'])
        require(0 < resident <= high and count >= 1, 'daemon-resources', 'invalid original native resource sample')
        rss.append(resident); hwm.append(high); threads.append(count); fds.append(sample['fds'])
    require(rss, 'daemon-resources', 'no measured formal daemon RSS; never substitute zero')
    return {'samples': len(samples), 'rss_samples': len(rss), 'terminal_unavailable_samples': terminal_unavailable,
            'maximum_sample_gap_ns': max(gaps, default=None), 'rss_sampled_max_bytes': max(rss),
            'vmhwm_observed_max_bytes': max(hwm), 'fd_sampled_max': max(fds), 'thread_sampled_max': max(threads)}


def sampler_termination(events, proof, label, samples, ready, terminal, mapping_time, attach_time):
    """A censored procfs read is allowed only at the original kernel exit."""
    guard = 'daemon-resources'
    opened = only([row for row in events if row['event'] == 'daemon_lifetime_handle_opened'
                   and row['label'] == label], guard, 'missing original lifetime handle')
    fields = {key: value.strip() for key, value in
              (line.split(':', 1) for line in opened['fdinfo'].splitlines() if ':' in line)}
    require(opened['source'] == 'owned_pidfd_open_after_original_proc_mapping'
            and opened['pid'] == proof['reported_pid']
            and opened['start_ticks'] == stat_fields(proof['stat'])['start_ticks']
            and opened['boot_id'] == proof['boot_id']
            and type(opened['pidfd']) is int and opened['pidfd'] >= 0
            and fields.get('Pid') == str(proof['reported_pid'])
            and fields.get('NSpid', '').split() == [str(proof['reported_pid'])]
            and type(opened['poll_flags']) is int and opened['poll_flags'] == 0
            and mapping_time <= moment(opened) < attach_time < ready,
            guard, 'lifetime handle was not bound to the live original task')
    stopped = [row for row in events if row['event'] == 'daemon_sampler_proc_unavailable'
               and row['label'] == label]
    require(len(stopped) <= 1, guard, 'duplicate original sampler termination')
    if not stopped:
        return None
    stopped = stopped[0]
    slack = spec.BOUNDS['sample_endpoint_slack_ms'] * 1_000_000
    observed = number(stopped['observed_monotonic_ns'])
    # Linux pidfds report POLLIN (1), with POLLHUP (16) after reaping. No
    # timeout, invalid descriptor or unrelated poll failure proves task exit.
    require(stopped['pid'] == opened['pid'] and stopped['start_ticks'] == opened['start_ticks']
            and stopped['boot_id'] == opened['boot_id'] and stopped['pidfd'] == opened['pidfd']
            and stopped['procfs_identity'] == proof['procfs_identity']
            and stopped['operation'] in ('stat', 'status', 'fd')
            and type(stopped['errno']) is int and stopped['errno'] in (2, 3, 13)
            and type(stopped['poll_flags']) is int and stopped['poll_flags'] in (1, 17)
            and stopped['poll_timeout_ms'] == spec.BOUNDS['sample_interval_ms']
            and type(stopped['samples']) is int and stopped['samples'] == len(samples)
            and max(ready, moment(samples[-1]), terminal-slack) <= observed <= moment(stopped)
            and moment(stopped)-observed <= slack
            and moment(stopped) <= terminal+slack,
            guard, 'unavailable sample is not a bounded, proven original task exit')
    return {'operation': stopped['operation'], 'errno': stopped['errno'],
            'observed_monotonic_ns': stopped['observed_monotonic_ns'],
            'pidfd_poll_flags': stopped['poll_flags']}


def audit(directory, events, binary):
    ready = [row for row in events if row['event'] == 'daemon_ready']
    require(len({row['label'] for row in ready}) == len(ready)
            and len({row['worker_instance'] for row in ready}) == len(ready),
            'worker-identity', 'worker instance or daemon reused')
    result, identities = {}, set()
    for event in ready:
        label = event['label']
        config, proof = read(directory / (label + '.config.json')), read(directory / (label + '.preexec.json'))
        process = only([row for row in events if row['event'] == 'daemon_proof_received' and row['label'] == label],
                       'daemon-identity', 'missing original proc-fd daemon proof')
        identity = (proof['boot_id'], proof['reported_pid'], stat_fields(proof['stat'])['start_ticks'])
        require(identity not in identities and proof['source'] == 'owned_pre_exec_proc_self_fd'
                and proof['binary_sha256'] == binary['sha256'] == process['binary_sha256']
                and proof['exec_argv'][0] == binary['path']
                and proof['reported_pid'] == process['pid']
                and stat_fields(proof['stat'])['start_ticks'] == process['start_ticks'],
                'daemon-identity', 'wrong PID, helper, executable or reused process incarnation')
        identities.add(identity)
        require(proof['cache_entries'] == [], 'cold-cache-empty', 'new daemon inherited a surviving cache')
        for key, value in (('admission', spec.ADMISSION), ('transport', spec.TRANSPORT),
                           ('output', spec.OUTPUT), ('catalogue', spec.RESTORE_ADMISSION), ('restore', spec.RESTORE)):
            equal(config[key], value, 'fixed-budget', key + ' changed')
        require(config['cache']['pages_per_actor'] == spec.CACHE_PAGES
                and config['s3']['timeout_ms'] == spec.DEADLINES['s3_ms']
                and config['worker_instance'] == event['worker_instance'], 'fixed-budget', 'cache/S3/worker input changed')
        require(set(config) <= {'version', 'listen', 'worker_instance', 'cache_directory', 's3', 'admission',
                               'cache', 'transport', 'output', 'catalogue', 'restore', 'credentials', 'resource_envelope'},
                'fixed-budget', 'unplanned owner/group/read-pool configuration')
        samples = lines(directory / (label + '.resources.jsonl'))
        require(0 < len(samples) <= spec.BOUNDS['samples'], 'daemon-resources', 'missing original resource sample')
        spawn = only([row for row in events if row['event'] == 'syscall_observer_spawned' and row['label'] == label],
                     'daemon-syscalls', 'original syscall observer missing')
        mapping = parse(descriptor(directory, spawn['process_mapping']))
        process_mapping(mapping, proof, process, binary)
        require(moment(process) <= moment(mapping) < moment(spawn), 'daemon-proc-mapping',
                'target mapping was not observed between original socket receipt and attach')
        attached = only([row for row in events if row['event'] == 'syscall_observer_attached' and row['label'] == label],
                        'daemon-syscalls', 'original observer never attached')
        stopped = only([row for row in events if row['event'] == 'syscall_observer_reaped' and row['label'] == label],
                       'owned-process-exit', 'syscall observer survived')
        require(spawn['pid'] == stopped['pid'] and stopped['exit_code'] == 0
                and attached['daemon_pid'] == identity[1] and attached['tracer_pid'] > 0
                and moment(attached) < moment(event) < moment(stopped)
                and digest(directory / stopped['file']) == stopped['sha256'],
                'daemon-syscalls', 'original observer identity/termination changed')
        argv = spawn['argv']
        require(argv[:3] == ['sudo', '-n', 'strace'] and argv[argv.index('-s') + 1] == str(spec.BOUNDS['syscall_path_bytes'])
                and 'raw=write,writev,pwrite64' in argv and argv[-2:] == ['-p', str(identity[1])],
                'daemon-syscalls', 'syscall path/buffer/target policy changed')
        syscall_path = directory / stopped['file']
        require(syscall_path.stat().st_size <= spec.BOUNDS['file_bytes'], 'daemon-syscalls', 'syscall byte bound')
        trace_basis = dict(spawn, original_threads=sorted(set(spawn['original_threads']) | set(attached['original_threads'])))
        syscalls = parse_syscalls(syscall_path.read_text(), trace_basis, proof, config['cache_directory'])
        unit = process['unit']
        if unit:
            unit_input = read(directory / (label + '.unit-input.json'))
            require(unit_input['unit'] == unit and config['cache_directory'] == '/run/' + unit.removesuffix('.service'),
                    'owned-unit', 'unit/cache identity changed')
            require('ExecStartPost' not in unit_input['properties'] and
                    (('owned_helper' in proof) is label.endswith('-victim')),
                    'owned-unit', 'unexpected helper command or recovery pressure process')
            mode = 'memory' if label.startswith('oom-') else 'disk'
            deployment(proof, config, mode)
            cleanup = read(directory / (label + '.cleanup.json'))
            require(cleanup['path'] == proof['cgroup_path'], 'owned-process-exit', 'cleaned another cgroup')
            require(cleanup.get('missing_errno') == 2 or (cleanup.get('procs', '').strip() == ''
                    and 'populated 0' in cleanup.get('events', '')), 'owned-process-exit', 'owned cgroup remains populated')
            reaped = only([row for row in events if row['event'] == 'daemon_unit_reaped' and row['label'] == label],
                          'owned-process-exit', 'owned daemon unit not reaped')
            require(reaped['unit'] == unit and reaped['cache_namespace_destroyed'] is True,
                    'cold-cache-empty', 'old mounted cache survived')
            require(not any('failed-cleanup-kill' in path.name for path in directory.glob(label + '-*.command.json')),
                    'owned-process-exit', 'controller cleanup signal replaced original complete unit exit')
            stops = list(directory.glob(label + '-*-stop.command.json'))
            stopped_command, _ = command(directory, only(stops, 'owned-process-exit', 'unit stop command missing').name)
            require(stopped_command['exit_code'] == 0 and not stopped_command['timed_out'],
                    'owned-process-exit', 'owned unit stop failed')
            post = read(directory / (label + '.postexec.json'))
            require(post['source'] == 'owned_systemd_ExecStopPost_kernel_snapshot'
                    and post['cgroup_identity'] == proof['cgroup_identity']
                    and post['cgroup_path'] == proof['cgroup_path'],
                    'owned-unit', 'terminal kernel capture is not original cgroup')
            terminal = moment(post)
        else:
            spawn_daemon = only([row for row in events if row['event'] == 'daemon_spawned' and row['label'] == label],
                                'daemon-identity', 'owned daemon spawn missing')
            ended = only([row for row in events if row['event'] == 'daemon_reaped' and row['label'] == label],
                         'owned-process-exit', 'owned daemon survived')
            require(spawn_daemon['pid_source'] == 'owned_Popen_child' and spawn_daemon['pid'] == ended['pid'] == identity[1]
                    and ended['exit_code'] == -9, 'owned-process-exit', 'original daemon exit identity changed')
            deleted = only([row for row in events if row['event'] == 'cache_deleted' and row['label'] == label],
                           'cold-cache-empty', 'cache deletion missing')
            require(deleted['absent'] is True and deleted['cache'] == config['cache_directory']
                    and moment(ended) <= moment(deleted), 'cold-cache-empty', 'old cache was not deleted after original exit')
            terminal = moment(ended)
        resource_observation = sample_span(samples, identity, label, moment(event), terminal)
        resource_observation['procfs_terminal_observation'] = sampler_termination(
            events, proof, label, samples, moment(event), terminal, moment(mapping), moment(attached))
        result[label] = {'ready': event, 'config': config, 'proof': proof, 'syscalls': syscalls,
                         **resource_observation}
    require(result, 'daemon-identity', 'no actual formal daemon observed')
    return result
