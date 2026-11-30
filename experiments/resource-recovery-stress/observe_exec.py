#!/usr/bin/env python3
"""Observe the owned process/kernel namespace, then exec the unchanged scapd."""
from __future__ import annotations

import argparse
import array
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import time


def read(path):
    try:
        with open(path, 'rb') as stream:
            value = stream.read(256 * 1024 + 1)
        if len(value) > 256 * 1024:
            raise ValueError('kernel observation bound')
        return {'text': value.decode()}
    except OSError as error:
        return {'errno': error.errno}


def snapshot():
    membership = Path('/proc/self/cgroup').read_text()
    unified = [line[3:] for line in membership.splitlines() if line.startswith('0::')]
    if len(unified) != 1 or not unified[0].startswith('/'):
        raise ValueError('unified kernel cgroup membership required')
    directory = Path('/sys/fs/cgroup') / unified[0].lstrip('/')
    info = directory.stat()
    fields = ('cgroup.type', 'cgroup.procs', 'cgroup.events', 'memory.max', 'memory.swap.max',
              'memory.oom.group', 'memory.events', 'memory.current', 'memory.peak',
              'cpu.max', 'cpu.max.burst', 'cpu.stat', 'pids.max', 'pids.current', 'pids.events')
    return {'monotonic_ns': str(time.monotonic_ns()), 'wall_ns': str(time.time_ns()),
            'reported_pid': os.getpid(), 'stat': Path('/proc/self/stat').read_text(),
            'status': Path('/proc/self/status').read_text(),
            'boot_id': Path('/proc/sys/kernel/random/boot_id').read_text().strip(),
            'cgroup_membership': membership, 'cgroup_path': str(directory),
            'cgroup_identity': {'device': info.st_dev, 'inode': info.st_ino},
            'controls': {field: read(directory / field) for field in fields},
            'mountinfo': Path('/proc/self/mountinfo').read_text(),
            'mount_namespace': os.readlink('/proc/self/ns/mnt'),
            'mount_namespace_inode': os.stat('/proc/self/ns/mnt').st_ino,
            'pid_namespace': os.readlink('/proc/self/ns/pid'),
            'pid_namespace_inode': os.stat('/proc/self/ns/pid').st_ino,
            'procfs_identity': {'device': os.stat('/proc/self').st_dev,
                                'inode': os.stat('/proc/self').st_ino},
            'cwd': os.getcwd(),
            'oom_score_adj': Path('/proc/self/oom_score_adj').read_text(),
            'scheduler': os.sched_getscheduler(0), 'uid': os.getuid(), 'gid': os.getgid()}


def persist(path, value):
    with open(path, 'x') as stream:
        stream.write(json.dumps(value, sort_keys=True) + '\n')
        stream.flush()
        os.fsync(stream.fileno())


def run(args):
    value = snapshot()
    if args.finalize:
        value['source'] = 'owned_systemd_ExecStopPost_kernel_snapshot'
        persist(args.record, value)
        return
    if not args.command or not args.socket or not args.nonce:
        raise ValueError('exact exec argv, private socket and nonce required')
    config = json.loads(Path(args.command[-1]).read_text())
    mounts = {}
    for path in (config['cache_directory'], '/tmp', '/var/tmp', '/usr/tmp', os.getcwd()):
        try:
            info, geometry = os.stat(path), os.statvfs(path)
            mounts[path] = {'device': info.st_dev, 'inode': info.st_ino,
                            'blocks': geometry.f_blocks, 'block_size': geometry.f_frsize,
                            'available_blocks': geometry.f_bavail, 'inodes': geometry.f_files,
                            'available_inodes': geometry.f_favail}
        except OSError as error:
            mounts[path] = {'errno': error.errno}
    with open(args.command[0], 'rb') as stream:
        binary_sha256 = hashlib.file_digest(stream, 'sha256').hexdigest()
    value.update(source='owned_pre_exec_proc_self_fd', nonce=args.nonce,
                 exec_argv=args.command, binary_sha256=binary_sha256, mounts=mounts,
                 cache_entries=sorted(os.listdir(config['cache_directory'])))
    if args.helper_command_file:
        helper_argv = json.loads(Path(args.helper_command_file).read_text())
        if not isinstance(helper_argv, list) or not helper_argv or not all(isinstance(part, str) for part in helper_argv):
            raise ValueError('invalid sole owned helper argv')
        helper = subprocess.Popen(helper_argv, stdin=subprocess.DEVNULL, close_fds=True)
        helper_proc = Path('/proc') / str(helper.pid)
        helper_stat = (helper_proc / 'stat').read_text()
        helper_membership = (helper_proc / 'cgroup').read_text()
        helper_unified = [line[3:] for line in helper_membership.splitlines() if line.startswith('0::')]
        if len(helper_unified) != 1:
            raise ValueError('unique owned helper unified cgroup required')
        helper_group = Path('/sys/fs/cgroup') / helper_unified[0].lstrip('/')
        helper_group_stat = helper_group.stat()
        value['owned_helper'] = {'pid': helper.pid, 'argv': helper_argv,
                                 'stat': helper_stat,
                                 'start_ticks': int(helper_stat.rsplit(')', 1)[1].split()[19]),
                                 'cgroup_membership': helper_membership,
                                 'cgroup_identity': {'device': helper_group_stat.st_dev, 'inode': helper_group_stat.st_ino},
                                 'mount_namespace': os.readlink(helper_proc / 'ns/mnt'),
                                 'mount_namespace_inode': (helper_proc / 'ns/mnt').stat().st_ino,
                                 'source': 'owned_pre_exec_Popen_child_same_unit',
                                 'spawn_monotonic_ns': str(time.monotonic_ns())}
    persist(args.record, value)
    channel = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    channel.settimeout(10)
    channel.connect(args.socket)
    descriptor = os.open('/proc/self', os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        payload = json.dumps({'nonce': args.nonce, 'reported_pid': os.getpid(),
                              'record': args.record}).encode()
        channel.sendmsg([payload], [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array('i', [descriptor]))])
    finally:
        os.close(descriptor)
        channel.close()
    os.execve(args.command[0], args.command, os.environ)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--record', required=True)
    parser.add_argument('--socket')
    parser.add_argument('--nonce')
    parser.add_argument('--finalize', action='store_true')
    parser.add_argument('--helper-command-file')
    parser.add_argument('command', nargs=argparse.REMAINDER)
    arguments = parser.parse_args()
    if arguments.command[:1] == ['--']:
        arguments.command = arguments.command[1:]
    run(arguments)
