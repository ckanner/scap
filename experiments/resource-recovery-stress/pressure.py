#!/usr/bin/env python3
"""One bounded environmental fault in the daemon's owned unit; never a database."""
from __future__ import annotations

import argparse
import errno
import json
import os
from pathlib import Path
import sys
import time


MIB = 1 << 20


def append(path, event, **fields):
    with Path(path).open('a') as stream:
        stream.write(json.dumps({'event': event, 'monotonic_ns': str(time.monotonic_ns()),
                                'pid': os.getpid(), **fields}, sort_keys=True) + '\n')
        stream.flush()
        os.fsync(stream.fileno())


def wait_file(path, until):
    while not Path(path).is_file():
        if time.monotonic() >= until:
            raise TimeoutError('fixed owned pressure trigger deadline')
        time.sleep(.01)
    return json.loads(Path(path).read_text())


def space(path):
    value = os.statvfs(path)
    return {'block_size': value.f_frsize, 'blocks': value.f_blocks,
            'available_blocks': value.f_bavail, 'inodes': value.f_files,
            'available_inodes': value.f_favail, 'device': os.stat(path).st_dev}


def fill_mount(descriptor, maximum, cache):
    """Fill within the fixed bound, then require an actual full-mount error.

    A completely empty 64 MiB cache can accept exactly the 64 MiB filler.
    Only after statvfs proves zero available blocks may one extra page be
    *attempted*. It must fail with ENOSPC; success is an invalid experiment,
    never permission to continue allocating beyond the fixed bound.
    """
    allocated = 0
    failed_errno = None
    for step in (65536, 4096):
        while allocated + step <= maximum:
            try:
                os.posix_fallocate(descriptor, allocated, step)
                allocated += step
            except OSError as error:
                if error.errno != errno.ENOSPC:
                    raise
                failed_errno = error.errno
                break
    after = space(cache)
    if after['available_blocks'] != 0:
        raise RuntimeError('private mount still has available blocks at filler stop')
    probe = None
    if failed_errno is None:
        if allocated != maximum:
            raise RuntimeError('fixed owned filler stopped without its bound or ENOSPC')
        try:
            os.posix_fallocate(descriptor, allocated, 4096)
        except OSError as error:
            if error.errno != errno.ENOSPC:
                raise
            failed_errno = error.errno
            probe = {'offset': allocated, 'bytes': 4096, 'errno': error.errno}
        else:
            raise RuntimeError('full-mount failure-only probe unexpectedly allocated beyond bound')
        after = space(cache)
        if after['available_blocks'] != 0:
            raise RuntimeError('private mount changed during its failure-only probe')
    return allocated, failed_errno, after, probe


def run(args):
    root = Path(args.private)
    until = time.monotonic() + 120
    membership = Path('/proc/self/cgroup').read_text()
    unified = [line[3:] for line in membership.splitlines() if line.startswith('0::')]
    if len(unified) != 1:
        raise ValueError('original owned unified cgroup required')
    group = Path('/sys/fs/cgroup') / unified[0].lstrip('/')
    append(args.record, 'pressure_ready', mode=args.mode,
           stat=Path('/proc/self/stat').read_text(),
           argv=sys.argv, parent_pid=os.getppid(),
           cmdline=Path('/proc/self/cmdline').read_bytes().removesuffix(b'\0').decode().split('\0'),
           cgroup=membership, cgroup_procs=(group / 'cgroup.procs').read_text(),
           cgroup_identity={'device': group.stat().st_dev, 'inode': group.stat().st_ino},
           mount_namespace=os.readlink('/proc/self/ns/mnt'),
           mount_namespace_inode=os.stat('/proc/self/ns/mnt').st_ino,
           oom_score_adj=Path('/proc/self/oom_score_adj').read_text(),
           scheduler=os.sched_getscheduler(0), maximum_bytes=args.maximum)
    trigger = wait_file(root / 'pressure-trigger.json', until)
    if trigger != {'case': args.case, 'nonce': args.nonce}:
        raise ValueError('owned pressure trigger identity')
    append(args.record, 'pressure_triggered', case=args.case, nonce=args.nonce)
    if args.mode == 'memory':
        held = []
        allocated = 0
        while allocated < args.maximum:
            chunk = bytearray(min(MIB, args.maximum - allocated))
            for offset in range(0, len(chunk), 4096):
                chunk[offset] = 1
            held.append(chunk)
            allocated += len(chunk)
        append(args.record, 'pressure_finished_without_oom', allocated=allocated)
        raise RuntimeError('actual group OOM did not occur within the fixed pressure bound')
    before = space(args.cache)
    target = Path(args.cache) / 'owned-pressure-fill'
    descriptor = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC, 0o600)
    try:
        allocated, failed_errno, after, probe = fill_mount(descriptor, args.maximum, args.cache)
        append(args.record, 'private_mount_full', errno=failed_errno, allocated_bytes=allocated,
               before=before, after=after, target=str(target), bound_probe=probe)
        release = wait_file(root / 'pressure-release.json', until)
        if release != {'case': args.case, 'nonce': args.nonce}:
            raise ValueError('owned filler release identity')
    finally:
        os.close(descriptor)
        target.unlink()
        append(args.record, 'private_filler_removed', space=space(args.cache))


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--mode', choices=('memory', 'disk'), required=True)
    parser.add_argument('--private', required=True)
    parser.add_argument('--cache', required=True)
    parser.add_argument('--record', required=True)
    parser.add_argument('--case', required=True)
    parser.add_argument('--nonce', required=True)
    parser.add_argument('--maximum', type=int, required=True)
    arguments = parser.parse_args()
    required = 512 * MIB if arguments.mode == 'memory' else 64 * MIB
    if arguments.maximum != required:
        raise ValueError('pressure amount differs from frozen contract')
    run(arguments)
