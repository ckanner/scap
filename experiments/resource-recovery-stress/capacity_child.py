#!/usr/bin/env python3
"""Unchanged Capacity workload, explicitly injected observational pipe worker.

This is assembly only. The original worker binary, original Capacity methods,
worker counters, resource registration, deadlines and SQL remain unchanged.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
import hashlib
import os
from pathlib import Path
import sys
import time

import spec
from evidence import ROOT, append, module, require

@contextmanager
def original_imports():
    before = list(sys.path)
    sys.path.insert(0, str(ROOT / 'experiments/object-network'))
    try:
        yield
    finally:
        sys.path[:] = before


with original_imports():
    original = module('recovery_original_capacity', ROOT / 'experiments/object-capacity/run.py')


class PipeCapture:
    def __init__(self, directory):
        self.directory = directory
        self.path = directory / 'capacity-pipes.jsonl'
        self.path.touch(mode=0o600, exist_ok=False)
        (directory / 'pipe-raw').mkdir(mode=0o700)
        self.serial = self.total = 0

    def save(self, worker, direction, value):
        # The original TextIO pipe has UTF-8 JSON and LF framing. These bytes
        # are the actual line passed through that pipe, never a re-encoded dict.
        raw = value.encode('utf-8', errors='strict')
        require(raw.endswith(b'\n') and raw.count(b'\n') == 1, 'actual capacity pipe must contain one full JSON line')
        require(len(raw) <= spec.BOUNDS['capacity_pipe_line_bytes'], 'capacity pipe original line bound')
        require(self.total + len(raw) <= spec.BOUNDS['capacity_pipe_total_bytes']
                and self.serial < spec.BOUNDS['capacity_pipe_rows'], 'capacity pipe original total bound')
        self.serial += 1
        self.total += len(raw)
        digest = hashlib.sha256(raw).hexdigest()
        file = f'pipe-raw/{self.serial:06}-{digest}'
        with (self.directory / file).open('xb') as stream:
            os.fchmod(stream.fileno(), 0o600)
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        append(self.path, {'serial': self.serial, 'worker': worker.config['worker'],
                          'pid': worker.process.pid, 'direction': direction,
                          'monotonic_ns': str(time.monotonic_ns()),
                          'wall_ns': str(time.time_ns()),
                          'raw': {'file': file, 'sha256': digest, 'bytes': len(raw)}})


class ReadTee:
    def __init__(self, stream, worker, capture):
        self.stream, self.worker, self.capture = stream, worker, capture

    def readline(self, *args):
        value = self.stream.readline(*args)
        if value:
            self.capture.save(self.worker, 'response', value)
        return value

    def __getattr__(self, name):
        return getattr(self.stream, name)


class WriteTee:
    def __init__(self, stream, worker, capture):
        self.stream, self.worker, self.capture = stream, worker, capture

    def write(self, value):
        self.capture.save(self.worker, 'request', value)
        return self.stream.write(value)

    def __getattr__(self, name):
        return getattr(self.stream, name)


class TeeWorker(original.net.Worker):
    def __init__(self, *args, capture, **kwargs):
        self.capture = capture
        super().__init__(*args, **kwargs)

    def read(self, timeout):
        if not isinstance(self.process.stdout, ReadTee):
            require(self.process.stdout.encoding.lower().replace('-', '') == 'utf8',
                    'capacity original pipe encoding must be UTF-8')
            self.process.stdout = ReadTee(self.process.stdout, self, self.capture)
        return super().read(timeout)

    def begin(self, op, **values):
        if not isinstance(self.process.stdin, WriteTee):
            require(self.process.stdin.encoding.lower().replace('-', '') == 'utf8',
                    'capacity original input pipe encoding must be UTF-8')
            self.process.stdin = WriteTee(self.process.stdin, self, self.capture)
        return super().begin(op, **values)


class ObservedCapacity(original.Capacity):
    def __init__(self, arguments):
        with original_imports():
            super().__init__(arguments)
        self.pipe_capture = PipeCapture(self.evidence)

    def new_worker(self, principal=17):
        # This is the original registration sequence with only the explicitly
        # selected Worker class changed. No global module or method mutation.
        self.worker_serial += 1
        worker = TeeWorker(self.arguments.worker.resolve(),
                          {**self.config, 'worker': self.worker_serial, 'principal': principal,
                           'resource_log': str(self.evidence / f'worker-resources-{self.worker_serial}.jsonl')},
                          self.private, self.worker_serial, self.evidence, capture=self.pipe_capture)
        self.resources.add(f'worker-{self.worker_serial}', worker.identity)
        self.workers.append(worker)
        return worker


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--worker', type=Path, required=True)
    parser.add_argument('--weed', type=Path, required=True)
    parser.add_argument('--evidence', type=Path, required=True)
    parser.add_argument('--profile', choices=('gib1', 'default-quota'), required=True)
    parser.add_argument('--build-record', type=Path, required=True)
    args = parser.parse_args()
    args.diagnostic = False
    require(not sys.flags.optimize and 'LLVM_PROFILE_FILE' not in os.environ, 'actual is separate from unit profiles')
    ObservedCapacity(args).run()
