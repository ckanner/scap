"""Bounded original-byte capture and owned command provenance, not an oracle."""
from __future__ import annotations

import hashlib
import importlib.util
import json
import os
from pathlib import Path
import resource
import signal
import stat
import subprocess
import sys
import tarfile
import threading
import time

import spec

ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
EXTERNAL_INPUTS = (
    'experiments/object-network/run.py', 'experiments/object-network/build.py',
    'experiments/object-network/build_evidence.py', 'experiments/object-network/audit_build.py',
    'experiments/object-network/lifecycle_oracle.py', 'experiments/object-network/head5_audit.py',
    'experiments/object-service/build.py', 'experiments/object-capacity/run.py',
    'experiments/object-service/audit_wire.py',
    'experiments/object-capacity-audit/audit_capacity_gib1_v2.py',
    'experiments/object-capacity-audit/capture_closed_image.py',
    'docs/engineering/remaining-capacity-recovery-contract.md',
    '.github/workflows/resource-recovery.yml',
)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def digest(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'),
                      ensure_ascii=False, allow_nan=False).encode()


def persist(path, value):
    path = Path(path)
    raw = encoded(value) + b'\n'
    with path.open('xb') as stream:
        os.chmod(path, 0o600)
        stream.write(raw)
        stream.flush()
        os.fsync(stream.fileno())
    return {'file': path.name, 'bytes': len(raw), 'sha256': sha(raw)}


def append(path, value):
    raw = encoded(value) + b'\n'
    used = Path(path).stat().st_size if Path(path).exists() else 0
    require(used + len(raw) <= spec.BOUNDS['trace_bytes'], 'original trace byte budget')
    with Path(path).open('ab') as stream:
        stream.write(raw)
        stream.flush()
        os.fsync(stream.fileno())


def module(name, path):
    definition = importlib.util.spec_from_file_location(name, path)
    value = importlib.util.module_from_spec(definition)
    sys.modules[name] = value
    definition.loader.exec_module(value)
    return value


def safe_path(path):
    path = Path(path).resolve()
    require(path.is_absolute() and not any(c.isspace() or c in ';$`\\"\'' for c in str(path)),
            'unsafe argv/systemd path')
    return path


def fixture_inputs():
    paths = {path for path in HERE.iterdir() if path.is_file() and path.suffix in ('.py', '.mjs', '.md')}
    paths.update(ROOT / name for name in EXTERNAL_INPUTS)
    require(all(path.is_file() for path in paths), 'incomplete fixture source set')
    return {path.relative_to(ROOT).as_posix(): digest(path) for path in sorted(paths)}


def archive_fixture(evidence, commit):
    inputs = fixture_inputs()
    path = Path(evidence) / 'fixture-source.tar.gz'
    with tarfile.open(path, 'x:gz') as archive:
        for name in inputs:
            archive.add(ROOT / name, arcname=name, recursive=False)
    return {'commit': commit, 'inputs': inputs, 'archive': path.name,
            'archive_sha256': digest(path), 'input_sha256': sha(encoded(inputs))}


class RawStore:
    """The Node recorder uses the same interprocess lock and reservation file."""

    def __init__(self, directory, create=True):
        self.directory = Path(directory)
        if create:
            (self.directory / 'raw').mkdir(mode=0o700)
            with (self.directory / 'raw-budget').open('x') as stream:
                stream.write('0\n')

    def save(self, raw):
        require(len(raw) <= spec.BOUNDS['body_bytes'], 'individual original body bound')
        checksum = sha(raw)
        name = 'raw/' + checksum
        path = self.directory / name
        lock = self.directory / 'raw-lock'
        until = time.monotonic() + 10
        while True:
            try:
                lock.mkdir(mode=0o700)
                break
            except FileExistsError:
                require(time.monotonic() < until, 'raw evidence reservation lock timeout')
                time.sleep(.005)
        try:
            if not path.exists():
                budget = self.directory / 'raw-budget'
                total = int(budget.read_text())
                require(0 <= total <= spec.BOUNDS['raw_bytes'] - len(raw), 'raw evidence byte budget')
                with budget.open('w') as stream:
                    stream.write(str(total + len(raw)) + '\n')
                    stream.flush()
                    os.fsync(stream.fileno())
                with path.open('xb') as stream:
                    os.chmod(path, 0o600)
                    stream.write(raw)
                    stream.flush()
                    os.fsync(stream.fileno())
            info = path.lstat()
            require(stat.S_ISREG(info.st_mode) and info.st_size == len(raw), 'raw object changed')
        finally:
            lock.rmdir()
        return {'file': name, 'bytes': len(raw), 'sha256': checksum}

    def read(self, item):
        require(item['file'] == 'raw/' + item['sha256'], 'raw name/hash mismatch')
        raw = (self.directory / item['file']).read_bytes()
        require(len(raw) == item['bytes'] and sha(raw) == item['sha256'], 'raw source mismatch')
        return raw


class Trace:
    def __init__(self, directory, name):
        self.path = Path(directory) / name
        self.path.touch(mode=0o600, exist_ok=False)
        self.lock = threading.Lock()
        self.serial = 0

    def emit(self, event, **fields):
        with self.lock:
            require(self.serial < spec.BOUNDS['trace_rows'], 'original event count bound')
            self.serial += 1
            value = {'serial': self.serial, 'event': event,
                     'monotonic_ns': str(time.monotonic_ns()), 'wall_ns': str(time.time_ns()), **fields}
            append(self.path, value)
            return value


def owned_command(argv, directory, label, timeout, *, environment=None):
    """Raw stdout/stderr and actual owned wait; no shell or unbounded pipe."""
    directory = Path(directory)
    out, err = directory / f'{label}.stdout', directory / f'{label}.stderr'
    started = time.monotonic_ns()
    limit = spec.BOUNDS['capacity_history_bytes'] if label == 'capacity-original' else spec.BOUNDS['file_bytes']
    overflow = threading.Event()
    failures = []
    controller_error = None
    with out.open('xb') as stdout, err.open('xb') as stderr:
        process = subprocess.Popen([str(part) for part in argv], cwd=ROOT, env=environment,
                                   stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                   start_new_session=True)
        timed_out = False
        def consume(incoming, outgoing, maximum):
            used = 0
            try:
                while chunk := incoming.read(32768):
                    count = min(len(chunk), maximum - used)
                    if count:
                        outgoing.write(chunk[:count]); used += count
                    if count != len(chunk):
                        overflow.set()
            except BaseException as error:
                failures.append(repr(error)); overflow.set()
            finally:
                incoming.close()
        readers = [threading.Thread(target=consume, args=(process.stdout, stdout, limit), daemon=True),
                   threading.Thread(target=consume, args=(process.stderr, stderr, spec.BOUNDS['file_bytes']), daemon=True)]
        for thread in readers:
            thread.start()
        try:
            until = time.monotonic() + timeout
            while process.poll() is None:
                if overflow.is_set() or time.monotonic() >= until:
                    timed_out = time.monotonic() >= until
                    break
                time.sleep(.01)
        except BaseException as error:
            controller_error = error
        finally:
            try:
                if process.poll() is None:
                    # Capacity's unchanged finally block owns its workers and
                    # backend. Give that block a bounded chance to reap them,
                    # including an interruption of this observing controller.
                    try:
                        os.killpg(process.pid, signal.SIGINT)
                    except ProcessLookupError:
                        pass
                    try:
                        process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        try:
                            os.killpg(process.pid, signal.SIGKILL)
                        except ProcessLookupError:
                            pass
                        process.wait(timeout=10)
            except BaseException as error:
                failures.append('owned command cleanup: ' + repr(error))
            for thread in readers:
                thread.join(timeout=10)
                if thread.is_alive():
                    failures.append('owned original output reader did not finish')
        for stream in (stdout, stderr):
            stream.flush()
            os.fsync(stream.fileno())
    value = {'argv': [str(part) for part in argv], 'pid_source': 'owned_Popen_child',
             'pid': process.pid, 'spawn_monotonic_ns': str(started),
             'wait_monotonic_ns': str(time.monotonic_ns()), 'exit_code': process.returncode,
             'timed_out': timed_out, 'output_bound_exceeded': overflow.is_set(),
             'controller_error': repr(controller_error) if controller_error else None,
             'output_capture_errors': failures, 'stdout_maximum_bytes': limit,
             'stdout': {'file': out.name, 'sha256': digest(out), 'bytes': out.stat().st_size},
             'stderr': {'file': err.name, 'sha256': digest(err), 'bytes': err.stat().st_size}}
    persist(directory / f'{label}.command.json', value)
    if controller_error:
        raise controller_error
    return value


def bound_outputs():
    resource.setrlimit(resource.RLIMIT_FSIZE, (spec.BOUNDS['file_bytes'], spec.BOUNDS['file_bytes']))


def verify_command(value):
    require(value['exit_code'] == 0 and not value['timed_out'] and not value.get('output_bound_exceeded')
            and not value.get('output_capture_errors') and not value.get('controller_error'),
            'owned command failed: ' + repr(value['argv']))
    return value
