"""Independent read-only primitives. No runner, SDK, database or recovery imports."""
from __future__ import annotations

import base64
import hashlib
import importlib.util
import json
from pathlib import Path, PurePosixPath
import re
import stat
import struct
import sys
import tarfile

import spec

ROOT = Path(__file__).resolve().parents[2]


class Rejected(ValueError):
    def __init__(self, guard, detail):
        self.guard = guard
        super().__init__(guard + ': ' + detail)


def require(value, guard, detail):
    if not value:
        raise Rejected(guard, detail)


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False, allow_nan=False)


def equal(left, right, guard, detail):
    require(canonical(left) == canonical(right), guard, detail)


def parse(raw):
    def unique(pairs):
        result = {}
        for key, value in pairs:
            require(key not in result, 'original-format', 'duplicate JSON key')
            result[key] = value
        return result
    def nonfinite(value):
        raise Rejected('original-format', 'nonfinite JSON ' + value)
    try:
        return json.loads(raw, object_pairs_hook=unique, parse_constant=nonfinite)
    except (UnicodeError, json.JSONDecodeError) as error:
        raise Rejected('original-format', str(error)) from error


def read(path):
    path = Path(path)
    require(path.is_file() and not path.is_symlink(), 'original-format', 'missing/symlink original ' + path.name)
    require(path.stat().st_size <= spec.BOUNDS['trace_bytes'], 'original-format', 'JSON file exceeds fixed bound')
    return parse(path.read_bytes())


def lines(path, optional=False):
    path = Path(path)
    if not path.exists() and optional:
        return []
    require(path.is_file() and not path.is_symlink(), 'original-format', 'missing original ' + path.name)
    require(path.stat().st_size <= spec.BOUNDS['trace_bytes'], 'original-format', 'JSONL byte bound')
    rows = []
    with path.open('rb') as stream:
        for raw in stream:
            require(raw.endswith(b'\n') and len(rows) < spec.BOUNDS['trace_rows'],
                    'original-format', 'truncated or unbounded original JSONL')
            rows.append(parse(raw))
    return rows


def digest(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def only(values, guard, detail):
    require(len(values) == 1, guard, detail)
    return values[0]


def number(value, zero=False):
    require(isinstance(value, str) and re.fullmatch(r'0|[1-9][0-9]*', value) is not None,
            'original-format', 'not a canonical decimal string')
    result = int(value)
    require((0 if zero else 1) <= result < 2 ** 64, 'original-format', 'outside u64')
    return result


def moment(row):
    return number(row['monotonic_ns'])


def seconds_fields(text):
    return dict(line.split(' ', 1) for line in text.strip().splitlines())


def stat_fields(raw):
    tail = raw.rsplit(')', 1)[1].split()
    return {'pid': int(raw.split(' ', 1)[0]), 'parent': int(tail[1]),
            'start_ticks': int(tail[19]), 'state': tail[0]}


def descriptor(directory, value, *, maximum=None):
    name = value['file']
    parts = PurePosixPath(name)
    require(not parts.is_absolute() and '..' not in parts.parts and bool(parts.parts),
            'original-format', 'unsafe original body path')
    path = Path(directory) / name
    require(path.is_file() and not path.is_symlink(), 'original-format', 'missing original body')
    require(type(value['bytes']) is int and 0 <= value['bytes'] <= (maximum or spec.BOUNDS['body_bytes'])
            and path.stat().st_size == value['bytes'], 'original-format', 'original body length changed')
    body = path.read_bytes()
    require(sha(body) == value['sha256'], 'original-format', 'original body digest changed')
    return body


def inventory(directory, *, exclude=()):
    result = {}
    for path in sorted(Path(directory).rglob('*')):
        name = path.relative_to(directory).as_posix()
        if any(name == part or name.startswith(part + '/') for part in exclude):
            continue
        info = path.lstat()
        require(not stat.S_ISLNK(info.st_mode), 'original-format', 'symlink in original evidence')
        if stat.S_ISREG(info.st_mode):
            result[name] = {'bytes': info.st_size, 'sha256': digest(path)}
        else:
            require(stat.S_ISDIR(info.st_mode), 'original-format', 'special original file')
    return result


def imported(name, path):
    definition = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(definition)
    sys.modules[name] = module
    definition.loader.exec_module(module)
    require(Path(module.__file__).resolve() == Path(path).resolve(), 'frozen-source', 'shadowed independent reader')
    return module


def readers():
    return (imported('recovery_independent_wire', ROOT / 'experiments/object-service/audit_wire.py'),
            imported('recovery_independent_build', ROOT / 'experiments/object-network/audit_build.py'))


def object_frame(body):
    require(body[:8] == b'SCAPOBJ2' and len(body) >= 20, 'original-object', 'original immutable magic')
    meta_size, payload_size = struct.unpack('<IQ', body[8:20])
    require(20 + meta_size + payload_size == len(body), 'original-object', 'original frame lengths')
    meta = parse(body[20:20 + meta_size])
    require(meta['format'] == 2 and set(meta) == {'format', 'scope', 'payload'},
            'original-object', 'original immutable metadata')
    return meta, body[20 + meta_size:]


def head_path(scope):
    return '/scap-test/scap-object/v1/{deployment}/{tenant}/{database}/head'.format(**scope)


def data_prefix(scope):
    return ('/scap-test/scap-object/v1/{deployment}/{tenant}/{database}/inc/{incarnation}'
            '/gen/{generation}/storage/').format(**scope)


def typed_result(statements):
    def scalar(value):
        if type(value) is int:
            return {'integer': str(value)}
        if isinstance(value, bytes):
            return {'blob': {'bytes': len(value), 'sha256': sha(value)}}
        return value
    return {'statements': [{'columns': row['columns'],
                            'rows': [[scalar(value) for value in values] for values in row['rows']],
                            'affectedRows': {'integer': str(row['affected_rows'])},
                            'lastInsertRowid': {'integer': str(row['last_insert_rowid'])}}
                           for row in statements]}


def source_provenance(directory, run):
    equal(read(directory / 'plan.json'), spec.PLAN, 'fixed-budget', 'versioned contract differs')
    preflight = read(directory / 'preflight.json')
    required = (spec.BOUNDS['default_quota_startup_free_bytes'] if run['profile'] == 'capacity-default-quota-v1'
                else spec.BOUNDS['startup_free_bytes'])
    require(preflight['platform'] == 'linux' and preflight['qualified'] is True
            and preflight['statvfs']['required_bytes'] == required
            and preflight['statvfs']['available_bytes'] >= required, 'actual-qualified', 'fixed actual prerequisites missing')
    require(run['profile'] in spec.PLAN['profiles'] and run['status'] not in ('NOT_RUN', 'PREREQUISITES_ONLY_NOT_ACTUAL', 'SYNTHETIC_NOT_ACTUAL'),
            'actual-qualified', 'preflight/synthetic records are not an actual pass')
    require('error' not in run and not run.get('cleanup_errors') and 'cleanup_error' not in run,
            'actual-qualified', 'original run failed or owned cleanup incomplete')
    require(run['aws_standard'] == run['device_cold_cache'] == 'NOT_RUN'
            and run['production_slo_passed'] is False, 'claim-boundary', 'unsupported production claim')
    fixture = run['fixture']
    require(re.fullmatch('[0-9a-f]{40}', run['commit']) is not None
            and fixture['commit'] == run['commit'], 'frozen-source', 'candidate identity differs')
    manifest = fixture['inputs']
    external = ('experiments/object-network/run.py', 'experiments/object-network/build.py',
                'experiments/object-network/build_evidence.py', 'experiments/object-network/audit_build.py',
                'experiments/object-network/lifecycle_oracle.py', 'experiments/object-network/head5_audit.py',
                'experiments/object-service/build.py', 'experiments/object-service/audit_wire.py',
                'experiments/object-capacity/run.py',
                'experiments/object-capacity-audit/audit_capacity_gib1_v2.py',
                'experiments/object-capacity-audit/capture_closed_image.py',
                'docs/engineering/remaining-capacity-recovery-contract.md', '.github/workflows/resource-recovery.yml')
    required_inputs = {path.relative_to(ROOT).as_posix() for path in Path(__file__).resolve().parent.iterdir()
                       if path.is_file() and path.suffix in ('.py', '.mjs', '.md')} | set(external)
    require(set(manifest) == required_inputs, 'frozen-source', 'fixture omitted or added a source/workflow input')
    require(sha(canonical(manifest).encode()) == fixture['input_sha256'], 'frozen-source', 'fixture manifest digest')
    archived = directory / fixture['archive']
    require(digest(archived) == fixture['archive_sha256'], 'frozen-source', 'fixture archive digest')
    with tarfile.open(archived, 'r:gz') as archive:
        members = archive.getmembers()
        require(len(members) == len(manifest) and {item.name for item in members} == set(manifest),
                'frozen-source', 'fixture archive input denominator')
        for member in members:
            require(member.isfile() and not member.issym() and member.size <= spec.BOUNDS['trace_bytes'],
                    'frozen-source', 'invalid archived fixture member')
            require(sha(archive.extractfile(member).read()) == manifest[member.name]
                    and digest(ROOT / member.name) == manifest[member.name], 'frozen-source', 'frozen fixture differs from candidate')
    return {'commit': run['commit'], 'fixture_input_sha256': fixture['input_sha256']}
