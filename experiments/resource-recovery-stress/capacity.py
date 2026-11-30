"""Current-candidate capacity orchestration and closed-image preservation."""
from __future__ import annotations

import json
import os
from pathlib import Path
import sys
import tempfile
import time

import spec
from evidence import HERE, ROOT, digest, module, owned_command, persist, require, verify_command


def closure_records(path, parse):
    """Select original exit witnesses without loading the multi-GiB S3 history."""
    require(path.stat().st_size <= spec.BOUNDS['capacity_history_bytes'], 'original capacity history byte bound')
    selected, count = [], 0
    with path.open('rb') as stream:
        while raw := stream.readline(spec.BOUNDS['file_bytes'] + 1):
            count += 1
            require(len(raw) <= spec.BOUNDS['file_bytes'] and raw.endswith(b'\n')
                    and count <= spec.BOUNDS['capacity_history_rows'], 'original capacity history line/count bound')
            value = parse(raw)
            if value['event'] in ('worker_started', 'worker_stopped', 'backend_stopped'):
                selected.append(value)
                require(len(selected) <= 7, 'original owned closure witness count changed')
    return selected


def run(args, record, trace):
    require(args.worker is not None, 'original formal capacity worker required')
    profile = 'gib1' if args.profile == 'capacity-gib1-v1' else 'default-quota'
    build = module('recovery_network_build', ROOT / 'experiments/object-network/build.py')
    receipt = build.verify(args.build_record, args.worker)
    require(receipt['source_commit'] == record['commit'], 'capacity release is not the frozen current source')
    record['status'] = 'FAILED'
    record['tools'] = {name: {'path': str(path.resolve()), 'sha256': digest(path)}
                       for name, path in (('worker', args.worker), ('weed', args.weed))}
    private = Path(tempfile.mkdtemp(prefix='scap-r3-capacity-', dir=args.private_root))
    record['private_directory'] = str(private)
    actual = args.evidence.resolve() / 'capacity-actual'
    environment = dict(os.environ, TMPDIR=str(private), PYTHONDONTWRITEBYTECODE='1', PYTHONUTF8='1')
    command = [sys.executable, '-B', HERE / 'capacity_child.py', '--profile', profile,
               '--worker', args.worker.resolve(), '--weed', args.weed.resolve(),
               '--build-record', args.build_record.resolve(), '--evidence', actual]
    trace.emit('capacity_child_requested', profile=profile, command=[str(part) for part in command],
               maximum_seconds=spec.CAPACITY[profile]['run_seconds'])
    result = owned_command(command, args.evidence, 'capacity-original',
                           spec.CAPACITY[profile]['run_seconds'], environment=environment)
    verify_command(result)
    build.verify(args.build_record, args.worker)
    capture = module('recovery_closed_image_helpers', ROOT / 'experiments/object-capacity-audit/capture_closed_image.py')
    summary = capture.parse((actual / 'summary.json').read_bytes())
    original_private = capture.no_symlink_components(Path(summary['private_fixture']))
    require(original_private.is_relative_to(private) and original_private != private,
            'old fixture did not use the explicitly owned private filesystem')
    images = list((original_private / 'compute').rglob('database.sqlite'))
    require(len(images) == 1, 'capacity has no unique closed recovered image')
    source = capture.no_symlink_components(images[0])
    # Closure and every original exit are independently checked again by the
    # separate oracle; capture cannot convert a failed actual into a PASS.
    history = closure_records(actual / 'history.jsonl', capture.parse)
    starts = [row for row in history if row['event'] == 'worker_started']
    stops = [row for row in history if row['event'] == 'worker_stopped']
    require(len(starts) == len(stops) == (3 if profile == 'gib1' else 2), 'owned capacity exits missing')
    for start in starts:
        stopped = [row for row in stops if row['worker'] == start['worker']]
        require(len(stopped) == 1 and stopped[0]['pid'] == start['pid']
                and stopped[0]['spawn_monotonic_ns'] == start['spawn_monotonic_ns']
                and stopped[0]['wait_status'] == -9
                and stopped[0]['kernel_usage']['source'] == 'kernel_wait4_owned_child',
                'do not capture an open or unrelated native image')
    require(any(row['event'] == 'backend_stopped' for row in history), 'backend still owned/running')
    started = time.monotonic_ns()
    before_public = capture.public_inventory(actual)
    image, before, after, copied = capture.copy_closed_files(source, args.evidence.resolve() / 'closed-image')
    require(capture.public_inventory(actual) == before_public, 'capacity evidence changed during read-only copy')
    value = {'schema': 1, 'status': 'CAPTURED_CLOSED_IMAGE', 'profile': profile,
             'source_commit': record['commit'], 'original_path': str(source),
             'image_file': image.relative_to(args.evidence.resolve()).as_posix(),
             'source_before': before, 'source_after': after, 'copied': copied,
             'started_monotonic_ns': str(started), 'finished_monotonic_ns': str(time.monotonic_ns()),
             'original_public_files': before_public, 'source_unchanged': True,
             'private_backend_and_credentials_copied': False, 'copy_is_not_a_second_s3_recovery': True}
    persist(args.evidence / 'capacity-capture.json', value)
    record['capacity'] = {'profile': profile, 'original': 'capacity-actual',
                          'capture': 'capacity-capture.json', 'image': value['image_file']}
    # Keep only the actual public image and original evidence in artifact paths.
    # Private backend material is neither opened by the oracle nor uploaded.
    for path in original_private.glob('worker-*.private.json'):
        path.unlink()
    trace.emit('capacity_original_completed', profile=profile, image=value['image_file'],
               image_sha256=copied['']['sha256'])
