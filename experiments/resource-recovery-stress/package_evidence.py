"""Lossless bounded archive transport; never reinterpret actual evidence."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import shutil
import sys

CHUNK_BYTES = 256 * (1 << 20)
MAX_CHUNKS = 64
COPY_BYTES = 1 << 20
DIAGNOSTIC_BYTES = 4 << 20


def partition(source, destination: Path, chunk_bytes=CHUNK_BYTES, maximum=MAX_CHUNKS):
    if not 1 <= chunk_bytes <= CHUNK_BYTES or not 1 <= maximum <= MAX_CHUNKS:
        raise ValueError('invalid archive partition bound')
    destination.mkdir(parents=True, exist_ok=False)
    complete = False
    chunks = []
    whole = hashlib.sha256()
    total = 0
    handle = None
    current = None
    failure = None
    try:
        while True:
            remaining = chunk_bytes if current is None else chunk_bytes - current['bytes']
            block = source.read(min(COPY_BYTES, remaining))
            if not block:
                complete = True
                break
            if current is None:
                if len(chunks) == maximum:
                    raise ValueError('archive exceeds the fixed complete-transfer bound')
                directory = f'chunk-{len(chunks):03}'
                (destination / directory).mkdir()
                path = f'{directory}/scap-recovery-evidence.tar.gz.part'
                handle = (destination / path).open('xb')
                current = {'path': path, 'bytes': 0, 'sha256': ''}
                chunks.append(current)
                digest = hashlib.sha256()
            handle.write(block)
            digest.update(block)
            whole.update(block)
            current['bytes'] += len(block)
            total += len(block)
            current['sha256'] = digest.hexdigest()
            if current['bytes'] == chunk_bytes:
                handle.close()
                handle = None
                current = None
    except BaseException as error:
        failure = type(error).__name__
        raise
    finally:
        if handle is not None:
            handle.close()
        manifest = {'version': 1, 'complete': complete, 'failure': failure,
                    'archive': 'scap-recovery-evidence.tar.gz', 'bytes': total,
                    'sha256': whole.hexdigest(), 'chunk_bytes': chunk_bytes,
                    'max_chunks': maximum, 'chunks': chunks}
        (destination / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
    return manifest


def seal(destination: Path, producer_exit: int):
    """EOF alone cannot certify that the upstream tar/gzip producer succeeded."""
    path = destination / 'manifest.json'
    manifest = json.loads(path.read_text())
    manifest['producer_exit'] = producer_exit
    if producer_exit != 0:
        manifest['complete'] = False
        manifest['failure'] = manifest['failure'] or 'ArchiveProducerFailed'
    path.write_text(json.dumps(manifest, indent=2) + '\n')
    return manifest


def diagnostics(source: Path, destination: Path):
    destination.mkdir(parents=True, exist_ok=False)
    selected = ['original-run.stdout', 'original-run.stderr', 'independent-controls.json',
                'preflight/preflight.json', 'preflight/run.json', 'preflight/plan.json',
                'run/run.json', 'run/preflight.json', 'run/plan.json',
                'run/capacity-original.stdout', 'run/capacity-original.stderr',
                'run/capacity-original.command.json', 'build/build.json']
    files = []
    for name in selected:
        path = source / name
        if not path.is_file():
            files.append({'path': name, 'status': 'absent'})
            continue
        size = path.stat().st_size
        if size > DIAGNOSTIC_BYTES:
            files.append({'path': name, 'status': 'original-in-archive', 'bytes': size})
            continue
        target = destination / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, target)
        with target.open('rb') as original:
            checksum = hashlib.file_digest(original, 'sha256').hexdigest()
        files.append({'path': name, 'status': 'copied', 'bytes': size,
                      'sha256': checksum})
    (destination / 'diagnostics.json').write_text(json.dumps(files, indent=2) + '\n')
    return files


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    split = commands.add_parser('partition')
    split.add_argument('destination', type=Path)
    finish = commands.add_parser('seal')
    finish.add_argument('destination', type=Path)
    finish.add_argument('producer_exit', type=int)
    small = commands.add_parser('diagnostics')
    small.add_argument('source', type=Path)
    small.add_argument('destination', type=Path)
    args = parser.parse_args()
    if args.command == 'partition':
        print(json.dumps(partition(sys.stdin.buffer, args.destination)))
    elif args.command == 'seal':
        print(json.dumps(seal(args.destination, args.producer_exit)))
    else:
        print(json.dumps(diagnostics(args.source, args.destination)))
