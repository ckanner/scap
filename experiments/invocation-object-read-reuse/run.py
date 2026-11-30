#!/usr/bin/env python3
"""Same-binary read-reuse ABBA; cap8 and R1 observation stay on in both arms."""
import argparse
import json
import hashlib
import http.client
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import time

import shared
import spec
import stages

# Both immutable arm bindings exist before any process or monitor starts.
RUNTIMES = shared.runtimes()
common = RUNTIMES[False]


class InvocationBoundaries:
    """The original lifecycle polls and all original deadlines remain intact."""
    def __init__(self, *arguments):
        super().__init__(*arguments)
        self.invocation_gets = self.invocation_bytes = self.invocation_ledger_bytes = 0

    def invocation_diagnostic(self, boundary, until):
        self.check()
        limits = spec.STAGE_BOUNDS
        if self.invocation_gets >= limits['gets']:
            raise ValueError('invocation diagnostic GET budget')
        self.invocation_gets += 1
        row = {'event': 'invocation_response', 'attempt': self.invocation_gets, 'boundary': boundary,
               'request_ns': time.monotonic_ns(), 'request': {'method': 'GET',
               'url': f'http://127.0.0.1:{self.port}/diagnostics/invocation',
               'token_sha256': hashlib.sha256(self.diagnostic_token.encode()).hexdigest()}}
        connection = http.client.HTTPConnection('127.0.0.1', self.port,
            timeout=min(limits['request_seconds'], self.remaining(until)))
        problem = None
        try:
            connection.request('GET', '/diagnostics/invocation',
                               headers={'Authorization': 'Bearer ' + self.diagnostic_token})
            response = connection.getresponse()
            body = response.read(limits['response_bytes'] + 1)
            row.update(status=response.status, response=self.raw.save(body),
                       content_type=response.getheader('Content-Type'))
            self.invocation_bytes += len(body)
            if len(body) > limits['response_bytes'] or self.invocation_bytes > limits['body_bytes']:
                raise ValueError('invocation diagnostic response budget')
            if self.contract.invocation_stages:
                if response.status != 200:
                    raise ValueError('enabled invocation endpoint did not return 200')
                stages.complete(stages.parse(json.loads(body)))
            elif response.status != 404:
                raise ValueError('disabled invocation endpoint did not return 404')
        except (OSError, ValueError, TypeError, http.client.HTTPException) as error:
            problem = error
            row.update(event='invocation_error', error=repr(error))
        finally:
            row['response_ns'] = time.monotonic_ns()
            connection.close()
            encoded = shared.observer.encoded(row)
            if self.invocation_ledger_bytes + len(encoded) > limits['ledger_bytes']:
                raise ValueError('invocation diagnostic ledger budget')
            with (self.directory / 'invocation.jsonl').open('ab') as stream:
                stream.write(encoded)
                stream.flush()
                os.fsync(stream.fileno())
            self.invocation_ledger_bytes += len(encoded)
        if problem is not None:
            raise problem
        self.events.emit('invocation_boundary', boundary=boundary, attempt=row['attempt'],
                         response=row['response'], response_ns=row['response_ns'])

    def quiesce(self, boundary, until):
        if not super().quiesce(boundary, until):
            return False
        self.invocation_diagnostic(boundary, until)
        return True


class DisabledCell(InvocationBoundaries, RUNTIMES[False].Cell):
    pass


class EnabledCell(InvocationBoundaries, RUNTIMES[True].Cell):
    pass


CELLS = {False: DisabledCell, True: EnabledCell}


def run(args):
    for name in ('binary', 'node', 'weed', 'build_record', 'evidence'):
        setattr(args, name, getattr(args, name).resolve())
    common.preflight(args)
    args.evidence.mkdir(parents=True, mode=0o700, exist_ok=False)
    before = common.fixture()
    report = {'status': 'FAILED', 'profile': spec.NAME, 'aws_standard': 'NOT_RUN',
              'production_slo': 'NOT_RUN', 'cells': []}
    matrix_start_ns = time.monotonic_ns()
    until = matrix_start_ns / 1_000_000_000 + spec.DEADLINES['run_seconds']
    try:
        common.build.verify(args.build_record, args.binary)
        (args.evidence / 'build').mkdir()
        receipt = common.build.capture_receipt(args.build_record, args.binary, args.evidence / 'build')
        with tarfile.open(args.evidence / 'fixture-source.tar', 'w') as archive:
            for name in before:
                archive.add(shared.ROOT / name, arcname=name, recursive=False)
        inputs = {'fixture': before, 'fixture_archive_sha256': common.sha(args.evidence / 'fixture-source.tar'),
            'matrix_start_ns': matrix_start_ns,
            'fixture_commit': subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=shared.ROOT, text=True).strip(),
            'build_source_commit': receipt['source_commit'],
            'tools': {name: {'path': str(path), 'sha256': common.sha(path)} for name, path in (
                ('scapd', args.binary), ('node', args.node), ('weed', args.weed),
                ('python', Path(sys.executable).resolve()))}}
        shared.support.save_json(args.evidence / 'inputs.json', inputs)
        shared.support.save_json(args.evidence / 'plan.json', spec.matrix_plan())
        for item in spec.cells():
            observed = {**item, 'status': 'FAILED'}
            report['cells'].append(observed)
            cell = CELLS[item['invocation_object_read_reuse']](args, item, until)
            try:
                cell.setup()
                cell.observe()
                observed['status'] = 'OBSERVED_NOT_AUDITED'
                observed['diagnostic_status'] = cell.diagnostic_status
            finally:
                observed['diagnostic_status'] = cell.diagnostic_status
                observed['cleanup_errors'] = cell.close()
                if observed['cleanup_errors']:
                    raise RuntimeError(observed['cleanup_errors'])
            print(json.dumps(observed), flush=True)
        common.build.verify(args.build_record, args.binary)
        if common.fixture() != before or any(common.sha(value['path']) != value['sha256']
                                             for value in inputs['tools'].values()):
            raise ValueError('frozen source/tool changed during actual run')
        shared.support.save_json(args.evidence / 'fixture-after.json', common.fixture())
        shared.observer.check_filesystem(args.evidence)
        report['status'] = 'OBSERVED_NOT_AUDITED'
    except BaseException as error:
        report['error'] = repr(error)
        raise
    finally:
        report['finished_ns'] = time.monotonic_ns()
        shared.support.save_json(args.evidence / 'result.json', report)
    print(json.dumps(report), flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('binary', 'build-record', 'weed', 'node', 'evidence'):
        parser.add_argument('--' + name, type=Path, required=True)
    run(parser.parse_args())
