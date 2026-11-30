"""Archive fragments retain originals and cannot claim an incomplete stream."""
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import tarfile
import tempfile
import unittest

from package_evidence import diagnostics, partition, seal


class PackagingTests(unittest.TestCase):
    def test_fragment_order_sizes_and_whole_digest_reconstruct_exact_original(self):
        with tempfile.TemporaryDirectory() as parent:
            root = Path(parent)
            for size in [0, 1, 16, 17, 32, 33]:
                original = bytes(range(size))
                destination = root / str(size)
                value = partition(io.BytesIO(original), destination, chunk_bytes=16, maximum=4)
                rebuilt = b''.join((destination / part['path']).read_bytes() for part in value['chunks'])
                self.assertEqual(rebuilt, original)
                self.assertEqual(value['sha256'], hashlib.sha256(original).hexdigest())
                self.assertTrue(value['complete'])
                self.assertEqual(sum(p['bytes'] for p in value['chunks']), size)
                for part in value['chunks']:
                    self.assertEqual(hashlib.sha256((destination / part['path']).read_bytes()).hexdigest(), part['sha256'])

    def test_interrupted_or_oversized_archive_retains_partial_fragments_as_incomplete(self):
        class Failing(io.BytesIO):
            def read(self, maximum):
                if self.tell() >= 16:
                    raise OSError('injected original read failure')
                return super().read(maximum)

        with tempfile.TemporaryDirectory() as parent:
            for name, stream, error in [('limit', io.BytesIO(b'x' * 33), ValueError),
                                        ('io', Failing(b'x' * 32), OSError)]:
                destination = Path(parent) / name
                with self.assertRaises(error):
                    partition(stream, destination, chunk_bytes=16, maximum=2)
                saved = json.loads((destination / 'manifest.json').read_text())
                self.assertFalse(saved['complete'])
                self.assertEqual(saved['failure'], error.__name__)
                self.assertTrue(saved['chunks'])
            with self.assertRaises(FileExistsError):
                partition(io.BytesIO(b'new'), Path(parent) / 'limit', chunk_bytes=16)

    def test_tar_hardlink_survives_partition_without_payload_duplication(self):
        with tempfile.TemporaryDirectory() as parent:
            root = Path(parent)
            original = root / 'original'
            original.mkdir()
            (original / 'image').write_bytes(bytes(range(256)) * 32)
            os.link(original / 'image', original / 'negative-image')
            packed = io.BytesIO()
            with tarfile.open(fileobj=packed, mode='w:gz') as tar:
                tar.add(original, arcname='evidence')
            destination = root / 'parts'
            result = partition(io.BytesIO(packed.getvalue()), destination, chunk_bytes=16, maximum=64)
            rebuilt = b''.join((destination / p['path']).read_bytes() for p in result['chunks'])
            self.assertEqual(gzip.decompress(rebuilt), gzip.decompress(packed.getvalue()))
            with tarfile.open(fileobj=io.BytesIO(rebuilt), mode='r:gz') as tar:
                members = tar.getmembers()
                self.assertEqual(sum(m.isfile() for m in members), 1)
                self.assertEqual(sum(m.islnk() for m in members), 1)

    def test_small_diagnostics_preserve_exact_failure_bytes_and_list_absent_members(self):
        with tempfile.TemporaryDirectory() as parent:
            source = Path(parent) / 'source'
            source.mkdir()
            failure = b'original failure\n\xff\x00'
            (source / 'original-run.stderr').write_bytes(failure)
            destination = Path(parent) / 'diagnostics'
            result = diagnostics(source, destination)
            self.assertEqual((destination / 'original-run.stderr').read_bytes(), failure)
            self.assertEqual(result[1]['sha256'], hashlib.sha256(failure).hexdigest())
            self.assertEqual(result[0]['status'], 'absent')

    def test_upstream_tar_failure_cannot_turn_a_valid_gzip_prefix_into_complete_originals(self):
        with tempfile.TemporaryDirectory() as parent:
            destination = Path(parent) / 'parts'
            partition(io.BytesIO(b'valid compressed prefix'), destination, chunk_bytes=16)
            failed = seal(destination, 2)
            self.assertFalse(failed['complete'])
            self.assertEqual(failed['failure'], 'ArchiveProducerFailed')
            self.assertFalse(seal(destination, 0)['complete'])
            other = Path(parent) / 'success'
            partition(io.BytesIO(b'complete stream'), other, chunk_bytes=16)
            self.assertTrue(seal(other, 0)['complete'])


if __name__ == '__main__':
    unittest.main()
