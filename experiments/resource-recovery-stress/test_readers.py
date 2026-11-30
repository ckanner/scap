"""The actual auditor must load its frozen dependencies in a clean process."""
from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


class IndependentReaderTests(unittest.TestCase):
    def test_capacity_readers_need_no_inherited_pythonpath_or_working_directory(self):
        self.check_readers(False)

    def test_capacity_reader_does_not_accept_a_previously_shadowed_head_module(self):
        self.check_readers(True)

    def check_readers(self, shadow):
        directory = Path(__file__).resolve().parent
        source = """
import json, pathlib, sys, types
directory=pathlib.Path(sys.argv[1])
sys.path.insert(0,str(directory))
if sys.argv[2]=='shadow':
    wrong=types.ModuleType('head5_audit')
    wrong.__file__='/untrusted/head5_audit.py'
    sys.modules['head5_audit']=wrong
import audit_capacity
old, lifecycle=audit_capacity.independent()
print(json.dumps([str(pathlib.Path(m.__file__).resolve())
                  for m in (old,lifecycle,lifecycle.head5_audit)]))
"""
        with tempfile.TemporaryDirectory() as temporary:
            result = subprocess.run(
                [sys.executable, '-I', '-c', source, str(directory),
                 'shadow' if shadow else 'clean'], cwd=temporary,
                check=True, capture_output=True, text=True, timeout=10)
        expected = [directory.parent / name for name in (
            'object-capacity-audit/audit_capacity_gib1_v2.py',
            'object-network/lifecycle_oracle.py',
            'object-network/head5_audit.py')]
        self.assertEqual(json.loads(result.stdout), [str(p) for p in expected])
        self.assertEqual(result.stderr, '')


if __name__ == '__main__':
    unittest.main()
