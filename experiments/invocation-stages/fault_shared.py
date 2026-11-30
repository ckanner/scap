"""Static original-byte helpers; auditor imports never load an actual runner."""
from contextlib import contextmanager
import sys

import shared
import fault_spec as spec


@contextmanager
def paths():
    previous = sys.path[:]
    sys.path[:0] = [str(shared.ROOT / 'experiments/object-service'), str(shared.ROOT / 'experiments/object-network')]
    try:
        yield
    finally:
        sys.path[:] = previous


with paths():
    wire = shared.module('fault_wire', shared.ROOT / 'experiments/object-service/audit_wire.py')
    with shared.siblings(audit_wire=wire):
        owner = shared.module('fault_owner_reader', shared.ROOT / 'experiments/object-service/owner_oracle.py')
        build_audit = shared.module('fault_build_audit', shared.ROOT / 'experiments/object-network/audit_build.py')
    with shared.siblings(audit_wire=wire, owner_oracle=owner, spec=spec):
        protocol = shared.module('fault_closure', shared.ROOT / 'experiments/group-commit/protocol.py')
    with shared.siblings(audit_wire=wire, owner_oracle=owner, spec=spec, protocol=protocol, audit_build=build_audit):
        original_audit = shared.module('fault_original_audit', shared.ROOT / 'experiments/group-commit/oracle.py')


def runtime():
    with paths(), shared.siblings(spec=spec):
        return shared.module('fault_original_runtime', shared.ROOT / 'experiments/group-commit/run.py')
