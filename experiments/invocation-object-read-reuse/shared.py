"""Initialize fixed arm bindings before processes start; auditors load no runner."""
from contextlib import contextmanager
from copy import deepcopy
import importlib.util
from pathlib import Path
import sys
from types import MappingProxyType, ModuleType

import spec

ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
_ABSENT = object()


@contextmanager
def siblings(**bindings):
    previous = {name: sys.modules.get(name, _ABSENT) for name in bindings}
    sys.modules.update(bindings)
    try:
        yield
    finally:
        for name, value in previous.items():
            if value is _ABSENT:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = value


def module(name, path):
    name = 'invocation_read_reuse_' + name
    if name in sys.modules:
        value = sys.modules[name]
        if Path(value.__file__).resolve() != Path(path).resolve():
            raise ValueError('static module name reused for different source')
        return value
    definition = importlib.util.spec_from_file_location(name, path)
    value = importlib.util.module_from_spec(definition)
    sys.modules[name] = value
    try:
        definition.loader.exec_module(value)
    except BaseException:
        sys.modules.pop(name, None)
        raise
    return value


DEPENDENCIES = (
    '.github/workflows/next-runtime.yml',
    'docs/architecture/invocation-stage-observation.md',
    'docs/architecture/invocation-object-read-reuse.md',
    'docs/architecture/admission-lifecycle-diagnostics.md',
    'experiments/object-load/spec.py', 'experiments/object-load/support.py',
    'experiments/object-load/resources.py', 'experiments/object-load/launcher.py',
    'experiments/object-overload/schedule.mjs', 'experiments/object-network/run.py',
    'experiments/object-network/build_evidence.py', 'experiments/object-service/build.py',
    'experiments/object-service/audit_wire.py', 'experiments/object-network/head5_audit.py')


def fixture_files():
    directories = (HERE, ROOT / 'experiments/invocation-stages',
                   ROOT / 'experiments/equal-seed-load',
                   ROOT / 'experiments/group-commit-load', ROOT / 'experiments/group-commit',
                   ROOT / 'experiments/object-service', ROOT / 'experiments/object-network')
    return sorted({*(path for directory in directories for path in directory.iterdir()
                     if path.is_file() and path.suffix in ('.py', '.mjs', '.md')),
                   *(ROOT / name for name in DEPENDENCIES)})


with siblings(spec=spec):
    support = module('raw_observer', ROOT / 'experiments/object-load/support.py')
    resources = module('owned_observer', ROOT / 'experiments/object-load/resources.py')
    lifecycle = module('lifecycle', ROOT / 'experiments/equal-seed-load/lifecycle.py')
with siblings(spec=spec, shared=sys.modules[__name__]):
    observer = module('observer', ROOT / 'experiments/equal-seed-load/observer.py')
diagnostics = module('http_diagnostics', ROOT / 'experiments/group-commit-load/diagnostics.py')


def observers():
    return support, resources


def _spec_binding(enabled):
    value = ModuleType(f'invocation_read_reuse_arm_{enabled}_spec')
    value.__dict__.update({name: item for name, item in vars(spec).items() if not name.startswith('_')})
    value.CONTRACTS = {rate: spec.CONTRACTS[rate, enabled] for rate in spec.RATES}
    value.SHORT = value.CONTRACTS[12]
    for name in ('BOUNDS', 'DEADLINES', 'PROCESS_LIMITS', 'PROFILE'):
        setattr(value, name, deepcopy(getattr(spec, name)))
    return value


def _shared_binding(enabled, original):
    value = ModuleType(f'invocation_read_reuse_arm_{enabled}_shared')
    for name in ('ROOT', 'HERE', 'module', 'fixture_files', 'observers', 'support', 'resources'):
        setattr(value, name, globals()[name])
    value.reader = lambda: original
    return value


_specs = {enabled: _spec_binding(enabled) for enabled in spec.ARMS}
_readers, _shared, _auditors = {}, {}, {}
for _enabled in spec.ARMS:
    with siblings(spec=_specs[_enabled], shared=sys.modules[__name__], diagnostics=diagnostics):
        _readers[_enabled] = module(f'{_enabled}_byte_reader', ROOT / 'experiments/group-commit-load/oracle.py')
    _shared[_enabled] = _shared_binding(_enabled, _readers[_enabled])
    with siblings(spec=_specs[_enabled], shared=_shared[_enabled], lifecycle=lifecycle):
        _auditors[_enabled] = module(f'{_enabled}_auditor', ROOT / 'experiments/equal-seed-load/oracle.py')


def reader(enabled):
    return _readers[spec.arm(enabled)]


def auditor(enabled):
    return _auditors[spec.arm(enabled)]


_runtimes = None


def runtimes():
    global _runtimes
    if _runtimes is None:
        result = {}
        for enabled in spec.ARMS:
            with siblings(spec=_specs[enabled], shared=_shared[enabled],
                          lifecycle=lifecycle, observer=observer):
                result[enabled] = module(f'{enabled}_runner', ROOT / 'experiments/equal-seed-load/run.py')
        _runtimes = MappingProxyType(result)
    return _runtimes
