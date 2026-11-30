"""Evidence-bound counterfactual context; never an alternate actual-PASS entry."""
from __future__ import annotations

import copy
from pathlib import Path

from audit_common import digest, inventory, read, require

_CREATED_AFTER_FULL_AUDIT = object()


class Context:
    def __init__(self, token, directory, report):
        require(token is _CREATED_AFTER_FULL_AUDIT, 'counterfactual-context', 'context requires a completed full original audit')
        self.directory = Path(directory).resolve()
        self.report = copy.deepcopy(report)
        self.original = inventory(self.directory)
        self.native = None
        run = read(self.directory / 'run.json')
        self.commit = run['commit']
        self.profile = run['profile']
        if 'capacity' in run:
            self.image = self.directory / run['capacity']['image']
            self.native = copy.deepcopy(report['observations']['native'])
            self.image_signature = self.signature(self.image)

    @staticmethod
    def signature(path):
        value = path.stat()
        return value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns

    def native_result(self, path, profile):
        require(self.native is not None and self.profile == 'capacity-' + ('gib1' if profile == 'gib1' else 'default-quota') + '-v1'
                and self.signature(path) == self.image_signature and path.samefile(self.image),
                'counterfactual-context', 'counterfactual image is not the original fully audited inode')
        return copy.deepcopy(self.native)

    def inventory_without_rescanning_image(self, directory):
        run = read(Path(directory) / 'run.json')
        require(run['commit'] == self.commit and run['profile'] == self.profile,
                'counterfactual-context', 'counterfactual source/profile differs from full original baseline')
        if self.native is None:
            return inventory(directory)
        image_path = run['capacity']['image']
        self.native_result(Path(directory) / image_path, run['capacity']['profile'])
        values = inventory(directory, exclude=('closed-image',))
        for name, descriptor in self.original.items():
            if name.startswith('closed-image/'):
                candidate = Path(directory) / name
                require(candidate.samefile(self.directory / name), 'counterfactual-context', 'counterfactual native sidecar replaced')
                values[name] = descriptor
        return values

    def verify_originals(self):
        # Includes a fresh byte hash of the entire 10 GiB image once after all
        # directed counterexamples, plus every original source/PID/raw file.
        require(inventory(self.directory) == self.original, 'original-unchanged', 'counterfactuals changed original evidence/image')


def establish(directory):
    import oracle
    report = oracle.audit(directory)
    return Context(_CREATED_AFTER_FULL_AUDIT, directory, report)
