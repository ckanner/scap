#!/usr/bin/env python3
"""Emit reproducible H0 evidence. Deliberately has no runtime/S3 credentials."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import model
import spec


def main() -> None:
    root = Path(__file__).resolve().parent
    report = {
        "version": spec.VERSION,
        "scope": spec.SCOPE,
        "baseline": spec.BASELINE,
        "actual": spec.ACTUAL,
        "production_implemented": False,
        "requires_production_parent": "HEAD10 continuous maintenance",
        "maximum_layout": spec.layout(65536).__dict__,
        "maximum_wire_widths_including_frame": spec.wire_size_bounds(),
        "index_io_bounds": spec.IO,
        "intervals": model.interval_soundness(),
        "state_paths": model.state_machine_paths(),
        "negative_controls": model.negative_controls(),
        "latest_barrier_counterexample": model.late_get_counterexample(),
        "source_sha256": {
            path.name: hashlib.sha256(path.read_bytes()).hexdigest()
            for path in sorted(root.glob("*.py"))
        },
    }
    print(json.dumps(report, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
