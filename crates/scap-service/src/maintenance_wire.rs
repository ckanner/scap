//! Fresh, bounded ADMIN metadata; no native image or payload reads.

use scap_object::format::{Head, Retention, Window, PAGE_SIZE};
use serde_json::{json, Value};

use crate::wire::{self, Decimal};

fn window(value: &Window, retention: &Retention) -> Value {
    json!({"epoch": Decimal(value.epoch), "count": value.count,
        "result_bytes": Decimal(value.result_bytes), "full": value.full(retention)})
}

pub fn status(head: &Head) -> Value {
    let maintenance = head.maintenance.as_ref().map(|value| {
        serde_json::from_slice::<Value>(&scap_object::maintenance::canonical_maintenance(value))
            .expect("validated bounded maintenance projection")
    });
    let managed_count = head
        .maintenance
        .as_ref()
        .map_or(0, |value| value.managed_snapshots.len());
    let windows: Vec<_> = head
        .windows
        .iter()
        .map(|value| window(value, &head.retention))
        .collect();
    let snapshots = head.snapshots.as_deref().unwrap_or(&[]);
    let limits = if head.format >= 9 {
        crate::snapshot_wire::limits(
            head.snapshot_limits
                .as_ref()
                .expect("validated snapshot family"),
        )
    } else {
        Value::Null
    };
    let gross = snapshots
        .iter()
        .try_fold(0_u64, |total, entry| {
            total.checked_add(u64::from(entry.point.page_count) * PAGE_SIZE as u64)
        })
        .expect("validated retained-point count and page bounds");
    json!({"version": 1, "status": wire::status(head), "head_format": head.format,
        "current_window": windows.first().expect("validated HEAD has a current window"),
        "windows": windows,
        "snapshots": {"count": snapshots.len(), "managed_count": managed_count,
            "gross_logical_bytes": Decimal(gross),
            "limits": limits},
        "maintenance": maintenance})
}
