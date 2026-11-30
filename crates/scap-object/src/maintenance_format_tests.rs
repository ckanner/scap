use super::*;
use crate::maintenance::tests::{accept, configured, policy};
use crate::maintenance_canonical::{canonical_maintenance, canonical_original, canonical_policy};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Value};

fn strict<T: Serialize + DeserializeOwned>(value: T) {
    let mut encoded = serde_json::to_value(value).unwrap();
    assert!(serde_json::from_value::<T>(encoded.clone()).is_ok());
    encoded["unrecognized_root"] = json!("not-an-authorized-root");
    assert!(serde_json::from_value::<T>(encoded).is_err());
}

#[test]
fn every_empty_tagged_variant_rejects_extra_fields() {
    strict(MaintenanceAdoption::None {});
    for value in [
        MaintenanceAction::CloseFull {},
        MaintenanceAction::Capture {},
        MaintenanceAction::Compact {},
        MaintenanceAction::GcPage {},
        MaintenanceAction::OwnerActivate {},
    ] {
        strict(value);
    }
    strict(RetirementSource::Direct {});
    for value in [
        MaintenanceWork::CloseFull {},
        MaintenanceWork::Capture {},
        MaintenanceWork::Release {},
        MaintenanceWork::Compact {},
        MaintenanceWork::OwnerActivate {},
        MaintenanceWork::RetireStorage {},
    ] {
        strict(value);
    }
    strict(GcPhase::Discover {});
    for value in [
        AdvanceStep::CloseFull {},
        AdvanceStep::Capture {},
        AdvanceStep::Release {},
        AdvanceStep::CompactCopy {},
        AdvanceStep::CompactPromote {},
        AdvanceStep::GcDiscover {},
        AdvanceStep::GcDispose {},
        AdvanceStep::OwnerPrepare {},
        AdvanceStep::RetireStorage {},
    ] {
        strict(value);
    }
}

fn numeric_fixture(value: &mut Value) {
    const U64_FIELDS: &[&str] = &[
        "creator",
        "operation",
        "expected_revision",
        "expected_head_serial",
        "policy_epoch",
        "intent_serial",
        "accepted_revision",
        "nonce",
        "epoch",
        "result_bytes",
        "max_result_bytes",
        "capture_every_closed_windows",
        "compact_every_closed_windows",
        "sweep_interval_ms",
        "max_allocated_generations",
        "max_snapshot_attempts",
        "max_activation_attempts",
        "step_timeout_ms",
        "recovery_timeout_ms",
        "deployment",
        "tenant",
        "database",
        "incarnation",
        "generation",
        "request_epoch",
        "sequence",
        "source_revision",
        "max_logical_bytes",
        "trigger_epoch",
    ];
    if let Value::Object(object) = value {
        for (key, value) in object {
            if U64_FIELDS.contains(&key.as_str()) && value.is_string() {
                *value = json!(value.as_str().unwrap().parse::<u64>().unwrap());
            } else {
                numeric_fixture(value);
            }
        }
    }
}

#[test]
fn canonical_hashes_match_independent_node_fixture_without_losing_u64_bits() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../sdk/node/test/maintenance_vectors.json"
    ))
    .unwrap();
    let mut policy_value = fixture["policy"].clone();
    numeric_fixture(&mut policy_value);
    let policy: MaintenancePolicy = serde_json::from_value(policy_value).unwrap();
    policy.validate().unwrap();
    assert_eq!(
        canonical_policy(&policy),
        fixture["policy_json"].as_str().unwrap().as_bytes()
    );
    assert_eq!(
        policy_digest(&policy),
        fixture["policy_digest"].as_str().unwrap()
    );
    for vector in fixture["vectors"].as_array().unwrap() {
        let mut scope_value = vector["scope"].clone();
        let mut original_value = vector["original"].clone();
        numeric_fixture(&mut scope_value);
        numeric_fixture(&mut original_value);
        let scope = serde_json::from_value(scope_value).unwrap();
        let original: OriginalIntent = serde_json::from_value(original_value).unwrap();
        assert_eq!(
            canonical_original(&original),
            vector["original_json"].as_str().unwrap().as_bytes()
        );
        assert_eq!(
            intent_digest(
                &scope,
                vector["policy_epoch"].as_str().unwrap().parse().unwrap(),
                vector["intent_serial"].as_str().unwrap().parse().unwrap(),
                fixture["policy_digest"].as_str().unwrap(),
                &original
            ),
            vector["intent_digest"].as_str().unwrap()
        );
    }
}

#[test]
fn head10_requires_non_null_slot_and_older_heads_must_omit_it() {
    let (_objects, _database, head) = configured();
    let bytes = crate::format::encode_head(&head).unwrap();
    assert_eq!(
        crate::format::decode_head(&bytes, &head.scope).unwrap(),
        head
    );
    let mut encoded: Value = serde_json::from_slice(&bytes).unwrap();
    encoded["maintenance"] = Value::Null;
    assert!(serde_json::from_value::<Head>(encoded.clone()).is_err());
    encoded.as_object_mut().unwrap().remove("maintenance");
    assert!(
        crate::format::decode_head(&serde_json::to_vec(&encoded).unwrap(), &head.scope).is_err()
    );
    for format in 6..=9 {
        let mut old = head.clone();
        old.format = format;
        assert!(old.validate().is_err());
    }
    let projection: Value =
        serde_json::from_slice(&canonical_maintenance(head.maintenance.as_ref().unwrap())).unwrap();
    assert!(projection["policy_epoch"].is_string());
    assert_eq!(projection["version"], 1);
}

#[test]
fn nullable_maintenance_fields_are_required_not_implicit_defaults() {
    let (_objects, database, head) = configured();
    let slot = serde_json::to_value(head.maintenance.as_ref().unwrap()).unwrap();
    for field in ["pending", "last"] {
        let mut broken = slot.clone();
        broken.as_object_mut().unwrap().remove(field);
        assert!(
            serde_json::from_value::<Maintenance>(broken).is_err(),
            "{field}"
        );
    }
    let encoded_policy = serde_json::to_value(policy()).unwrap();
    for field in [
        "capture_every_closed_windows",
        "compact_every_closed_windows",
        "owner_policy_digest",
    ] {
        let mut broken = encoded_policy.clone();
        broken.as_object_mut().unwrap().remove(field);
        assert!(
            serde_json::from_value::<MaintenancePolicy>(broken).is_err(),
            "{field}"
        );
    }
    let accepted = accept(
        &database,
        MaintenanceAction::Capture {},
        MaintenanceMode::Explicit,
    );
    let mut encoded = serde_json::to_value(
        accepted
            .maintenance
            .as_ref()
            .unwrap()
            .pending
            .as_ref()
            .unwrap(),
    )
    .unwrap();
    encoded["original"]["payload"]
        .as_object_mut()
        .unwrap()
        .remove("trigger_epoch");
    assert!(serde_json::from_value::<MaintenanceIntent>(encoded).is_err());
    let mut cursor = slot["progress"]["gc"].clone();
    cursor.as_object_mut().unwrap().remove("after");
    assert!(serde_json::from_value::<GcCursor>(cursor).is_err());
}

#[test]
fn policy_resource_and_period_bounds_are_persisted_semantics() {
    policy().validate().unwrap();
    for cut in 0..15 {
        let mut broken = policy();
        match cut {
            0 => broken.version = 2,
            1 => broken.creator = 0,
            2 => broken.capture_every_closed_windows = Some(0),
            3 => {
                broken.capture_every_closed_windows = Some(1);
                broken.keep_last_managed_points = 0;
            }
            4 => broken.keep_last_managed_points = MAX_SNAPSHOT_POINTS + 1,
            5 => broken.compact_every_closed_windows = Some(0),
            6 => {
                broken.gc = true;
                broken.sweep_interval_ms = 0;
            }
            7 => broken.owner_policy_digest = Some("bad".into()),
            8 => {
                broken.owner_policy_digest = None;
                broken.activate_after_compaction = true;
            }
            9 => broken.max_allocated_generations = 0,
            10 => broken.step_timeout_ms = 0,
            11 => broken.step_timeout_ms = MAX_MAINTENANCE_STEP_MS + 1,
            12 => broken.recovery_timeout_ms = 0,
            13 => broken.recovery_timeout_ms = MAX_MAINTENANCE_RECOVERY_MS + 1,
            _ => broken.creator = 0,
        }
        assert!(broken.validate().is_err(), "cut {cut}");
    }
    assert!(matches!(
        bounded(&"x".repeat(MAX_MAINTENANCE_BYTES), MAX_MAINTENANCE_BYTES),
        Err(FormatError::Limit)
    ));
}

#[test]
fn static_progress_and_slot_hash_tampering_fail_closed() {
    let (_objects, _database, head) = configured();
    for cut in 0..12 {
        let mut broken = head.clone();
        let serial = broken.head_serial;
        let maintenance = broken.maintenance.as_mut().unwrap();
        match cut {
            0 => maintenance.version = 2,
            1 => maintenance.policy_epoch = 0,
            2 => maintenance.policy_epoch = serial + 1,
            3 => maintenance.policy_digest = "a".repeat(64),
            4 => maintenance.issued_through = serial + 1,
            5 => maintenance.progress.closed_through_epoch = 1,
            6 => maintenance.progress.captured_through_epoch = 2,
            7 => maintenance.progress.compacted_through_epoch = 1,
            8 => {
                maintenance.progress.snapshot_attempts =
                    maintenance.policy.max_snapshot_attempts + 1
            }
            9 => {
                maintenance.progress.activation_attempts =
                    maintenance.policy.max_activation_attempts + 1
            }
            10 => maintenance.progress.gc.round = 0,
            _ => maintenance.progress.gc.through_generation = 0,
        }
        assert!(broken.validate().is_err(), "cut {cut}");
    }
}

#[test]
fn maximum_managed_set_still_fits_head_and_reserves_two_serials_per_point() {
    let (_objects, _database, mut head) = configured();
    head.head_serial = 1000;
    let mut snapshots = Vec::new();
    for index in 0..MAX_SNAPSHOT_POINTS {
        snapshots.push(crate::format::SnapshotEntry {
            reference: crate::format::SnapshotRef {
                creator: 7,
                operation: 100 + index as u64,
                capture_serial: 4 + index as u64,
                descriptor_hash: "a".repeat(64),
            },
            label: format!("point-{index}"),
            point: crate::format::SnapshotPoint {
                data_root: head.data_root.clone(),
                page_count: 0,
                sequence: 0,
                source_revision: head.revision,
            },
        });
    }
    head.maintenance.as_mut().unwrap().managed_snapshots = snapshots
        .iter()
        .map(|entry| entry.reference.clone())
        .collect();
    head.snapshots = Some(snapshots);
    head.validate().unwrap();
    assert!(crate::format::encode_head(&head).unwrap().len() < crate::format::MAX_HEAD_BYTES);
    assert!(
        serde_json::to_vec(head.maintenance.as_ref().unwrap())
            .unwrap()
            .len()
            < MAX_MAINTENANCE_BYTES
    );
    head.head_serial = u64::MAX - (2 * MAX_SNAPSHOT_POINTS as u64 + 3);
    assert!(room(&head));
    head.head_serial += 1;
    assert!(!room(&head));
    head.format = 9;
    assert!(room(&head));
}
