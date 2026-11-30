use super::*;
use crate::wire::Action;
use serde_json::{json, Value};

fn policy() -> Value {
    json!({"version":1,"creator":"1","close_full":true,
        "capture_every_closed_windows":null,"keep_last_managed_points":2,
        "compact_every_closed_windows":null,"gc":true,"sweep_interval_ms":"1000",
        "owner_policy_digest":null,"activate_after_compaction":false,
        "max_allocated_generations":"20","max_snapshot_attempts":"50",
        "max_activation_attempts":"50","step_timeout_ms":"30000",
        "recovery_timeout_ms":"1800000"})
}

fn reference() -> Value {
    json!({"policy_epoch":"3","intent_serial":"9","intent_hash":"a".repeat(64)})
}

fn accept(action: Value) -> Value {
    json!({"expected_head_serial":"8","policy_epoch":"3","mode":"explicit","action":action})
}

fn snapshot_reference() -> Value {
    json!({"creator":"1","operation":"2","capture_serial":"4","descriptor_hash":"b".repeat(64)})
}

fn configured() -> Value {
    json!({"operation":"maintenance_configure","expected_head_serial":"8",
        "expected_policy_epoch":null,"policy":policy(),"enabled":true,
        "initial_snapshot_limits":{"max_points":4,"max_logical_bytes":"1048576"},
        "adoption":{"kind":"none"}})
}

fn action(value: Value) -> Action {
    serde_json::from_value(value).unwrap()
}

#[test]
fn policy_and_configuration_preserve_decimal_bounds_and_require_explicit_nullable_fields() {
    let mut value = policy();
    let p: Policy = serde_json::from_value(value.clone()).unwrap();
    let native = p.native().unwrap();
    assert_eq!(native.recovery_timeout_ms, 1_800_000);
    value["capture_every_closed_windows"] = json!("18446744073709551615");
    value["compact_every_closed_windows"] = json!("18446744073709551615");
    value["owner_policy_digest"] = json!("c".repeat(64));
    let p: Policy = serde_json::from_value(value).unwrap();
    assert_eq!(
        p.native().unwrap().capture_every_closed_windows,
        Some(u64::MAX)
    );
    for key in [
        "capture_every_closed_windows",
        "compact_every_closed_windows",
        "owner_policy_digest",
    ] {
        let mut missing = policy();
        missing.as_object_mut().unwrap().remove(key);
        assert!(serde_json::from_value::<Policy>(missing).is_err());
    }
    for malformed in [json!(1), json!("01"), json!("18446744073709551616")] {
        let mut bad = policy();
        bad["creator"] = malformed;
        assert!(serde_json::from_value::<Policy>(bad).is_err());
    }
    let mut bad = policy();
    bad["version"] = json!(2);
    assert_eq!(
        serde_json::from_value::<Policy>(bad)
            .unwrap()
            .native()
            .unwrap_err()
            .code,
        "INVALID"
    );
    assert!(action(configured()).validate().is_ok());
    let mut value = configured();
    value["expected_policy_epoch"] = json!("3");
    value["initial_snapshot_limits"] = Value::Null;
    assert!(action(value).validate().is_ok());
    for key in ["expected_policy_epoch", "initial_snapshot_limits"] {
        let mut missing = configured();
        missing.as_object_mut().unwrap().remove(key);
        assert!(serde_json::from_value::<Action>(missing).is_err());
    }
    for (key, malformed) in [
        ("expected_head_serial", json!("0")),
        ("expected_policy_epoch", json!("0")),
        (
            "initial_snapshot_limits",
            json!({"max_points":65,"max_logical_bytes":"1"}),
        ),
    ] {
        let mut bad = configured();
        bad[key] = malformed;
        assert_eq!(action(bad).validate().unwrap_err().code, "INVALID");
    }
    for (kind, key) in [("copy", "plan_serial"), ("sweep", "batch_serial")] {
        let mut value = configured();
        value["adoption"] = json!({"kind":kind,key:"7"});
        assert!(action(value.clone()).validate().is_ok());
        value["adoption"][key] = json!("0");
        assert_eq!(action(value).validate().unwrap_err().code, "INVALID");
    }
    let mut extra = configured();
    extra["policy"]["future"] = json!(true);
    assert!(serde_json::from_value::<Action>(extra).is_err());
}

#[test]
fn all_original_actions_are_typed_and_named_retirement_never_grants_a_capability() {
    for kind in [
        "close_full",
        "capture",
        "compact",
        "gc_page",
        "owner_activate",
    ] {
        let a: Accept = serde_json::from_value(accept(json!({"kind":kind}))).unwrap();
        assert!(a.native().is_ok());
    }
    let release = accept(json!({"kind":"release","reference":snapshot_reference()}));
    assert!(serde_json::from_value::<Accept>(release.clone())
        .unwrap()
        .native()
        .is_ok());
    let mut bad = release;
    bad["action"]["reference"]["capture_serial"] = json!("0");
    assert_eq!(
        serde_json::from_value::<Accept>(bad)
            .unwrap()
            .native()
            .unwrap_err()
            .code,
        "INVALID"
    );
    let direct = accept(json!({"kind":"retire_storage","source":{"kind":"direct"}}));
    assert!(serde_json::from_value::<Accept>(direct)
        .unwrap()
        .native()
        .is_ok());
    for kind in ["delete", "abort"] {
        let source = json!({"kind":"named",
            "creation":{"creator":"1","operation":"2","name_hash":"c".repeat(64),"descriptor_hash":"d".repeat(64)},
            "deletion":{"kind":kind,"principal":"1","operation":"3","expected_name_revision":"1",
                "expected_head_revision":if kind=="delete" {json!("7")} else {Value::Null},
                "nonce":"5","descriptor_hash":"e".repeat(64)}});
        let mut input = accept(json!({"kind":"retire_storage","source":source}));
        let value = serde_json::from_value::<Accept>(input.clone())
            .unwrap()
            .native()
            .unwrap();
        assert!(matches!(
            value.action,
            core::MaintenanceAction::RetireStorage { .. }
        ));
        input["action"]["source"]["deletion"]
            .as_object_mut()
            .unwrap()
            .remove("expected_head_revision");
        assert!(serde_json::from_value::<Accept>(input).is_err());
    }
    let mut bad = accept(json!({"kind":"capture"}));
    bad["expected_head_serial"] = json!("0");
    assert_eq!(
        serde_json::from_value::<Accept>(bad)
            .unwrap()
            .native()
            .unwrap_err()
            .code,
        "INVALID"
    );
    let mut bad = accept(json!({"kind":"close_full"}));
    bad["action"]["root"] = json!("a".repeat(64));
    assert!(serde_json::from_value::<Accept>(bad).is_err());
}

#[test]
fn step_selects_original_route_guard_and_existing_recovery_lane_before_io() {
    for (kind, recovery) in [
        ("close_full", false),
        ("capture", false),
        ("release", false),
        ("compact_copy", true),
        ("compact_promote", false),
        ("gc_discover", true),
        ("gc_dispose", true),
        ("owner_prepare", false),
        ("owner_claim", false),
        ("owner_resume", true),
        ("retire_storage", false),
    ] {
        let guarded = matches!(kind, "owner_claim" | "owner_resume");
        let mut step = json!({"kind":kind});
        if guarded {
            step["expected_worker_instance"] = json!("5");
        }
        let value = json!({"operation":"maintenance_advance","intent":reference(),"step":step});
        let a = action(value.clone());
        assert!(a.validate().is_ok());
        assert_eq!(a.expected_worker(), if guarded { Some(5) } else { None });
        assert_eq!(a.admission(), if recovery { "recovery" } else { "control" });
        assert!(a.priority());
        if guarded {
            let mut bad = value.clone();
            bad["step"]["expected_worker_instance"] = json!("0");
            assert_eq!(action(bad).validate().unwrap_err().code, "INVALID");
        }
        let mut bad = value;
        bad["intent"]["intent_hash"] = json!("A".repeat(64));
        assert_eq!(action(bad).validate().unwrap_err().code, "INVALID");
    }
}

#[test]
fn cancellation_binds_the_full_original_and_pause_has_no_implicit_defaults() {
    for target in [
        json!({"kind":"accepted","intent":reference()}),
        json!({"kind":"admission","input":accept(json!({"kind":"capture"}))}),
    ] {
        let mut value = json!({"operation":"maintenance_cancel","expected_head_serial":"9",
            "target":target,"pause_after":true});
        assert!(action(value.clone()).validate().is_ok());
        value["expected_head_serial"] = json!("0");
        assert_eq!(action(value).validate().unwrap_err().code, "INVALID");
    }
    let a =
        action(json!({"operation":"maintenance_accept","input":accept(json!({"kind":"capture"}))}));
    assert!(a.validate().is_ok());
    for (serial, epoch, valid) in [("9", "3", true), ("0", "3", false), ("9", "0", false)] {
        let value = action(
            json!({"operation":"maintenance_pause","expected_head_serial":serial,"policy_epoch":epoch}),
        );
        assert_eq!(value.validate().is_ok(), valid);
    }
    let mut missing = json!({"operation":"maintenance_cancel","expected_head_serial":"9",
        "target":{"kind":"accepted","intent":reference()},"pause_after":false});
    missing.as_object_mut().unwrap().remove("pause_after");
    assert!(serde_json::from_value::<Action>(missing).is_err());
}

#[test]
fn every_empty_tagged_wire_variant_rejects_extra_fields() {
    assert!(serde_json::from_value::<Adoption>(json!({"kind":"none","serial":"1"})).is_err());
    assert!(
        serde_json::from_value::<Retirement>(json!({"kind":"direct","proof":"forged"})).is_err()
    );
    for kind in [
        "close_full",
        "capture",
        "compact",
        "gc_page",
        "owner_activate",
    ] {
        assert!(serde_json::from_value::<Work>(json!({"kind":kind,"future":true})).is_err());
    }
    for kind in [
        "close_full",
        "capture",
        "release",
        "compact_copy",
        "compact_promote",
        "gc_discover",
        "gc_dispose",
        "owner_prepare",
        "retire_storage",
    ] {
        assert!(serde_json::from_value::<Step>(json!({"kind":kind,"future":true})).is_err());
    }
}

#[test]
fn nested_invalid_policy_and_original_cancel_targets_fail_before_dispatch() {
    let mut invalid = configured();
    invalid["policy"]["creator"] = json!("0");
    assert_eq!(action(invalid).validate().unwrap_err().code, "INVALID");
    let mut invalid = accept(json!({"kind":"capture"}));
    invalid["policy_epoch"] = json!("0");
    let invalid_accept = json!({"operation":"maintenance_accept","input":invalid});
    assert_eq!(
        action(invalid_accept).validate().unwrap_err().code,
        "INVALID"
    );
    let mut invalid_ref = reference();
    invalid_ref["intent_hash"] = json!("A".repeat(64));
    for target in [
        json!({"kind":"accepted","intent":invalid_ref}),
        json!({"kind":"admission","input":invalid}),
    ] {
        let value = json!({"operation":"maintenance_cancel","expected_head_serial":"9",
            "target":target,"pause_after":false});
        assert_eq!(action(value).validate().unwrap_err().code, "INVALID");
    }
}
