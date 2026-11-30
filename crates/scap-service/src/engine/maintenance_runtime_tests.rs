use super::*;
use serde_json::json;

fn command(value: Value) -> Action {
    let action: Action = serde_json::from_value(value).unwrap();
    action.validate().unwrap();
    action
}

fn send(engine: &mut Engine, value: Value) -> Value {
    invoke(engine, command(value))
}

fn metadata(engine: &mut Engine) -> Value {
    invoke(engine, Action::MaintenanceStatus {})
}

fn policy() -> Value {
    json!({"version":1,"creator":"3","close_full":true,
        "capture_every_closed_windows":null,"keep_last_managed_points":2,
        "compact_every_closed_windows":null,"gc":true,"sweep_interval_ms":"1000",
        "owner_policy_digest":"b".repeat(64),"activate_after_compaction":true,
        "max_allocated_generations":"20","max_snapshot_attempts":"50",
        "max_activation_attempts":"50","step_timeout_ms":"30000",
        "recovery_timeout_ms":"1800000"})
}

fn configure(engine: &mut Engine) -> Value {
    let before = metadata(engine);
    send(
        engine,
        json!({"operation":"maintenance_configure",
        "expected_head_serial":before["status"]["head_serial"],
        "expected_policy_epoch":before["maintenance"]["policy_epoch"],
        "policy":policy(),"enabled":true,
        "initial_snapshot_limits":if before["head_format"].as_u64().unwrap() < 9 {
            json!({"max_points":4,"max_logical_bytes":"1048576"})
        } else {Value::Null},"adoption":{"kind":"none"}}),
    )
}

fn admission(before: &Value, action: Value) -> Value {
    json!({"expected_head_serial":before["status"]["head_serial"],
        "policy_epoch":before["maintenance"]["policy_epoch"],"mode":"explicit","action":action})
}

fn accept(engine: &mut Engine, action: Value) -> Value {
    let before = metadata(engine);
    send(
        engine,
        json!({"operation":"maintenance_accept","input":admission(&before,action)}),
    )
}

fn advance_action(pending: &Value, step: Value) -> Action {
    command(json!({"operation":"maintenance_advance",
        "intent":pending["maintenance"]["pending"]["reference"],"step":step}))
}

fn advance(engine: &mut Engine, pending: &Value, step: &str) -> Value {
    invoke(engine, advance_action(pending, json!({"kind":step})))
}

#[test]
fn maintenance_short_steps_preserve_the_original_sql_image_and_exact_snapshot_refs() {
    let (_directory, memory, mut engine) = fixture(4, 10000);
    active(&mut engine);
    invoke(&mut engine, action(1, "CREATE TABLE managed(v INTEGER)"));
    invoke(&mut engine, action(2, "INSERT INTO managed VALUES(42)"));
    let before = metadata(&mut engine);
    memory.calls.lock().unwrap().clear();
    let configured = configure(&mut engine);
    assert_eq!(configured["head_format"], 10);
    assert_eq!(
        configured["status"]["revision"],
        before["status"]["revision"]
    );
    assert_eq!(configured["current_window"], before["current_window"]);
    assert!(engine.cache.values().all(|entry| entry.session.is_some()));
    assert!(memory
        .calls
        .lock()
        .unwrap()
        .iter()
        .all(|call| call.ends_with("/head")));
    let pending = accept(&mut engine, json!({"kind":"capture"}));
    let captured = advance(&mut engine, &pending, "capture");
    assert_eq!(captured["snapshots"]["count"], 1);
    assert_eq!(captured["snapshots"]["managed_count"], 1);
    let reference = captured["maintenance"]["managed_snapshots"][0].clone();
    let pending = accept(&mut engine, json!({"kind":"release","reference":reference}));
    let released = advance(&mut engine, &pending, "release");
    assert_eq!(released["snapshots"]["count"], 0);
    assert_eq!(released["snapshots"]["managed_count"], 0);
    let pending = accept(&mut engine, json!({"kind":"close_full"}));
    let closed = advance(&mut engine, &pending, "close_full");
    assert_eq!(closed["current_window"]["epoch"], "2");
    assert_eq!(
        closed["maintenance"]["progress"]["closed_through_epoch"],
        "1"
    );
    assert_eq!(closed["windows"][1], before["current_window"]);
    let updated = configure(&mut engine);
    assert_eq!(updated["maintenance"]["policy_epoch"], "2");
    assert!(engine.cache.values().all(|entry| entry.session.is_some()));
    let answer = invoke(
        &mut engine,
        Action::Query {
            statements: statements("SELECT v FROM managed"),
        },
    );
    assert_eq!(result(&answer).statements[0].rows.len(), 1);
}

#[test]
fn compact_owner_and_gc_steps_share_the_existing_recovery_permit_and_keep_real_sessions() {
    let (_directory, memory, mut engine) = fixture(4, 10000);
    active(&mut engine);
    invoke(&mut engine, action(1, "CREATE TABLE copied(v INTEGER)"));
    configure(&mut engine);
    engine.collector = Some(Collector {
        deployment: 1,
        listings: memory.clone(),
        garbage: memory.clone(),
    });
    let pending = accept(&mut engine, json!({"kind":"compact"}));
    assert!(engine.cache.values().all(|entry| entry.session.is_none()));
    let permit = engine.recovery.clone().try_acquire_owned().unwrap();
    memory.calls.lock().unwrap().clear();
    assert_eq!(
        engine
            .execute(
                &principal(),
                call(advance_action(&pending, json!({"kind":"compact_copy"}))),
                until()
            )
            .unwrap_err()
            .code,
        "RECOVERY_BUSY"
    );
    assert!(memory.calls.lock().unwrap().is_empty());
    drop(permit);
    let copied = advance(&mut engine, &pending, "compact_copy");
    assert_eq!(copied["status"]["storage"]["plan"]["phase"], "sealed");
    let promoted = advance(&mut engine, &copied, "compact_promote");
    assert_eq!(promoted["status"]["storage"]["active_generation"], "2");
    assert_eq!(promoted["maintenance"]["progress"]["need_activation"], true);
    let pending = accept(&mut engine, json!({"kind":"owner_activate"}));
    let prepared = advance(&mut engine, &pending, "owner_prepare");
    assert_eq!(
        prepared["status"]["head_serial"],
        pending["status"]["head_serial"]
    );
    for kind in ["owner_claim", "owner_resume"] {
        memory.calls.lock().unwrap().clear();
        let wrong = advance_action(
            &prepared,
            json!({"kind":kind,"expected_worker_instance":"200"}),
        );
        assert_eq!(
            engine
                .execute(&principal(), call(wrong), until())
                .unwrap_err()
                .code,
            "TARGET_MISMATCH"
        );
        assert!(memory.calls.lock().unwrap().is_empty());
    }
    let claimed = invoke(
        &mut engine,
        advance_action(
            &prepared,
            json!({"kind":"owner_claim","expected_worker_instance":"100"}),
        ),
    );
    assert_eq!(claimed["status"]["owner_plan"]["phase"]["kind"], "claimed");
    let permit = engine.recovery.clone().try_acquire_owned().unwrap();
    let resume = advance_action(
        &claimed,
        json!({"kind":"owner_resume","expected_worker_instance":"100"}),
    );
    assert_eq!(
        engine
            .execute(&principal(), call(resume.clone()), until())
            .unwrap_err()
            .code,
        "RECOVERY_BUSY"
    );
    drop(permit);
    let resumed = invoke(&mut engine, resume);
    assert_eq!(resumed["status"]["active"], true);
    assert_eq!(resumed["maintenance"]["progress"]["need_activation"], false);
    assert!(resumed["maintenance"]["pending"].is_null());
    assert!(engine.cache.values().all(|entry| entry.session.is_some()));
    let mut disposals = 0;
    let mut current = metadata(&mut engine);
    for _ in 0..64 {
        if current["maintenance"]["progress"]["gc"]["at_round_end"] == true {
            break;
        }
        let pending = accept(&mut engine, json!({"kind":"gc_page"}));
        current = advance(&mut engine, &pending, "gc_discover");
        if !current["maintenance"]["pending"].is_null() {
            current = advance(&mut engine, &current, "gc_dispose");
            disposals += 1;
        }
    }
    assert!(disposals > 0);
    assert_eq!(
        current["maintenance"]["progress"]["gc"]["at_round_end"],
        true
    );
    let pending = accept(&mut engine, json!({"kind":"gc_page"}));
    let next = advance(&mut engine, &pending, "gc_discover");
    assert_eq!(next["maintenance"]["progress"]["gc"]["round"], "2");
    let answer = invoke(
        &mut engine,
        Action::Query {
            statements: statements("SELECT v FROM copied"),
        },
    );
    assert!(result(&answer).statements[0].rows.is_empty());
}

#[test]
fn direct_terminal_intent_uses_the_catalogue_capability_boundary_and_gc_configuration() {
    let (_directory, memory, mut engine) = fixture(4, 10000);
    active(&mut engine);
    configure(&mut engine);
    let current = metadata(&mut engine);
    invoke(
        &mut engine,
        Action::Lifecycle {
            expected_revision: revision(&current["status"]),
            nonce: Decimal(40),
            lifecycle: Lifecycle::Deleted,
        },
    );
    let pending = accept(
        &mut engine,
        json!({"kind":"retire_storage","source":{"kind":"direct"}}),
    );
    let sealed = advance(&mut engine, &pending, "retire_storage");
    assert_eq!(
        sealed["status"]["storage"]["terminal"]["serial"],
        sealed["status"]["head_serial"]
    );
    assert!(engine.cache.values().all(|entry| entry.session.is_none()));
    let pending = accept(&mut engine, json!({"kind":"gc_page"}));
    let discover = advance_action(&pending, json!({"kind":"gc_discover"}));
    assert_eq!(
        engine
            .execute(&principal(), call(discover.clone()), until())
            .unwrap_err()
            .code,
        "GC_DISABLED"
    );
    assert_eq!(
        metadata(&mut engine)["maintenance"]["pending"],
        pending["maintenance"]["pending"]
    );
    engine.collector = Some(Collector {
        deployment: 1,
        listings: memory.clone(),
        garbage: memory.clone(),
    });
    let prepared = invoke(&mut engine, discover);
    let done = advance(&mut engine, &prepared, "gc_dispose");
    assert!(done["maintenance"]["pending"].is_null());
    assert!(memory
        .values
        .lock()
        .unwrap()
        .keys()
        .all(|key| !key.contains("/storage/1/objects/")));
}

#[test]
fn unknown_accept_pause_and_exact_cancel_never_rebind_an_old_admission_or_step() {
    let (_directory, memory, mut engine) = fixture(4, 10000);
    active(&mut engine);
    let configured = configure(&mut engine);
    let input = admission(&configured, json!({"kind":"capture"}));
    let accept = command(json!({"operation":"maintenance_accept","input":input}));
    *memory.lose_head.lock().unwrap() = true;
    assert_eq!(
        engine
            .execute(&principal(), call(accept.clone()), until())
            .unwrap_err()
            .code,
        "UNKNOWN"
    );
    let pending = metadata(&mut engine);
    assert_eq!(
        pending["maintenance"]["pending"]["original"]["admission"],
        input
    );
    let paused = send(
        &mut engine,
        json!({"operation":"maintenance_pause",
        "expected_head_serial":pending["status"]["head_serial"],
        "policy_epoch":pending["maintenance"]["policy_epoch"]}),
    );
    assert_eq!(paused["maintenance"]["enabled"], false);
    assert_eq!(
        engine
            .execute(
                &principal(),
                call(advance_action(&pending, json!({"kind":"capture"}))),
                until()
            )
            .unwrap_err()
            .code,
        "CONFLICT"
    );
    let cancelled = send(
        &mut engine,
        json!({"operation":"maintenance_cancel",
        "expected_head_serial":paused["status"]["head_serial"],
        "target":{"kind":"accepted","intent":pending["maintenance"]["pending"]["reference"]},"pause_after":true}),
    );
    assert!(cancelled["maintenance"]["pending"].is_null());
    assert_eq!(
        engine
            .execute(&principal(), call(accept), until())
            .unwrap_err()
            .code,
        "CONFLICT"
    );
    let fresh = admission(&cancelled, json!({"kind":"capture"}));
    let blocked = send(
        &mut engine,
        json!({"operation":"maintenance_cancel",
        "expected_head_serial":cancelled["status"]["head_serial"],
        "target":{"kind":"admission","input":fresh},"pause_after":false}),
    );
    assert_eq!(
        blocked["maintenance"]["last"]["outcome"],
        "cancelled_admission"
    );
    assert_eq!(
        engine
            .execute(
                &principal(),
                call(command(
                    json!({"operation":"maintenance_accept","input":fresh})
                )),
                until()
            )
            .unwrap_err()
            .code,
        "CONFLICT"
    );
}

#[test]
fn every_typed_step_propagates_core_conflict_without_mutating_or_choosing_another_step() {
    let (directory, memory, mut engine) = fixture(4, 10000);
    active(&mut engine);
    configure(&mut engine);
    let pending = accept(&mut engine, json!({"kind":"capture"}));
    let mut foreign = pending.clone();
    foreign["maintenance"]["pending"]["reference"]["intent_hash"] = json!("a".repeat(64));
    assert_eq!(
        engine
            .execute(
                &principal(),
                call(advance_action(&foreign, json!({"kind":"gc_dispose"}))),
                until()
            )
            .unwrap_err()
            .code,
        "GC_DISABLED"
    );
    engine.collector = Some(Collector {
        deployment: 1,
        listings: memory.clone(),
        garbage: memory.clone(),
    });
    for kind in [
        "close_full",
        "capture",
        "release",
        "compact_copy",
        "compact_promote",
        "gc_discover",
        "gc_dispose",
        "owner_prepare",
        "owner_claim",
        "owner_resume",
        "retire_storage",
    ] {
        let mut step = json!({"kind":kind});
        if matches!(kind, "owner_claim" | "owner_resume") {
            step["expected_worker_instance"] = json!("100");
        }
        memory.calls.lock().unwrap().clear();
        assert_eq!(
            engine
                .execute(&principal(), call(advance_action(&foreign, step)), until())
                .unwrap_err()
                .code,
            "CONFLICT",
            "{kind}"
        );
        assert!(memory
            .calls
            .lock()
            .unwrap()
            .iter()
            .all(|call| call.starts_with("GET ") && call.ends_with("/head")));
    }
    let mut entry = engine.cache.pop_first().unwrap().1;
    let mut invalid_principal = principal();
    invalid_principal.tenant = 0;
    let reference: crate::maintenance_input::Reference =
        serde_json::from_value(pending["maintenance"]["pending"]["reference"].clone()).unwrap();
    memory.calls.lock().unwrap().clear();
    assert_eq!(
        engine
            .maintenance_advance(
                &invalid_principal,
                &mut entry,
                &reference.native().unwrap(),
                crate::maintenance_input::Step::RetireStorage {},
                &directory.path().join("unused"),
                until()
            )
            .unwrap_err()
            .code,
        "INVALID"
    );
    assert!(memory.calls.lock().unwrap().is_empty());
}

#[test]
fn private_dispatch_revalidates_original_inputs_and_propagates_stale_control_admission() {
    let (directory, memory, mut engine) = fixture(4, 10000);
    active(&mut engine);
    let before = configure(&mut engine);
    let mut entry = engine.cache.pop_first().unwrap().1;
    let invalid = json!({"expected_head_serial":"0","policy_epoch":"1","mode":"explicit","action":{"kind":"capture"}});
    let invalid_ref = json!({"policy_epoch":"1","intent_serial":"1","intent_hash":"A".repeat(64)});
    let reference = json!({"policy_epoch":"1","intent_serial":"1","intent_hash":"a".repeat(64)});
    let configuration = json!({"operation":"maintenance_configure","expected_head_serial":"0",
        "expected_policy_epoch":"1","policy":policy(),"enabled":true,
        "initial_snapshot_limits":null,"adoption":{"kind":"none"}});
    for value in [
        configuration,
        json!({"operation":"maintenance_accept","input":invalid}),
        json!({"operation":"maintenance_advance","intent":invalid_ref,"step":{"kind":"capture"}}),
        json!({"operation":"maintenance_cancel","expected_head_serial":"0",
                    "target":{"kind":"accepted","intent":reference},"pause_after":false}),
    ] {
        let action: Action = serde_json::from_value(value).unwrap();
        memory.calls.lock().unwrap().clear();
        assert_eq!(
            engine
                .dispatch(
                    &principal(),
                    &mut entry,
                    action,
                    &directory.path().join("unused"),
                    until(),
                    None
                )
                .unwrap_err()
                .code,
            "INVALID"
        );
        assert!(memory.calls.lock().unwrap().is_empty());
    }
    for value in [
        json!({"operation":"maintenance_configure","expected_head_serial":"1","expected_policy_epoch":"1",
            "policy":policy(),"enabled":true,"initial_snapshot_limits":null,"adoption":{"kind":"none"}}),
        json!({"operation":"maintenance_pause","expected_head_serial":"1","policy_epoch":"1"}),
        json!({"operation":"maintenance_cancel","expected_head_serial":"1",
            "target":{"kind":"accepted","intent":reference},"pause_after":false}),
    ] {
        let action = command(value);
        assert_eq!(
            engine
                .dispatch(
                    &principal(),
                    &mut entry,
                    action,
                    &directory.path().join("unused"),
                    until(),
                    None
                )
                .unwrap_err()
                .code,
            "CONFLICT"
        );
    }
    assert_eq!(
        entry
            .database
            .maintenance_status(3, until())
            .unwrap()
            .head_serial
            .to_string(),
        before["status"]["head_serial"]
    );
}
