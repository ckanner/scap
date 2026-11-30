use super::*;
use serde_json::json;

fn metadata(engine: &mut Engine, memory: &Memory) -> Value {
    memory.calls.lock().unwrap().clear();
    let result = invoke(engine, Action::MaintenanceStatus {});
    let calls = memory.calls.lock().unwrap();
    assert_eq!(
        calls.len(),
        1,
        "metadata performs exactly one authority GET"
    );
    assert!(calls[0].starts_with("GET ") && calls[0].ends_with("/head"));
    result
}

#[test]
fn fresh_metadata_tracks_exact_window_counts_without_opening_or_mutating_an_image() {
    let (_directory, memory, mut engine) = fixture(4, 10000);
    invoke(&mut engine, Action::Create { nonce: Decimal(11) });
    let empty = metadata(&mut engine, &memory);
    assert_eq!(empty["head_format"], 6);
    assert_eq!(
        empty["current_window"],
        json!({"epoch":"1","count":0,"result_bytes":"0","full":false})
    );
    assert!(empty["snapshots"]["limits"].is_null());
    assert!(empty["maintenance"].is_null());
    assert!(engine.cache.values().all(|entry| entry.session.is_none()));
    invoke(
        &mut engine,
        Action::Activate {
            expected_worker_instance: None,
            expected_revision: Decimal(1),
            nonce: Decimal(12),
        },
    );
    invoke(&mut engine, action(1, "CREATE TABLE retained(v INTEGER)"));
    invoke(&mut engine, action(2, "INSERT INTO retained VALUES(42)"));
    let full = metadata(&mut engine, &memory);
    assert_eq!(full["current_window"]["count"], 2);
    assert_eq!(full["current_window"]["full"], true);
    assert!(engine.cache.values().all(|entry| entry.session.is_some()));
    invoke(
        &mut engine,
        Action::CloseFull {
            expected_revision: revision(&full["status"]),
            nonce: Decimal(90),
        },
    );
    let closed = metadata(&mut engine, &memory);
    assert_eq!(closed["windows"].as_array().unwrap().len(), 2);
    assert_eq!(closed["current_window"]["count"], 0);
    assert_eq!(closed["windows"][1], full["current_window"]);
    assert_eq!(closed["snapshots"]["gross_logical_bytes"], "0");
}

#[test]
fn metadata_full_bit_includes_maximum_result_reserve_and_counts_each_retained_point() {
    let directory = tempfile::tempdir().unwrap();
    let memory = Arc::new(Memory::default());
    let mut options = Options::default();
    options.retention.max_entries = 2;
    options.retention.max_result_bytes = scap_object::format::MAX_RESULT_BYTES as u64;
    let mut engine = Engine::new(
        memory.clone(),
        100,
        options,
        directory.path(),
        4,
        10000,
        Arc::new(Semaphore::new(1)),
    )
    .unwrap();
    active(&mut engine);
    invoke(&mut engine, action(1, "CREATE TABLE retained(v INTEGER)"));
    let first = metadata(&mut engine, &memory);
    assert_eq!(first["current_window"]["count"], 1);
    assert_eq!(first["current_window"]["full"], true);
    let mut total = 0;
    for operation in [201, 202] {
        let before = metadata(&mut engine, &memory);
        let saved = invoke(&mut engine, Action::SnapshotPrepare { input: serde_json::from_value(json!({
            "creator":"3", "operation":operation.to_string(), "expected_revision":before["status"]["revision"],
            "expected_head_serial":before["status"]["head_serial"], "label":format!("point-{operation}")
        })).unwrap() });
        total += saved["point"]["page_count"].as_u64().unwrap() * 4096;
        invoke(
            &mut engine,
            Action::SnapshotCapture {
                reference: serde_json::from_value(saved["reference"].clone()).unwrap(),
            },
        );
    }
    let points = metadata(&mut engine, &memory);
    assert_eq!(points["head_format"], 9);
    assert_eq!(points["snapshots"]["count"], 2);
    assert_eq!(points["snapshots"]["managed_count"], 0);
    assert_eq!(
        points["snapshots"]["gross_logical_bytes"],
        total.to_string()
    );
    assert_eq!(points["snapshots"]["limits"]["max_points"], 64);
}

#[test]
fn metadata_uses_current_admin_even_after_deletion_and_never_grants_reader_control() {
    let (_directory, memory, mut engine) = fixture(4, 10000);
    let before = active(&mut engine);
    let changed = invoke(
        &mut engine,
        Action::Policy {
            expected_revision: revision(&before),
            nonce: Decimal(20),
            permissions: vec![
                WirePermission {
                    principal: Decimal(3),
                    read: true,
                    write: true,
                    admin: true,
                },
                WirePermission {
                    principal: Decimal(7),
                    read: true,
                    write: false,
                    admin: false,
                },
            ],
        },
    );
    let mut reader = principal();
    reader.principal = 7;
    assert!(engine
        .execute(
            &reader,
            call(Action::Status {
                expected_worker_instance: None
            }),
            until()
        )
        .is_ok());
    memory.calls.lock().unwrap().clear();
    assert_eq!(
        engine
            .execute(&reader, call(Action::MaintenanceStatus {}), until())
            .unwrap_err()
            .code,
        "DENIED"
    );
    assert_eq!(memory.calls.lock().unwrap().len(), 1);
    let deletion = invoke(
        &mut engine,
        Action::Lifecycle {
            expected_revision: revision(&changed),
            nonce: Decimal(21),
            lifecycle: Lifecycle::Deleted,
        },
    );
    let deleted = metadata(&mut engine, &memory);
    assert_eq!(deleted["status"]["lifecycle"], "deleted");
    assert_eq!(
        deleted["status"], deletion,
        "metadata preserves the original owner marker"
    );
    assert_eq!(
        engine
            .execute(&reader, call(Action::MaintenanceStatus {}), until())
            .unwrap_err()
            .code,
        "DENIED"
    );
    assert!(engine.cache.values().all(|entry| entry.session.is_none()));
    assert!(Action::MaintenanceStatus {}.priority());
    assert_eq!(Action::MaintenanceStatus {}.admission(), "control");
}
