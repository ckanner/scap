use super::*;
use crate::tests::sample_config;
use serde_json::json;

fn parsed(value: serde_json::Value) -> Config {
    Config::parse(&serde_json::to_vec(&value).unwrap()).unwrap()
}

#[test]
fn lifecycle_profile_is_optional_strict_and_validated_before_credentials() {
    let directory = tempfile::tempdir().unwrap();
    let mut value = sample_config(directory.path());
    assert!(parsed(value.clone())
        .prepare_with(&environment)
        .unwrap()
        .service
        .lifecycle_diagnostics
        .is_none());
    let profile = json!({"version":1,"token_sha256":"d".repeat(64)});
    value["lifecycle_diagnostics"] = profile.clone();
    assert!(parsed(value.clone())
        .prepare_with(&environment)
        .unwrap()
        .service
        .lifecycle_diagnostics
        .is_some());
    for invalid in [
        json!({"version":2,"token_sha256":"d".repeat(64)}),
        json!({"version":1,"token_sha256":"D".repeat(64)}),
    ] {
        value["lifecycle_diagnostics"] = invalid;
        assert_eq!(
            parsed(value.clone())
                .prepare_with(&|_| panic!("diagnostics validated before credentials"))
                .err()
                .unwrap()
                .code,
            "CONFIG"
        );
    }
    for invalid in [
        json!(true),
        json!({"version":1}),
        json!({"token_sha256":"d".repeat(64)}),
        json!({"version":1,"token_sha256":"d".repeat(64),"unknown":1}),
    ] {
        value["lifecycle_diagnostics"] = invalid;
        assert!(Config::parse(value.to_string().as_bytes()).is_err());
    }
}

#[test]
fn invocation_stages_are_a_strict_optional_boolean_inside_authenticated_diagnostics() {
    let directory = tempfile::tempdir().unwrap();
    let mut value = sample_config(directory.path());
    value["lifecycle_diagnostics"] = json!({"version":1,"token_sha256":"d".repeat(64)});
    assert!(
        !parsed(value.clone())
            .prepare_with(&environment)
            .unwrap()
            .service
            .lifecycle_diagnostics
            .unwrap()
            .invocation_stages
    );
    for enabled in [false, true] {
        value["lifecycle_diagnostics"]["invocation_stages"] = json!(enabled);
        assert_eq!(
            parsed(value.clone())
                .prepare_with(&environment)
                .unwrap()
                .service
                .lifecycle_diagnostics
                .unwrap()
                .invocation_stages,
            enabled
        );
    }
    for invalid in [json!(1), json!("true"), json!(null), json!([])] {
        value["lifecycle_diagnostics"]["invocation_stages"] = invalid;
        assert_eq!(
            Config::parse(value.to_string().as_bytes())
                .err()
                .unwrap()
                .code,
            "CONFIG"
        );
    }
}

#[test]
fn anonymous_resource_diagnostics_are_explicit_boolean_opt_in() {
    let directory = tempfile::tempdir().unwrap();
    let mut value = sample_config(directory.path());
    assert!(
        !parsed(value.clone())
            .prepare_with(&environment)
            .unwrap()
            .service
            .resource_diagnostics
    );
    for enabled in [true, false] {
        value["resource_diagnostics"] = json!(enabled);
        assert_eq!(
            parsed(value.clone())
                .prepare_with(&environment)
                .unwrap()
                .service
                .resource_diagnostics,
            enabled
        );
    }
    for invalid in [json!(1), json!("true"), serde_json::Value::Null, json!({})] {
        value["resource_diagnostics"] = invalid;
        assert_eq!(
            Config::parse(value.to_string().as_bytes())
                .err()
                .unwrap()
                .code,
            "CONFIG"
        );
    }
}

#[test]
fn kernel_resource_contract_is_optional_strict_and_precedes_credentials() {
    let directory = tempfile::tempdir().unwrap();
    let mut value = sample_config(directory.path());
    assert!(parsed(value.clone())
        .prepare_with(&environment)
        .unwrap()
        .service
        .resource_envelope
        .is_none());
    let profile = json!({"version":1,"memory_bytes":1073741824,"swap_bytes":0,
        "cpu_millis_per_second":2000,"tasks":256,"temporary_bytes":134217728,"temporary_inodes":8192});
    value["resource_envelope"] = profile.clone();
    value["resource_envelope"]["version"] = json!(2);
    assert_eq!(
        parsed(value.clone())
            .prepare_with(&|_| panic!("kernel contract precedes secrets"))
            .err()
            .unwrap()
            .code,
        "CONFIG"
    );
    for field in profile.as_object().unwrap().keys() {
        value["resource_envelope"] = profile.clone();
        value["resource_envelope"]
            .as_object_mut()
            .unwrap()
            .remove(field);
        assert!(Config::parse(value.to_string().as_bytes()).is_err());
    }
    value["resource_envelope"] = profile;
    value["resource_envelope"]["unknown"] = json!(1);
    assert!(Config::parse(value.to_string().as_bytes()).is_err());
}

#[test]
fn restore_requires_its_explicit_recovery_profile_and_control_catalogue() {
    let directory = tempfile::tempdir().unwrap();
    let mut value = sample_config(directory.path());
    value["restore"] = crate::restore::tests::profile();
    assert_eq!(
        parsed(value.clone())
            .prepare_with(&|_| panic!("validate restore before credentials"))
            .err()
            .unwrap()
            .code,
        "CONFIG"
    );
    value["catalogue"] = value["restore"]["admission"].clone();
    let prepared = parsed(value.clone()).prepare_with(&environment).unwrap();
    assert_eq!(prepared.service.restore.unwrap().recovery_timeout_ms, 30000);
    value["restore"]["max_staging_bytes_per_tenant"] = json!(0);
    assert_eq!(
        parsed(value)
            .prepare_with(&|_| panic!("validate restore before credentials"))
            .err()
            .unwrap()
            .code,
        "CONFIG"
    );
}
fn environment(_: &str) -> Option<OsString> {
    Some(OsString::from("unit-secret"))
}

#[test]
fn opportunistic_groups_are_optional_strict_and_fit_the_existing_data_queue() {
    let directory = tempfile::tempdir().unwrap();
    let mut value = sample_config(directory.path());
    assert!(parsed(value.clone())
        .prepare_with(&environment)
        .unwrap()
        .service
        .admission
        .group_commit
        .is_none());
    let profile = json!({"version":1,"max_members":2,"max_input_bytes":65536,
        "max_changed_pages":2048,"max_result_bytes":1048576});
    value["admission"]["group_commit"] = profile.clone();
    let enabled = parsed(value.clone()).prepare_with(&environment).unwrap();
    assert_eq!(
        enabled.service.admission.group_commit.unwrap().max_members,
        2
    );
    for (field, bad) in [
        ("version", 2u64),
        ("max_members", 0),
        ("max_members", 1),
        ("max_members", 4),
        ("max_members", 65),
        ("max_input_bytes", 0),
        ("max_input_bytes", 64 * 1024 * 1024 + 1),
        ("max_changed_pages", 0),
        ("max_changed_pages", u32::MAX as u64),
        ("max_result_bytes", 0),
        ("max_result_bytes", 64 * 1024 * 1024 + 1),
    ] {
        let mut invalid = value.clone();
        invalid["admission"]["group_commit"][field] = json!(bad);
        assert_eq!(
            parsed(invalid)
                .prepare_with(&|_| panic!("group admission precedes credentials"))
                .err()
                .unwrap()
                .code,
            "CONFIG",
            "{field}={bad}"
        );
    }
    for field in profile.as_object().unwrap().keys() {
        let mut missing = value.clone();
        missing["admission"]["group_commit"]
            .as_object_mut()
            .unwrap()
            .remove(field);
        assert!(Config::parse(missing.to_string().as_bytes()).is_err());
    }
    value["admission"]["group_commit"]["max_wait_ms"] = json!(1);
    assert!(Config::parse(value.to_string().as_bytes()).is_err());
}

#[test]
fn independent_read_pool_requires_an_explicit_complete_bounded_profile() {
    let directory = tempfile::tempdir().unwrap();
    let mut value = sample_config(directory.path());
    assert!(parsed(value.clone())
        .prepare_with(&environment)
        .unwrap()
        .service
        .admission
        .read_pool
        .is_none());
    let profile = json!({"workers":2,"active_per_tenant":2,"active_per_database":1});
    value["admission"]["read_pool"] = profile.clone();
    let prepared = parsed(value.clone()).prepare_with(&environment).unwrap();
    assert_eq!(
        prepared.service.admission.read_pool.unwrap(),
        crate::scheduler::ReadPool {
            workers: 2,
            active_per_tenant: 2,
            active_per_database: 1
        }
    );
    for field in ["workers", "active_per_tenant", "active_per_database"] {
        let mut missing = value.clone();
        missing["admission"]["read_pool"]
            .as_object_mut()
            .unwrap()
            .remove(field);
        assert!(Config::parse(missing.to_string().as_bytes()).is_err());
        let mut zero = value.clone();
        zero["admission"]["read_pool"][field] = json!(0);
        assert_eq!(
            parsed(zero)
                .prepare_with(&|_| panic!("read limits before credentials"))
                .err()
                .unwrap()
                .code,
            "CONFIG"
        );
    }
    value["admission"]["read_pool"]["share_wal"] = json!(true);
    assert!(Config::parse(value.to_string().as_bytes()).is_err());
}

#[test]
fn output_profile_is_explicit_and_checked_before_resolving_credentials() {
    let directory = tempfile::tempdir().unwrap();
    let mut value = sample_config(directory.path());
    let defaults = parsed(value.clone())
        .prepare_with(&environment)
        .unwrap()
        .service
        .output;
    assert_eq!(defaults.bytes, 512 * 1024 * 1024);
    assert_eq!(defaults.bytes_per_tenant, 256 * 1024 * 1024);
    let profile = json!({"version":1,"bytes":805306368,"bytes_per_tenant":536870912,
        "control_bytes":16777216,"control_bytes_per_tenant":2097152});
    value["output"] = profile.clone();
    let prepared = parsed(value.clone()).prepare_with(&environment).unwrap();
    assert_eq!(prepared.service.output.bytes, 805306368);
    assert_eq!(prepared.service.output.bytes_per_tenant, 536870912);
    assert_eq!(prepared.service.output.control_bytes, 16777216);
    assert_eq!(prepared.service.output.control_bytes_per_tenant, 2097152);
    value["output"]["version"] = json!(2);
    assert_eq!(
        parsed(value.clone())
            .prepare_with(&|_| panic!("output before credentials"))
            .err()
            .unwrap()
            .code,
        "CONFIG"
    );
    for field in profile.as_object().unwrap().keys() {
        value["output"] = profile.clone();
        value["output"].as_object_mut().unwrap().remove(field);
        assert!(Config::parse(value.to_string().as_bytes()).is_err());
    }
    value["output"] = profile;
    value["output"]["rss_limit"] = json!(1);
    assert!(Config::parse(value.to_string().as_bytes()).is_err());
}

#[test]
fn transport_defaults_and_explicit_profiles_are_checked_before_credentials() {
    let directory = tempfile::tempdir().unwrap();
    let mut value = sample_config(directory.path());
    assert_eq!(
        parsed(value.clone())
            .prepare_with(&environment)
            .unwrap()
            .service
            .transport,
        crate::transport::Profile::default()
    );
    let profile = json!({"version":1,"max_connections":7,"max_headers":32,
        "max_header_bytes":8192,"max_buffer_bytes":16384,"header_timeout_ms":1000,
        "response_timeout_ms":4000,"shutdown_timeout_ms":6000});
    value["transport"] = profile.clone();
    let prepared = parsed(value.clone()).prepare_with(&environment).unwrap();
    assert_eq!(prepared.service.transport.max_connections, 7);
    assert_eq!(prepared.service.transport.header_timeout_ms, 1000);
    assert_eq!(prepared.service.transport.response_timeout_ms, 4000);
    assert_eq!(prepared.service.transport.shutdown_timeout_ms, 6000);
    value["transport"]["max_connections"] = json!(0);
    assert_eq!(
        parsed(value.clone())
            .prepare_with(&|_| panic!("validate before credentials"))
            .err()
            .unwrap()
            .code,
        "CONFIG"
    );
    for field in profile.as_object().unwrap().keys() {
        value["transport"] = profile.clone();
        value["transport"].as_object_mut().unwrap().remove(field);
        assert!(Config::parse(value.to_string().as_bytes()).is_err());
    }
    value["transport"] = profile;
    value["transport"]["unknown"] = json!(1);
    assert!(Config::parse(value.to_string().as_bytes()).is_err());
}

#[test]
fn configuration_resolves_only_named_credentials_and_keeps_production_defaults() {
    let directory = tempfile::tempdir().unwrap();
    let value = sample_config(directory.path());
    let prepared = parsed(value.clone()).prepare_with(&environment).unwrap();
    assert_eq!(prepared.s3.max_object_bytes, MAX_OBJECT_BYTES);
    assert_eq!(prepared.s3.access_key, "unit-secret");
    assert!(prepared.s3.session_token.is_none());
    assert_eq!(
        prepared.service.worker_instance,
        WorkerInstance::Explicit(100)
    );
    assert!(prepared.service.catalogue.is_none());
    assert_eq!(prepared.service.admission.limits().control_workers, 1);
    let mut value = value;
    value["s3"]["session_token_env"] = json!("TOKEN");
    let prepared = parsed(value.clone()).prepare_with(&environment).unwrap();
    assert_eq!(prepared.s3.session_token.as_deref(), Some("unit-secret"));
    assert!(parsed(value).prepare_with(&|_| None).is_err());
    // Public environment resolver is exercised using test-owned keys only.
    let _credentials = crate::tests::test_credentials();
    let result = parsed(sample_config(directory.path())).prepare().unwrap();
    assert_eq!(result.s3.secret_key, "secret");
}

#[test]
fn worker_selection_keeps_explicit_json_and_requires_exact_auto_spelling() {
    let directory = tempfile::tempdir().unwrap();
    for (text, expected) in [
        ("1", WorkerInstance::Explicit(1)),
        ("18446744073709551615", WorkerInstance::Explicit(u64::MAX)),
        ("auto", WorkerInstance::Auto),
    ] {
        let mut value = sample_config(directory.path());
        value["worker_instance"] = json!(text);
        assert_eq!(
            parsed(value)
                .prepare_with(&environment)
                .unwrap()
                .service
                .worker_instance,
            expected
        );
    }
    for invalid in [
        json!(1),
        json!(null),
        json!(true),
        json!({}),
        json!("AUTO"),
        json!(" auto"),
        json!("01"),
        json!("+1"),
        json!("-1"),
        json!("18446744073709551616"),
    ] {
        let mut value = sample_config(directory.path());
        value["worker_instance"] = invalid;
        assert!(Config::parse(value.to_string().as_bytes()).is_err());
    }
}

#[test]
fn automatic_discovery_defers_only_codec_construction_until_identity_is_known() {
    fn premature(
        _: [u8; 32],
        _: [u8; 32],
        _: u64,
    ) -> Result<crate::discovery_cursor::CursorCodec, Failure> {
        panic!("automatic identity has not been allocated during configuration")
    }
    let directory = tempfile::tempdir().unwrap();
    let mut value = sample_config(directory.path());
    value["worker_instance"] = json!("auto");
    value["discovery"] = json!({"cursor_key_env":"CURSOR_KEY"});
    let prepared = parsed(value.clone())
        .prepare_using(
            &|name| {
                if name == "CURSOR_KEY" {
                    Some("ab".repeat(32).into())
                } else {
                    environment(name)
                }
            },
            premature,
        )
        .unwrap();
    let setup = prepared.service.discovery.unwrap();
    assert!(setup.accepts(WorkerInstance::Auto));
    assert!(!setup.accepts(WorkerInstance::Explicit(41)));
    let codec = setup.bind(41).unwrap();
    let token = codec
        .seal(
            &crate::tests::principal(),
            crate::discovery_cursor::View::Names,
            b"checkpoint",
        )
        .unwrap();
    assert_eq!(
        codec
            .open(
                &crate::tests::principal(),
                crate::discovery_cursor::View::Names,
                &token
            )
            .unwrap(),
        b"checkpoint"
    );
    assert!(
        parsed(value).prepare_with(&environment).is_err(),
        "the key is validated before allocation"
    );

    let codec = crate::discovery::tests::codec();
    let setup = PreparedDiscovery::Ready(codec.clone());
    assert!(setup.accepts(WorkerInstance::Explicit(100)));
    assert!(!setup.accepts(WorkerInstance::Auto));
    assert!(std::sync::Arc::ptr_eq(&codec, &setup.bind(100).unwrap()));
    assert_eq!(
        PreparedDiscovery::Automatic {
            master: [1; 32],
            namespace: [2; 32]
        }
        .bind(0)
        .err()
        .unwrap()
        .code,
        "CONFIG"
    );
}

#[test]
fn catalogue_budget_is_explicit_independent_and_globally_bounded() {
    let directory = tempfile::tempdir().unwrap();
    let mut base = sample_config(directory.path());
    base["catalogue"] = json!({"workers":2,"queued_total":32,"queued_per_tenant":16,"queued_per_name":4,"intake":8,"max_body_bytes":65536,"timeout_ms":1000});
    let prepared = parsed(base.clone()).prepare_with(&environment).unwrap();
    let admission = prepared.service.catalogue.unwrap();
    assert_eq!(admission.limits().queued_total, 32);
    assert_eq!(admission.limits().queued_per_name, 4);
    for (field, values) in [
        ("workers", vec![json!(0), json!(33)]),
        ("queued_total", vec![json!(0), json!(65537)]),
        ("queued_per_tenant", vec![json!(0), json!(33)]),
        ("queued_per_name", vec![json!(0), json!(17)]),
        ("intake", vec![json!(0), json!(4097)]),
        ("max_body_bytes", vec![json!(0), json!(65537)]),
        ("timeout_ms", vec![json!(0), json!(86400001)]),
    ] {
        for value in values {
            let mut config = base.clone();
            config["catalogue"][field] = value;
            assert!(
                parsed(config)
                    .prepare_with(&|_| panic!("budget must fail before credentials"))
                    .is_err(),
                "{field}"
            );
        }
        let mut config = base.clone();
        config["catalogue"].as_object_mut().unwrap().remove(field);
        assert!(Config::parse(config.to_string().as_bytes()).is_err());
    }
    base["catalogue"]["queued_per_worker"] = json!(8);
    assert!(Config::parse(base.to_string().as_bytes()).is_err());
}

#[test]
fn every_structural_and_budget_error_is_rejected_before_opening_a_listener() {
    let directory = tempfile::tempdir().unwrap();
    let mut changes = vec![
        ("version", json!(2)),
        ("listen", json!("0.0.0.0:8080")),
        ("worker_instance", json!("0")),
        ("cache_directory", json!("relative")),
        ("cache_directory", json!(directory.path().join("absent"))),
    ];
    let base = sample_config(directory.path());
    for (field, replacement) in changes.drain(..) {
        let mut value = base.clone();
        value[field] = replacement;
        assert!(parsed(value).prepare_with(&environment).is_err(), "{field}");
    }
    for (group, field, replacements) in [
        ("cache", "pages_per_actor", vec![json!(0)]),
        ("cache", "parallel_recoveries", vec![json!(0), json!(257)]),
        (
            "admission",
            "max_body_bytes",
            vec![json!(0), json!(134217729)],
        ),
        ("admission", "queued_total", vec![json!(65537)]),
        ("admission", "data_intake", vec![json!(0), json!(4097)]),
        ("admission", "control_intake", vec![json!(0), json!(4097)]),
        ("admission", "recovery_intake", vec![json!(0), json!(4097)]),
        ("admission", "timeout_ms", vec![json!(0), json!(86400001)]),
        (
            "admission",
            "recovery_timeout_ms",
            vec![json!(999), json!(604800001)],
        ),
        ("s3", "timeout_ms", vec![json!(0), json!(86400001)]),
    ] {
        for replacement in replacements {
            let mut value = base.clone();
            value[group][field] = replacement;
            assert!(
                parsed(value).prepare_with(&environment).is_err(),
                "{group}/{field}"
            );
        }
    }
    let mut value = base.clone();
    value["credentials"] = json!([]);
    assert!(parsed(value).prepare_with(&environment).is_err());
    let mut value = base;
    value["unexpected"] = json!(1);
    assert!(Config::parse(&serde_json::to_vec(&value).unwrap()).is_err());
    assert!(Config::parse(b"{}").is_err());
    assert!(Config::parse(&vec![0; 4 * 1024 * 1024 + 1]).is_err());
}

#[test]
fn actor_configuration_rejects_legacy_fields_without_silently_reinterpreting_capacity() {
    let directory = tempfile::tempdir().unwrap();
    let base = sample_config(directory.path());
    for (group, field) in [
        ("admission", "workers"),
        ("admission", "queued_per_worker"),
        ("cache", "sessions_per_worker"),
        ("cache", "pages_per_worker"),
    ] {
        let mut value = base.clone();
        value[group][field] = json!(4);
        assert!(
            Config::parse(value.to_string().as_bytes()).is_err(),
            "{field}"
        );
    }
    for field in [
        "active_database_actors",
        "active_database_actors_per_tenant",
        "actor_idle_timeout_ms",
        "queued_total",
    ] {
        let mut value = base.clone();
        value["admission"].as_object_mut().unwrap().remove(field);
        assert!(
            Config::parse(value.to_string().as_bytes()).is_err(),
            "{field}"
        );
    }
}

#[test]
fn empty_missing_nonunicode_and_invalid_environment_names_fail_without_disclosing_values() {
    use std::os::unix::ffi::OsStringExt;
    for name in ["", "BAD=NAME", &"x".repeat(129), "空"] {
        assert_eq!(secret(name, &environment).unwrap_err().code, "CONFIG");
    }
    assert!(secret("NAME_01", &environment).is_ok());
    assert!(secret("NAME", &|_| None).is_err());
    assert!(secret("NAME", &|_| Some(OsString::new())).is_err());
    assert!(secret("NAME", &|_| Some(OsString::from_vec(vec![255]))).is_err());
    let directory = tempfile::tempdir().unwrap();
    let mut value = sample_config(directory.path());
    value["s3"]["secret_key_env"] = json!("secret name");
    assert!(parsed(value).prepare_with(&environment).is_err());
    let mut value = sample_config(directory.path());
    value["s3"]["session_token_env"] = json!("");
    assert!(parsed(value).prepare_with(&environment).is_err());
}

#[cfg(target_os = "linux")]
#[test]
fn unsupported_cache_mount_is_rejected_before_resolving_credentials() {
    let directory = tempfile::tempdir().unwrap();
    let mut value = sample_config(directory.path());
    value["cache_directory"] = json!("/proc");
    let error = parsed(value)
        .prepare_with(&|_| panic!("unsupported storage must fail before credential lookup"))
        .err()
        .unwrap();
    assert_eq!(error.code, "CACHE_IO");
}

#[test]
fn discovery_is_disabled_by_default_and_requires_a_named_strict_cursor_secret() {
    let directory = tempfile::tempdir().unwrap();
    let mut value = sample_config(directory.path());
    assert!(parsed(value.clone())
        .prepare_with(&environment)
        .unwrap()
        .service
        .discovery
        .is_none());
    value["discovery"] = json!({"cursor_key_env":"CURSOR_KEY"});
    let config = parsed(value.clone())
        .prepare_with(&|name| {
            Some(OsString::from(if name == "CURSOR_KEY" {
                "ab".repeat(32)
            } else {
                "unit-secret".into()
            }))
        })
        .unwrap();
    assert!(config.service.discovery.is_some());
    for key in [None, Some("bad".into()), Some("AB".repeat(32))] {
        assert!(parsed(value.clone())
            .prepare_with(&|name| if name == "CURSOR_KEY" {
                key.clone().map(OsString::from)
            } else {
                environment(name)
            })
            .is_err());
    }
    value["discovery"]["workers"] = json!(0);
    assert!(Config::parse(value.to_string().as_bytes()).is_err());
}

#[test]
fn cursor_key_construction_failure_blocks_startup() {
    fn failed(
        _: [u8; 32],
        _: [u8; 32],
        _: u64,
    ) -> Result<crate::discovery_cursor::CursorCodec, Failure> {
        Err(Failure::new("CONFIG"))
    }
    let directory = tempfile::tempdir().unwrap();
    let mut value = sample_config(directory.path());
    value["discovery"] = json!({"cursor_key_env":"CURSOR_KEY"});
    assert_eq!(
        parsed(value)
            .prepare_using(
                &|name| Some(OsString::from(if name == "CURSOR_KEY" {
                    "ab".repeat(32)
                } else {
                    "unit-secret".into()
                })),
                failed
            )
            .err()
            .unwrap()
            .code,
        "CONFIG"
    );
}

#[test]
fn optional_versioned_intake_profiles_preserve_existing_configuration_and_reject_unsafe_overrides()
{
    let directory = tempfile::tempdir().unwrap();
    let base = sample_config(directory.path());
    let prepared = parsed(base.clone()).prepare_with(&environment).unwrap();
    assert!(prepared.service.admission.data_profile.is_none());
    assert!(prepared.service.admission.control_profile.is_none());
    assert!(prepared.service.admission.recovery_profile.is_none());
    let body = base["admission"]["max_body_bytes"].as_u64().unwrap();
    let profile = json!({"version":1,"requests_per_tenant":1,"body_bytes":body*2,"body_bytes_per_tenant":body});
    for name in ["data_profile", "control_profile", "recovery_profile"] {
        let mut value = base.clone();
        value["admission"][name] = profile.clone();
        assert!(parsed(value.clone()).prepare_with(&environment).is_ok());
        for (field, replacement) in [
            ("version", json!(2)),
            ("requests_per_tenant", json!(0)),
            ("requests_per_tenant", json!(4097)),
            ("body_bytes", json!(body - 1)),
            ("body_bytes_per_tenant", json!(body - 1)),
            ("body_bytes_per_tenant", json!(body * 2 + 1)),
        ] {
            let mut invalid = value.clone();
            invalid["admission"][name][field] = replacement;
            assert!(parsed(invalid)
                .prepare_with(&|_| panic!("intake validation precedes secrets"))
                .is_err());
        }
        value["admission"][name]["unexpected"] = json!(1);
        assert!(Config::parse(value.to_string().as_bytes()).is_err());
    }
    let mut value = base;
    value["catalogue"] = json!({"workers":1,"queued_total":4,"queued_per_tenant":3,"queued_per_name":2,"intake":2,"max_body_bytes":65536,"timeout_ms":1000,"intake_profile":{"version":1,"requests_per_tenant":1,"body_bytes":131072,"body_bytes_per_tenant":65536}});
    assert!(parsed(value.clone()).prepare_with(&environment).is_ok());
    value["catalogue"]["intake_profile"]["body_bytes"] = json!(65535);
    assert!(parsed(value)
        .prepare_with(&|_| panic!("catalogue intake validation precedes secrets"))
        .is_err());
}

#[test]
fn execution_graph_budget_is_explicit_and_does_not_reinterpret_wire_or_database_limits() {
    let directory = tempfile::tempdir().unwrap();
    let base = sample_config(directory.path());
    let baseline = parsed(base.clone())
        .prepare_with(&environment)
        .unwrap()
        .service
        .options;
    assert_eq!(baseline.result_memory_bytes, 128 * 1024 * 1024);
    assert!(!baseline.invocation_object_read_reuse);
    let minimum = std::mem::size_of::<scap_sql::TransactionResult>() as u64;
    for bytes in [minimum, 1024, 256 * 1024 * 1024, u64::MAX] {
        let mut value = base.clone();
        value["execution"] = json!({"result_memory_bytes": bytes});
        let options = parsed(value)
            .prepare_with(&environment)
            .unwrap()
            .service
            .options;
        assert_eq!(options.result_memory_bytes, bytes);
        assert!(!options.invocation_object_read_reuse);
        assert_eq!(options.sql, baseline.sql);
        assert_eq!(options.quota, baseline.quota);
        assert_eq!(options.retention, baseline.retention);
    }
    for value in [
        json!({"result_memory_bytes": 0}),
        json!({"result_memory_bytes": minimum-1}),
    ] {
        let mut input = base.clone();
        input["execution"] = value;
        assert!(parsed(input)
            .prepare_with(&|_| panic!("execution budget precedes secrets"))
            .is_err());
    }
    for value in [
        json!({}),
        json!({"result_memory_bytes": -1}),
        json!({"result_memory_bytes": 1024,"max_result_bytes":1}),
    ] {
        let mut input = base.clone();
        input["execution"] = value;
        assert!(Config::parse(input.to_string().as_bytes()).is_err());
    }
}

#[test]
fn invocation_object_read_reuse_is_only_an_explicit_boolean_and_keeps_original_budgets() {
    let directory = tempfile::tempdir().unwrap();
    let base = sample_config(directory.path());
    let baseline = parsed(base.clone())
        .prepare_with(&environment)
        .unwrap()
        .service
        .options;
    for enabled in [false, true] {
        let mut value = base.clone();
        value["execution"] = json!({"result_memory_bytes": baseline.result_memory_bytes, "invocation_object_read_reuse": enabled});
        let mut expected = baseline.clone();
        expected.invocation_object_read_reuse = enabled;
        assert_eq!(
            parsed(value)
                .prepare_with(&environment)
                .unwrap()
                .service
                .options,
            expected
        );
    }
    for invalid in [
        json!(null),
        json!(0),
        json!(1),
        json!("true"),
        json!({"entries":32,"bytes":262144}),
    ] {
        let mut value = base.clone();
        value["execution"] = json!({"result_memory_bytes": baseline.result_memory_bytes, "invocation_object_read_reuse": invalid});
        assert!(Config::parse(value.to_string().as_bytes()).is_err());
    }
    for extra in [
        "invocation_object_read_reuse_entries",
        "invocation_object_read_reuse_bytes",
    ] {
        let mut value = base.clone();
        value["execution"] = json!({"result_memory_bytes": baseline.result_memory_bytes, "invocation_object_read_reuse": true});
        value["execution"][extra] = json!(32);
        assert!(Config::parse(value.to_string().as_bytes()).is_err());
    }
}

#[test]
fn owner_recovery_budget_is_local_bounded_and_checked_before_credentials() {
    let directory = tempfile::tempdir().unwrap();
    let base = sample_config(directory.path());
    let baseline = parsed(base.clone())
        .prepare_with(&environment)
        .unwrap()
        .service
        .options;
    assert_eq!(baseline.owner_recovery_gets, 1_048_576);
    assert_eq!(
        baseline.owner_recovery_bytes,
        64 * scap_object::options::GIB
    );
    for (gets, bytes) in [
        (0, 0),
        (1, 512),
        (1024, 1024 * 1024),
        (baseline.owner_recovery_gets, baseline.owner_recovery_bytes),
    ] {
        let mut value = base.clone();
        value["owner_recovery"] = json!({"payload_gets":gets,"payload_bytes":bytes});
        let options = parsed(value)
            .prepare_with(&environment)
            .unwrap()
            .service
            .options;
        assert_eq!(options.owner_recovery_gets, gets);
        assert_eq!(options.owner_recovery_bytes, bytes);
        assert_eq!(options.quota, baseline.quota);
        assert_eq!(options.retention, baseline.retention);
        assert_eq!(options.sql, baseline.sql);
        assert_eq!(options.result_memory_bytes, baseline.result_memory_bytes);
        assert_eq!(options.recovery_timeout, baseline.recovery_timeout);
    }
    for budget in [
        json!({"payload_gets":baseline.owner_recovery_gets+1,"payload_bytes":512}),
        json!({"payload_gets":1,"payload_bytes":baseline.owner_recovery_bytes+1}),
    ] {
        let mut value = base.clone();
        value["owner_recovery"] = budget;
        assert_eq!(
            parsed(value)
                .prepare_with(&|_| panic!("owner budget before secrets"))
                .err()
                .unwrap()
                .code,
            "CONFIG"
        );
    }
    for budget in [
        json!({}),
        json!({"payload_gets":1}),
        json!({"payload_bytes":512}),
        json!({"payload_gets":-1,"payload_bytes":512}),
        json!({"payload_gets":"1","payload_bytes":512}),
        json!({"payload_gets":1,"payload_bytes":null}),
        json!({"payload_gets":1,"payload_bytes":512,"rss_bytes":512}),
    ] {
        let mut value = base.clone();
        value["owner_recovery"] = budget;
        assert!(Config::parse(value.to_string().as_bytes()).is_err());
    }
    let mut value = base;
    value["owner_recovery"] = json!({"payload_gets":1,"payload_bytes":512});
    let repeated = value.to_string().replace(
        "\"payload_gets\":1",
        "\"payload_gets\":1,\"payload_gets\":1",
    );
    assert!(Config::parse(repeated.as_bytes()).is_err());
}

fn garbage_configuration(parent: &std::path::Path) -> serde_json::Value {
    let mut value = sample_config(parent);
    value["gc"] = json!({"deployment":"1", "access_key_env":"SCAP_GC_ACCESS",
        "secret_key_env":"SCAP_GC_SECRET", "session_token_env":null});
    value
}

fn garbage_environment(name: &str) -> Option<OsString> {
    Some(OsString::from(match name {
        "SCAP_GC_ACCESS" => "collector-access",
        "SCAP_GC_SECRET" => "collector-secret",
        "SCAP_GC_TOKEN" => "collector-token",
        _ => "ordinary-secret",
    }))
}

#[test]
fn garbage_is_disabled_by_default_and_uses_dedicated_credentials_for_one_fixed_namespace() {
    let directory = tempfile::tempdir().unwrap();
    let disabled = parsed(sample_config(directory.path()))
        .prepare_with(&environment)
        .unwrap();
    assert!(disabled.gc.is_none());
    assert_eq!(disabled.service.gc_deployment, None);
    let mut value = garbage_configuration(directory.path());
    let enabled = parsed(value.clone())
        .prepare_with(&garbage_environment)
        .unwrap();
    assert_eq!(enabled.service.gc_deployment, Some(1));
    let gc = enabled.gc.unwrap();
    assert_eq!(gc.deployment, 1);
    assert_eq!(gc.s3.endpoint, enabled.s3.endpoint);
    assert_eq!(gc.s3.region, enabled.s3.region);
    assert_eq!(gc.s3.bucket, enabled.s3.bucket);
    assert_eq!(gc.s3.timeout, enabled.s3.timeout);
    assert_eq!(gc.s3.allow_http, enabled.s3.allow_http);
    assert_eq!(gc.s3.max_object_bytes, MAX_OBJECT_BYTES);
    assert_eq!(gc.s3.access_key, "collector-access");
    assert_eq!(gc.s3.secret_key, "collector-secret");
    assert!(gc.s3.session_token.is_none());
    value["gc"]["session_token_env"] = json!("SCAP_GC_TOKEN");
    assert_eq!(
        parsed(value)
            .prepare_with(&garbage_environment)
            .unwrap()
            .gc
            .unwrap()
            .s3
            .session_token
            .as_deref(),
        Some("collector-token")
    );
}

#[test]
fn garbage_configuration_cannot_change_namespace_or_reuse_ordinary_credentials() {
    let directory = tempfile::tempdir().unwrap();
    let value = garbage_configuration(directory.path());
    for field in ["deployment", "access_key_env", "secret_key_env"] {
        let mut bad = value.clone();
        bad["gc"].as_object_mut().unwrap().remove(field);
        assert!(Config::parse(bad.to_string().as_bytes()).is_err());
    }
    for field in ["endpoint", "region", "bucket", "prefix", "keys"] {
        let mut bad = value.clone();
        bad["gc"][field] = json!("not-configurable");
        assert!(Config::parse(bad.to_string().as_bytes()).is_err());
    }
    for deployment in ["0", "2"] {
        let mut bad = value.clone();
        bad["gc"]["deployment"] = json!(deployment);
        assert_eq!(
            parsed(bad)
                .prepare_with(&|_| panic!("GC namespace before credentials"))
                .err()
                .unwrap()
                .code,
            "CONFIG"
        );
    }
    for field in ["access_key_env", "secret_key_env", "session_token_env"] {
        for ordinary in ["SCAP_TEST_ACCESS", "SCAP_TEST_SECRET", "READ_TOKEN"] {
            let mut bad = value.clone();
            bad["s3"]["session_token_env"] = json!("READ_TOKEN");
            bad["gc"][field] = json!(ordinary);
            assert_eq!(
                parsed(bad)
                    .prepare_with(&|_| panic!("dedicated names before credentials"))
                    .err()
                    .unwrap()
                    .code,
                "CONFIG"
            );
        }
    }
    // Distinct environment names cannot conceal the same access-key identity.
    assert_eq!(
        parsed(value.clone())
            .prepare_with(&environment)
            .err()
            .unwrap()
            .code,
        "CONFIG"
    );
    for missing in ["SCAP_GC_ACCESS", "SCAP_GC_SECRET", "SCAP_GC_TOKEN"] {
        let mut bad = value.clone();
        bad["gc"]["session_token_env"] = json!("SCAP_GC_TOKEN");
        assert_eq!(
            parsed(bad)
                .prepare_with(&|name| {
                    if name == missing {
                        None
                    } else {
                        garbage_environment(name)
                    }
                })
                .err()
                .unwrap()
                .code,
            "CONFIG"
        );
    }
}
