use super::*;

pub(crate) fn profile() -> Profile {
    Profile {
        version: 1,
        token_sha256: format!("{:x}", Sha256::digest("d".repeat(32))),
        invocation_stages: false,
    }
}

#[test]
fn profile_and_bearer_validation_are_strict_and_independent() {
    let mut config = profile();
    assert!(config.checked().is_ok());
    config.version = 2;
    assert_eq!(Diagnostics::new(&config).err().unwrap().code, "CONFIG");
    config.version = 1;
    config.token_sha256 = "Z".repeat(64);
    assert_eq!(Diagnostics::new(&config).err().unwrap().code, "CONFIG");
    let export = Diagnostics::new(&profile()).unwrap();
    assert_eq!(export.authenticate(None).unwrap_err().code, "DENIED");
    for token in [
        "Basic invalid".into(),
        format!("Bearer {}", "d".repeat(31)),
        format!("Bearer {}", "d".repeat(1025)),
        format!("Bearer {} ", "d".repeat(32)),
        format!("Bearer {}", "é".repeat(32)),
        format!("Bearer {}", "a".repeat(32)),
    ] {
        assert_eq!(
            export.authenticate(Some(&token)).unwrap_err().code,
            "DENIED"
        );
    }
    assert!(export
        .authenticate(Some(&format!("Bearer {}", "d".repeat(32))))
        .is_ok());
}

#[test]
fn export_owns_one_permit_and_failed_serialization_refunds_it() {
    let diagnostics = Diagnostics::new(&profile()).unwrap();
    let auth = format!("Bearer {}", "d".repeat(32));
    assert_eq!(diagnostics.export(None).err().unwrap().code, "DENIED");
    let first = diagnostics.export(Some(&auth)).unwrap();
    assert!(first.bytes.len() <= MAX_RESPONSE_BYTES);
    let _: serde_json::Value = serde_json::from_slice(&first.bytes).unwrap();
    assert_eq!(
        diagnostics.export(Some(&auth)).err().unwrap().code,
        "BACKPRESSURE"
    );
    drop(first);
    assert_eq!(
        diagnostics
            .export_using(Some(&auth), |_| Err(Failure::new("UNAVAILABLE")))
            .err()
            .unwrap()
            .code,
        "UNAVAILABLE"
    );
    assert!(diagnostics.export(Some(&auth)).is_ok());
}

#[test]
fn output_bound_rejects_before_copy_and_never_returns_partial_json() {
    let mut writer = Bounded(Vec::with_capacity(MAX_RESPONSE_BYTES));
    writer.write_all(&vec![1; MAX_RESPONSE_BYTES - 1]).unwrap();
    assert_eq!(writer.write(&[2]).unwrap(), 1);
    assert_eq!(writer.write(&[]).unwrap(), 0);
    assert_eq!(
        writer.write(&[3]).unwrap_err().kind(),
        io::ErrorKind::WriteZero
    );
    assert_eq!(writer.0.len(), MAX_RESPONSE_BYTES);
    assert_eq!(writer.0[MAX_RESPONSE_BYTES - 1], 2);
    writer.flush().unwrap();
    assert_eq!(
        encode(&"x".repeat(MAX_RESPONSE_BYTES)).err().unwrap().code,
        "UNAVAILABLE"
    );
    let encoded = encode(&"x".repeat(MAX_RESPONSE_BYTES - 2)).unwrap();
    assert_eq!(encoded.len(), MAX_RESPONSE_BYTES);
}

pub(crate) fn invocation_profile() -> Profile {
    Profile {
        invocation_stages: true,
        ..profile()
    }
}

#[test]
fn invocation_export_requires_opt_in_and_shares_the_original_credit_in_both_directions() {
    let disabled = Diagnostics::new(&profile()).unwrap();
    assert!(!disabled.registry.invocation_enabled());
    assert!(disabled.registry.invocation_snapshot().is_none());
    assert_eq!(
        disabled.export_invocation(None).err().unwrap().code,
        "NOT_FOUND"
    );
    let enabled = Diagnostics::new(&invocation_profile()).unwrap();
    assert!(enabled.registry.invocation_enabled());
    let auth = format!("Bearer {}", "d".repeat(32));
    assert_eq!(
        enabled.export_invocation(None).err().unwrap().code,
        "DENIED"
    );
    let ordinary = enabled.export(Some(&auth)).unwrap();
    assert_eq!(
        enabled.export_invocation(None).err().unwrap().code,
        "DENIED"
    );
    assert_eq!(
        enabled.export_invocation(Some(&auth)).err().unwrap().code,
        "BACKPRESSURE"
    );
    drop(ordinary);
    let invocation = enabled.export_invocation(Some(&auth)).unwrap();
    let value: serde_json::Value = serde_json::from_slice(&invocation.bytes).unwrap();
    assert_eq!(value["version"], 1);
    assert_eq!(value["unit"], "nanoseconds");
    assert_eq!(value["valid"], true);
    assert_eq!(value["cohorts"][0]["started"], "0");
    assert_eq!(
        enabled.export(Some(&auth)).err().unwrap().code,
        "BACKPRESSURE"
    );
    assert_eq!(
        enabled.export_invocation(Some(&auth)).err().unwrap().code,
        "BACKPRESSURE"
    );
    drop(invocation);
    let ordinary = enabled.export(Some(&auth)).unwrap();
    let value: serde_json::Value = serde_json::from_slice(&ordinary.bytes).unwrap();
    assert!(
        value.get("cohorts").is_none(),
        "lifecycle v1 must remain unchanged"
    );
    assert_eq!(value["version"], 1);
}

#[test]
fn all_invocation_counters_are_lossless_and_the_largest_snapshot_fits_the_original_limit() {
    let registry = scap_observe::Registry::new();
    let mut snapshot = registry.snapshot();
    snapshot.valid = false;
    for cohort in &mut snapshot.cohorts {
        cohort.started = u64::MAX;
        cohort.returned = u64::MAX;
        cohort.incomplete = u64::MAX;
        cohort.active = u64::MAX;
        cohort.observed_ns = u64::MAX;
        cohort.returned_ns = u64::MAX;
        cohort.buckets.fill(u64::MAX);
        for stage in &mut cohort.stages {
            stage.calls = u64::MAX;
            stage.returned = u64::MAX;
            stage.censored = u64::MAX;
            stage.reached_invocations = u64::MAX;
            stage.inclusive_ns = u64::MAX;
            stage.returned_inclusive_ns = u64::MAX;
            stage.exclusive_ns = u64::MAX;
            stage.buckets.fill(u64::MAX);
        }
    }
    let bytes = encode(&InvocationSnapshot::from(snapshot)).unwrap();
    assert!(bytes.len() < MAX_RESPONSE_BYTES);
    let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        value["valid"], false,
        "invalid observations must not be repaired by export"
    );
    let max = u64::MAX.to_string();
    assert_eq!(value["histogram_upper_bounds_ns"][18], max);
    let cohorts = value["cohorts"].as_array().unwrap();
    assert_eq!(cohorts.len(), 2);
    for (cohort, expected) in cohorts.iter().zip(scap_observe::Cohort::ALL) {
        assert_eq!(cohort["cohort"], expected.name());
        for name in [
            "started",
            "returned",
            "incomplete",
            "active",
            "observed_ns",
            "returned_ns",
        ] {
            assert_eq!(cohort[name], max);
        }
        assert!(cohort["buckets"]
            .as_array()
            .unwrap()
            .iter()
            .all(|v| v == &max));
        let stages = cohort["stages"].as_array().unwrap();
        assert_eq!(stages.len(), 20);
        for (stage, expected) in stages.iter().zip(scap_observe::Stage::ALL) {
            assert_eq!(stage["stage"], expected.name());
            for name in [
                "calls",
                "returned",
                "censored",
                "reached_invocations",
                "inclusive_ns",
                "returned_inclusive_ns",
                "exclusive_ns",
            ] {
                assert_eq!(stage[name], max);
            }
            assert!(stage["buckets"]
                .as_array()
                .unwrap()
                .iter()
                .all(|v| v == &max));
        }
    }
}
