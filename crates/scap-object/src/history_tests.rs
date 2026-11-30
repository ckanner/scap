use super::*;
use serde_json::{json, Value};

fn scope() -> Scope {
    Scope {
        deployment: 1,
        tenant: 2,
        database: 3,
        incarnation: 4,
        generation: 5,
    }
}

fn limits(capacity: u32) -> Limits {
    Limits {
        capacity,
        reserved_index_bytes: layout(capacity).unwrap().reserved_index_bytes,
        max_gross_logical_bytes: capacity as u64 * MAX_PAGES as u64 * PAGE_SIZE as u64,
    }
}

fn source() -> TimeSource {
    TimeSource {
        source_digest: digest(b"qualified-source"),
        epoch: 3,
        profile_digest: digest(b"fixed-profile"),
    }
}

fn sample(lower_ns: u64, upper_ns: u64) -> TimeSample {
    TimeSample {
        source_digest: source().source_digest,
        epoch: 3,
        token: digest(&lower_ns.to_be_bytes()),
        lower_ns,
        upper_ns,
    }
}

fn group(first: u64, count: u64) -> Vec<HistoryEntry> {
    let mut entries = (first..first + count)
        .map(|sequence| HistoryEntry {
            sequence,
            data_root: digest(&sequence.to_le_bytes()),
            page_count: 2,
            source_revision: sequence + 10,
            provenance: Provenance::Commit {
                request_digest: digest(b"request"),
                receipt_digest: digest(b"receipt"),
            },
            publication: Publication {
                first_sequence: first,
                last_sequence: first + count - 1,
                head_serial: first + count + 10,
                members_digest: digest(b"not-yet-bound"),
            },
            time: if sequence == first + count - 1 {
                TimeEvidence::Unavailable {}
            } else {
                TimeEvidence::Member {}
            },
        })
        .collect::<Vec<_>>();
    let hash = members_digest(&entries).unwrap();
    for entry in &mut entries {
        entry.publication.members_digest = hash.clone();
    }
    entries
}

fn anchor() -> HistoryEntry {
    let mut entry = HistoryEntry {
        sequence: 0,
        data_root: digest(b"empty-root"),
        page_count: 0,
        source_revision: 2,
        provenance: Provenance::Anchor {
            head_serial: 2,
            head_hash: digest(b"source-head"),
        },
        publication: Publication {
            first_sequence: 0,
            last_sequence: 0,
            head_serial: 3,
            members_digest: digest(b"placeholder"),
        },
        time: TimeEvidence::Unavailable {},
    };
    entry.publication.members_digest = members_digest(std::slice::from_ref(&entry)).unwrap();
    entry
}

fn sealed(entry: &HistoryEntry) -> TimeEvidence {
    TimeEvidence::Sealed {
        before: sample(90, 110),
        after: sample(100, 120),
        accepted: AcceptedPublication {
            head_serial: entry.publication.head_serial,
            head_hash: digest(b"accepted-head"),
            etag_digest: digest(b"opaque-etag"),
            index_root: digest(b"accepted-index"),
            publication_digest: entry.publication.digest(&scope(), 3).unwrap(),
        },
    }
}

fn history() -> History {
    let anchor = anchor();
    let limits = limits(64);
    History {
        version: 1,
        epoch: 3,
        policy_digest: policy_digest(&scope(), &limits, None).unwrap(),
        limits,
        first_sequence: 0,
        last_sequence: 0,
        first_publication: anchor.publication.clone(),
        last_publication: anchor.publication,
        index_root: digest(b"index"),
        entries: 1,
        encoded_bytes: 2048,
        gross_logical_bytes: 0,
        time_source: None,
        time_coverage: TimeCoverage {
            open_publications: 0,
            sealed_publications: 0,
            unavailable_publications: 1,
        },
        phase: HistoryPhase::Active,
    }
}

fn summary() -> Summary {
    Summary {
        count: 2,
        min_sequence: 1,
        max_sequence: 2,
        gross_bytes: 4 * PAGE_SIZE as u64,
        encoded_bytes: 4096,
        nodes: 1,
        publications: 1,
        open_publications: 0,
        unavailable_publications: 1,
        minimum_upper_ns: None,
        maximum_lower_ns: None,
    }
}

fn branch() -> HistoryIndex {
    HistoryIndex::Branch {
        version: 1,
        epoch: 3,
        capacity: 64,
        coordinate: 0,
        children: vec![Child {
            coordinate: 0,
            hash: digest(b"leaf"),
            summary: summary(),
        }],
    }
}

#[test]
fn ring_geometry_and_reserved_bytes_match_every_supported_capacity() {
    for bits in 6..=16 {
        let capacity = 1 << bits;
        let got = layout(capacity).unwrap();
        let leaves = capacity / 32;
        let branches = (0..leaves).step_by(32).count() as u32;
        assert_eq!(got.leaves, leaves);
        assert_eq!(got.branches, branches);
        assert_eq!(got.nodes, leaves + branches + 1);
        assert_eq!(
            got.reserved_index_bytes,
            leaves as u64 * 65536 + (branches + 1) as u64 * 32768
        );
        assert_eq!(limits(capacity).validate().unwrap(), got);
    }
    assert_eq!(layout(64).unwrap().reserved_index_bytes, 196608);
    assert_eq!(layout(65536).unwrap().reserved_index_bytes, 136347648);
    assert_eq!(layout(65536).unwrap().nodes, 2113);
    for capacity in [0, 1, 32, 63, 65, 65535, 65537, 131072, u32::MAX] {
        assert_eq!(layout(capacity), Err(FormatError::Invalid));
    }
    let bad_limits: [fn(&mut Limits); 5] = [
        |x| x.capacity = 65,
        |x| x.reserved_index_bytes -= 1,
        |x| x.max_gross_logical_bytes = 0,
        |x| x.max_gross_logical_bytes = 1,
        |x| x.max_gross_logical_bytes += PAGE_SIZE as u64,
    ];
    for mutate in bad_limits {
        let mut bad = limits(64);
        mutate(&mut bad);
        assert!(bad.validate().is_err());
    }
}

#[test]
fn provenance_and_group_members_bind_data_without_a_publication_digest_cycle() {
    anchor().validate(&scope(), 3).unwrap();
    let entries = group(1, 64);
    for entry in &entries {
        entry.validate(&scope(), 3).unwrap();
    }
    let original = members_digest(&entries).unwrap();
    let mut changed = entries.clone();
    changed[0].publication.members_digest = digest(b"later-publication");
    changed[63].time = sealed(&changed[63]);
    assert_eq!(members_digest(&changed).unwrap(), original);
    changed[0].data_root = digest(b"different-member-data");
    assert_ne!(members_digest(&changed).unwrap(), original);
    changed[0].data_root = entries[0].data_root.clone();
    changed[0].provenance = Provenance::Commit {
        request_digest: digest(b"other-request"),
        receipt_digest: digest(b"receipt"),
    };
    assert_ne!(members_digest(&changed).unwrap(), original);
    assert!(members_digest(&[]).is_err());
    assert!(members_digest(&vec![entries[0].clone(); 65]).is_err());
}

#[test]
fn member_chain_rejects_gaps_reordered_revisions_and_anchor_groups() {
    for change in [0, 1, 2, 3, 4, 5] {
        let mut values = group(1, 2);
        match change {
            0 => values[1].sequence += 1,
            1 => values[1].source_revision += 1,
            2 => values[0].data_root.clear(),
            3 => values[0].provenance = anchor().provenance,
            4 => values.reverse(),
            _ => values[0].source_revision = values[0].sequence,
        }
        assert!(members_digest(&values).is_err());
    }
    let mut one = group(1, 1).remove(0);
    one.sequence = u64::MAX - 1;
    one.source_revision = u64::MAX;
    let mut second = one.clone();
    second.sequence = u64::MAX;
    assert!(members_digest(&[one, second]).is_err());
}

#[test]
fn publication_and_entry_validation_rejects_invalid_original_bindings() {
    let entry = group(1, 2).remove(0);
    let mutations: [fn(&mut HistoryEntry); 17] = [
        |x| x.sequence = 0,
        |x| x.data_root.clear(),
        |x| x.page_count = u32::MAX,
        |x| x.source_revision = x.sequence,
        |x| x.source_revision = u64::MAX,
        |x| x.publication.first_sequence = 3,
        |x| x.publication.last_sequence = 0,
        |x| x.publication.last_sequence = 65,
        |x| x.publication.head_serial = 2,
        |x| x.publication.head_serial = 3,
        |x| x.publication.members_digest.clear(),
        |x| x.time = TimeEvidence::Unavailable {},
        |x| {
            x.provenance = Provenance::Commit {
                request_digest: String::new(),
                receipt_digest: digest(b"ok"),
            }
        },
        |x| {
            x.provenance = Provenance::Commit {
                request_digest: digest(b"ok"),
                receipt_digest: String::new(),
            }
        },
        |x| {
            x.provenance = Provenance::Anchor {
                head_serial: 0,
                head_hash: digest(b"ok"),
            }
        },
        |x| {
            x.provenance = Provenance::Anchor {
                head_serial: 2,
                head_hash: String::new(),
            }
        },
        |x| {
            x.provenance = Provenance::Anchor {
                head_serial: u64::MAX,
                head_hash: digest(b"ok"),
            }
        },
    ];
    for mutate in mutations {
        let mut bad = entry.clone();
        mutate(&mut bad);
        assert!(bad.validate(&scope(), 3).is_err(), "{bad:?}");
    }
    assert!(entry.validate(&scope(), 0).is_err());
    let mut invalid_scope = scope();
    invalid_scope.tenant = 0;
    assert!(entry.validate(&invalid_scope, 3).is_err());
    let mutations: [fn(&mut HistoryEntry); 4] = [
        |x| x.source_revision = 3,
        |x| x.publication.head_serial = 4,
        |x| x.time = TimeEvidence::Member {},
        |x| {
            x.provenance = Provenance::Anchor {
                head_serial: 1,
                head_hash: digest(b"ok"),
            }
        },
    ];
    for mutate in mutations {
        let mut bad = anchor();
        mutate(&mut bad);
        assert!(bad.validate(&scope(), 3).is_err());
    }
    assert!(anchor().validate(&scope(), 4).is_err());
}

#[test]
fn time_evidence_requires_original_source_and_accepted_publication() {
    let mut entry = group(1, 1).remove(0);
    entry.time = TimeEvidence::Open {
        before: sample(90, 110),
    };
    entry.validate(&scope(), 3).unwrap();
    assert!(entry.time.source_matches(Some(&source())));
    assert!(!entry.time.source_matches(None));
    let mut changed_source = source();
    changed_source.epoch += 1;
    assert!(!entry.time.source_matches(Some(&changed_source)));
    entry.time = sealed(&entry);
    entry.validate(&scope(), 3).unwrap();
    assert!(entry.time.source_matches(Some(&source())));
    assert!(TimeEvidence::Unavailable {}.source_matches(None));
    assert!(TimeEvidence::Member {}.source_matches(None));
    for change in 0..11 {
        let mut bad = entry.clone();
        if let TimeEvidence::Sealed {
            before,
            after,
            accepted,
        } = &mut bad.time
        {
            match change {
                0 => before.epoch = 0,
                1 => before.token.clear(),
                2 => before.source_digest.clear(),
                3 => before.lower_ns = 111,
                4 => after.epoch += 1,
                5 => after.source_digest = digest(b"other-source"),
                6 => {
                    before.lower_ns = 121;
                    before.upper_ns = 122;
                }
                7 => accepted.head_serial = 1,
                8 => accepted.head_hash.clear(),
                9 => accepted.etag_digest.clear(),
                _ => accepted.index_root.clear(),
            }
        }
        assert!(bad.validate(&scope(), 3).is_err(), "{bad:?}");
    }
    let mut other_scope = scope();
    other_scope.database += 1;
    assert!(entry.validate(&other_scope, 3).is_err());
    for change in 0..3 {
        let mut bad = source();
        match change {
            0 => bad.epoch = 0,
            1 => bad.source_digest.clear(),
            _ => bad.profile_digest.clear(),
        }
        assert!(bad.validate().is_err());
    }
    source().validate().unwrap();
}

#[test]
fn history_slot_enforces_the_live_range_policy_and_active_tail() {
    let original = history();
    original.validate(&scope(), 3, 0).unwrap();
    let mut later = original.clone();
    let entries = group(1, 2);
    later.last_sequence = 2;
    later.entries = 3;
    later.last_publication = entries[1].publication.clone();
    later.gross_logical_bytes = 4 * PAGE_SIZE as u64;
    later.time_coverage.unavailable_publications = 2;
    later.validate(&scope(), 13, 2).unwrap();
    later.phase = HistoryPhase::Sealed;
    later.validate(&scope(), 100, 50).unwrap();
    let mutations: [fn(&mut History); 21] = [
        |x| x.version = 2,
        |x| x.epoch = 0,
        |x| x.epoch = 4,
        |x| x.policy_digest.clear(),
        |x| x.first_sequence = 1,
        |x| x.last_sequence = 1,
        |x| x.entries = 0,
        |x| x.entries = 65,
        |x| x.entries = 2,
        |x| x.first_publication.first_sequence = 1,
        |x| x.last_publication.head_serial = 4,
        |x| x.index_root.clear(),
        |x| x.encoded_bytes = 0,
        |x| x.encoded_bytes = x.limits.reserved_index_bytes + 1,
        |x| x.gross_logical_bytes = 1,
        |x| x.gross_logical_bytes = x.limits.max_gross_logical_bytes + PAGE_SIZE as u64,
        |x| x.time_coverage.unavailable_publications = 0,
        |x| x.time_coverage.unavailable_publications = 2,
        |x| {
            x.time_coverage.unavailable_publications = 0;
            x.time_coverage.open_publications = 1;
        },
        |x| {
            x.time_coverage.unavailable_publications = 0;
            x.time_coverage.sealed_publications = 1;
        },
        |x| x.last_publication.members_digest = digest(b"same-serial-different-publication"),
    ];
    for mutate in mutations {
        let mut bad = original.clone();
        mutate(&mut bad);
        assert!(bad.validate(&scope(), 3, 0).is_err(), "{bad:?}");
    }
    assert!(original.validate(&scope(), 3, 1).is_err());
    let mut timed = original;
    timed.time_source = Some(source());
    timed.policy_digest =
        policy_digest(&scope(), &timed.limits, timed.time_source.as_ref()).unwrap();
    timed.time_coverage.unavailable_publications = 0;
    timed.time_coverage.sealed_publications = 1;
    timed.validate(&scope(), 3, 0).unwrap();
    assert!(TimeCoverage {
        open_publications: u32::MAX,
        sealed_publications: 1,
        unavailable_publications: 0
    }
    .publications()
    .is_err());
    assert!(TimeCoverage {
        open_publications: 0,
        sealed_publications: u32::MAX,
        unavailable_publications: 1
    }
    .publications()
    .is_err());
}

#[test]
fn summary_counts_subtree_storage_and_only_publication_tails() {
    let valid_summary = summary();
    valid_summary.validate(64, 32, 1, 65536).unwrap();
    let mut members_only = valid_summary.clone();
    members_only.publications = 0;
    members_only.unavailable_publications = 0;
    members_only.validate(64, 32, 1, 65536).unwrap();
    let mut open = valid_summary.clone();
    open.unavailable_publications = 0;
    open.open_publications = 1;
    open.maximum_lower_ns = Some(999);
    open.validate(64, 32, 1, 65536).unwrap();
    let mut sealed = open.clone();
    sealed.open_publications = 0;
    sealed.minimum_upper_ns = Some(5);
    // Different publication intervals need not be numerically monotone.
    sealed.validate(64, 32, 1, 65536).unwrap();
    let mutations: [fn(&mut Summary); 17] = [
        |x| x.count = 0,
        |x| x.count = 33,
        |x| x.count = 3,
        |x| x.min_sequence = 3,
        |x| x.max_sequence = 65,
        |x| x.nodes = 0,
        |x| x.nodes = 2,
        |x| x.encoded_bytes = 0,
        |x| x.encoded_bytes = 65537,
        |x| x.gross_bytes = 1,
        |x| x.gross_bytes = 3 * MAX_PAGES as u64 * PAGE_SIZE as u64,
        |x| x.publications = 3,
        |x| x.open_publications = 2,
        |x| x.unavailable_publications = 2,
        |x| x.minimum_upper_ns = Some(0),
        |x| x.maximum_lower_ns = Some(0),
        |x| x.unavailable_publications = 0,
    ];
    for mutate in mutations {
        let mut bad = valid_summary.clone();
        mutate(&mut bad);
        assert!(bad.validate(64, 32, 1, 65536).is_err(), "{bad:?}");
    }
    assert!(valid_summary.validate(63, 32, 1, 65536).is_err());
    assert!(valid_summary.validate(64, 65, 1, 65536).is_err());
}

#[test]
fn physical_leaf_order_accepts_wrap_and_rejects_alias_or_wrong_coordinate() {
    let mut entries = group(64, 2);
    entries.extend(group(3, 1));
    let node = HistoryIndex::Leaf {
        version: 1,
        epoch: 3,
        capacity: 64,
        coordinate: 0,
        entries,
    };
    node.validate(&scope()).unwrap();
    assert_eq!(node.identity(), (1, 3, 64, 0, 0));
    for change in 0..8 {
        let mut bad = node.clone();
        if let HistoryIndex::Leaf {
            version,
            epoch,
            capacity,
            coordinate,
            entries,
        } = &mut bad
        {
            match change {
                0 => *version = 2,
                1 => *epoch = 0,
                2 => *capacity = 63,
                3 => *coordinate = 2,
                4 => entries.clear(),
                5 => entries.reverse(),
                6 => entries.push(group(67, 1).remove(0)),
                _ => *entries = group(32, 1),
            }
        }
        assert!(bad.validate(&scope()).is_err(), "{bad:?}");
    }
    let huge = HistoryIndex::Leaf {
        version: 1,
        epoch: 3,
        capacity: 64,
        coordinate: 0,
        entries: vec![group(1, 1).remove(0); 128],
    };
    assert!(huge.frame_bytes(&scope()).unwrap() > MAX_LEAF_BYTES);
    assert!(huge.validate(&scope()).is_err());
}

#[test]
fn internal_nodes_bind_the_fixed_level_and_child_coordinate_summaries() {
    let original = branch();
    original.validate(&scope()).unwrap();
    let HistoryIndex::Branch { children, .. } = &original else {
        unreachable!()
    };
    let mut root_child = children[0].clone();
    root_child.summary.nodes = 2;
    root_child.summary.encoded_bytes = 5000;
    let root = HistoryIndex::Root {
        version: 1,
        epoch: 3,
        capacity: 64,
        coordinate: 0,
        children: vec![root_child],
    };
    root.validate(&scope()).unwrap();
    assert_eq!(root.identity(), (1, 3, 64, 0, 2));
    for node in [&original, &root] {
        for change in 0..7 {
            let mut bad = node.clone();
            match &mut bad {
                HistoryIndex::Branch {
                    coordinate,
                    children,
                    ..
                }
                | HistoryIndex::Root {
                    coordinate,
                    children,
                    ..
                } => match change {
                    0 => *coordinate = 1,
                    1 => children.clear(),
                    2 => children.push(children[0].clone()),
                    3 => children[0].hash.clear(),
                    4 => children[0].coordinate = 2,
                    5 => children[0].summary.nodes = 34,
                    _ => children[0].summary.count = 0,
                },
                _ => unreachable!(),
            }
            assert!(bad.validate(&scope()).is_err(), "{bad:?}");
        }
    }
    let mut wrong_leaf = branch();
    if let HistoryIndex::Branch { children, .. } = &mut wrong_leaf {
        children[0].summary.min_sequence = 32;
        children[0].summary.max_sequence = 33;
    }
    assert!(wrong_leaf.validate(&scope()).is_err());
    let mut wider = root;
    if let HistoryIndex::Root {
        capacity, children, ..
    } = &mut wider
    {
        *capacity = 2048;
        children[0].summary.min_sequence = 1024;
        children[0].summary.max_sequence = 1025;
    }
    assert!(wider.validate(&scope()).is_err());
}

#[test]
fn strict_json_has_required_nullable_fields_and_rejects_unknown_variant_fields() {
    let wire = serde_json::to_value(history()).unwrap();
    assert_eq!(wire["time_source"], Value::Null);
    let mut absent = wire.clone();
    absent.as_object_mut().unwrap().remove("time_source");
    assert!(serde_json::from_value::<History>(absent).is_err());
    assert_eq!(serde_json::from_value::<History>(wire).unwrap(), history());
    for field in ["minimum_upper_ns", "maximum_lower_ns"] {
        let mut value = serde_json::to_value(summary()).unwrap();
        value.as_object_mut().unwrap().remove(field);
        assert!(serde_json::from_value::<Summary>(value).is_err());
    }
    for value in [
        json!({"kind":"member","extra":1}),
        json!({"kind":"unavailable","extra":1}),
        json!({"kind":"future"}),
    ] {
        assert!(serde_json::from_value::<TimeEvidence>(value).is_err());
    }
    let mut value = serde_json::to_value(branch()).unwrap();
    value["extra"] = json!(1);
    assert!(serde_json::from_value::<HistoryIndex>(value).is_err());
    let mut value = serde_json::to_value(anchor()).unwrap();
    value["publication"]["extra"] = json!(1);
    assert!(serde_json::from_value::<HistoryEntry>(value).is_err());
    let mut value = serde_json::to_value(source()).unwrap();
    value["extra"] = json!(1);
    assert!(serde_json::from_value::<TimeSource>(value).is_err());
}

#[test]
fn full_maximal_wire_width_includes_scope_tags_and_twenty_byte_frame() {
    let m = u64::MAX;
    let hash = "f".repeat(64);
    let sample = TimeSample {
        source_digest: hash.clone(),
        epoch: m,
        token: hash.clone(),
        lower_ns: m,
        upper_ns: m,
    };
    let entry = HistoryEntry {
        sequence: m,
        data_root: hash.clone(),
        page_count: MAX_PAGES,
        source_revision: m,
        provenance: Provenance::Commit {
            request_digest: hash.clone(),
            receipt_digest: hash.clone(),
        },
        publication: Publication {
            first_sequence: m,
            last_sequence: m,
            head_serial: m,
            members_digest: hash.clone(),
        },
        time: TimeEvidence::Sealed {
            before: sample.clone(),
            after: sample,
            accepted: AcceptedPublication {
                head_serial: m,
                head_hash: hash.clone(),
                etag_digest: hash.clone(),
                index_root: hash.clone(),
                publication_digest: hash,
            },
        },
    };
    assert_eq!(serde_json::to_vec(&entry).unwrap().len(), 1508);
    let maximal_scope = Scope {
        deployment: m,
        tenant: m,
        database: m,
        incarnation: m,
        generation: m,
    };
    let node = HistoryIndex::Leaf {
        version: 1,
        epoch: m,
        capacity: 65536,
        coordinate: 2047,
        entries: vec![entry; 32],
    };
    let raw = serde_json::to_vec(&json!({"format": 2, "scope": maximal_scope, "payload": {"kind": "history_index", "value": node}})).unwrap();
    assert_eq!(node.frame_bytes(&maximal_scope).unwrap(), raw.len() + 20);
    assert!(raw.len() + 20 < MAX_LEAF_BYTES);
    // Size bounds intentionally use maximum scalar widths, not live authority.
    assert!(node.validate(&maximal_scope).is_err());
    assert!(serde_json::to_vec(&history()).unwrap().len() <= MAX_HISTORY_BYTES);
    assert!(serde_json::to_vec(&source()).unwrap().len() <= MAX_TIME_SOURCE_BYTES);
}

#[test]
fn head11_requires_history_null_and_all_head10_fields_without_enabling_history() {
    use crate::format::{decode_head, encode_head};
    let (_, _, mut head) = crate::maintenance::tests::configured();
    let legacy = encode_head(&head).unwrap();
    assert!(!serde_json::from_slice::<Value>(&legacy)
        .unwrap()
        .as_object()
        .unwrap()
        .contains_key("history"));
    head.format = 11;
    head.history = Some(None);
    let bytes = encode_head(&head).unwrap();
    assert_eq!(decode_head(&bytes, &head.scope).unwrap(), head);
    let wire: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(wire["history"], Value::Null);
    for field in [
        "history",
        "maintenance",
        "snapshots",
        "snapshot_limits",
        "restore_origin",
    ] {
        let mut bad = wire.clone();
        bad.as_object_mut().unwrap().remove(field);
        assert!(decode_head(&serde_json::to_vec(&bad).unwrap(), &head.scope).is_err());
    }
    let mut bad = wire.clone();
    bad["history"] = serde_json::to_value(history()).unwrap();
    assert!(decode_head(&serde_json::to_vec(&bad).unwrap(), &head.scope).is_err());
    let mut bad = wire;
    bad["format"] = json!(10);
    assert!(decode_head(&serde_json::to_vec(&bad).unwrap(), &head.scope).is_err());
    head.maintenance = None;
    assert!(encode_head(&head).is_err());
}

#[test]
fn ordinary_publication_and_copy_basis_preserve_exact_history_presence() {
    use crate::format::CopyBasis;
    use crate::head_publication::PreparedHead;
    use crate::tests::deadline;
    let (_, database, mut head) = crate::maintenance::tests::configured();
    head.format = 11;
    head.history = Some(None);
    let base = crate::Snapshot {
        head,
        etag: "\"original-head\"".into(),
    };
    let captured = CopyBasis::capture(&base.head);
    assert!(captured.matches(&base.head));
    assert_eq!(
        serde_json::to_value(&captured).unwrap()["history"],
        Value::Null
    );
    let mut absent = captured.clone();
    absent.history = None;
    assert!(!absent.matches(&base.head));
    let mut next = base.head.clone();
    next.head_serial += 1;
    PreparedHead::new(&database, &base, &next, deadline()).unwrap();
    next.history = None;
    assert!(PreparedHead::new(&database, &base, &next, deadline()).is_err());
    next.format = 10;
    assert!(PreparedHead::new(&database, &base, &next, deadline()).is_err());
    next.format = 11;
    next.history = Some(Some(history()));
    assert!(PreparedHead::new(&database, &base, &next, deadline()).is_err());
    let mut changed = base.head.clone();
    changed.history = Some(Some(history()));
    assert!(!captured.matches(&changed));
}

#[test]
fn head11_maintenance_reconfiguration_preserves_format_and_snapshot_family() {
    use crate::maintenance::{ConfigureMaintenance, MaintenanceAdoption};
    use crate::tests::{deadline, replace_head};
    let (objects, database, _) = crate::maintenance::tests::configured();
    replace_head(&objects, &database, |head| {
        head.format = 11;
        head.history = Some(None);
    });
    let before = database.maintenance_status(7, deadline()).unwrap();
    let configured = database
        .maintenance_configure(
            7,
            &ConfigureMaintenance {
                expected_head_serial: before.head_serial,
                expected_policy_epoch: Some(before.maintenance.as_ref().unwrap().policy_epoch),
                policy: crate::maintenance::tests::policy(),
                enabled: true,
                initial_snapshot_limits: None,
                adoption: MaintenanceAdoption::None {},
            },
            deadline(),
        )
        .unwrap();
    assert_eq!(configured.format, 11);
    assert_eq!(configured.history, Some(None));
    assert_eq!(configured.snapshots, before.snapshots);
    assert_eq!(configured.snapshot_limits, before.snapshot_limits);
    let paused = database
        .maintenance_pause(
            7,
            configured.head_serial,
            configured.maintenance.as_ref().unwrap().policy_epoch,
            deadline(),
        )
        .unwrap();
    assert_eq!(paused.format, 11);
    assert_eq!(paused.history, Some(None));
    assert!(!paused.maintenance.as_ref().unwrap().enabled);
    assert_eq!(database.maintenance_status(7, deadline()).unwrap(), paused);
}

#[test]
fn head11_cleanup_room_adds_exactly_one_future_abandon_to_maintenance_debt() {
    let (_, _, mut head) = crate::maintenance::tests::configured();
    head.format = 11;
    head.history = Some(None);
    head.head_serial = u64::MAX - 3;
    assert!(crate::maintenance_validation::room(&head));
    head.history = Some(Some(history()));
    assert!(!crate::maintenance_validation::room(&head));
    head.head_serial -= 1;
    assert!(crate::maintenance_validation::room(&head));
    // The room calculation can reserve for future consumers, but this stage
    // still refuses non-null history at the authoritative HEAD decoder.
    assert!(head.validate().is_err());
}

fn history_frame(metadata: &[u8], raw: &[u8]) -> Vec<u8> {
    let mut frame = b"SCAPOBJ2".to_vec();
    frame.extend_from_slice(&(metadata.len() as u32).to_le_bytes());
    frame.extend_from_slice(&(raw.len() as u64).to_le_bytes());
    frame.extend_from_slice(metadata);
    frame.extend_from_slice(raw);
    frame
}

#[test]
fn formal_history_frames_roundtrip_and_bound_the_original_padded_json() {
    use crate::format::{decode_object, encode_object, Envelope, Payload};
    let leaf = HistoryIndex::Leaf {
        version: 1,
        epoch: 3,
        capacity: 64,
        coordinate: 0,
        entries: vec![anchor()],
    };
    let HistoryIndex::Branch { mut children, .. } = branch() else {
        unreachable!()
    };
    children[0].summary.nodes = 2;
    let root = HistoryIndex::Root {
        version: 1,
        epoch: 3,
        capacity: 64,
        coordinate: 0,
        children,
    };
    for index in [leaf, branch(), root] {
        let maximum = index.maximum_frame_bytes();
        let expected_bytes = index.frame_bytes(&scope()).unwrap();
        let envelope = Envelope {
            format: 2,
            scope: scope(),
            payload: Payload::HistoryIndex(index),
        };
        let encoded = encode_object(&envelope).unwrap();
        assert_eq!(encoded.len(), expected_bytes);
        assert_eq!(
            decode_object(&encoded, &scope(), &digest(&encoded)).unwrap(),
            envelope
        );
        let mut metadata = serde_json::to_vec(&envelope).unwrap();
        metadata.resize(maximum - 20, b' ');
        let padded = history_frame(&metadata, &[]);
        assert_eq!(
            decode_object(&padded, &scope(), &digest(&padded)).unwrap(),
            envelope
        );
        metadata.push(b' ');
        let oversized = history_frame(&metadata, &[]);
        assert!(decode_object(&oversized, &scope(), &digest(&oversized)).is_err());
        let with_raw = history_frame(&serde_json::to_vec(&envelope).unwrap(), b"unexpected-raw");
        assert!(decode_object(&with_raw, &scope(), &digest(&with_raw)).is_err());
    }
    let mut invalid = branch();
    if let HistoryIndex::Branch { epoch, .. } = &mut invalid {
        *epoch = 0;
    }
    assert!(encode_object(&Envelope {
        format: 2,
        scope: scope(),
        payload: Payload::HistoryIndex(invalid)
    })
    .is_err());
}
