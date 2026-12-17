mod support;
use serde_json::{Value, json};
use std::{
    num::NonZeroU32,
    time::{Duration, SystemTime},
};
use support::{health, key, ready_page};
use wdrr_scheduler_cache::*;
use wdrr_scheduler_core::*;
fn codec(bytes: usize) -> ProjectionCodec {
    ProjectionCodec::new("deployment", CacheEntryLimit::new(bytes).unwrap()).unwrap()
}
fn values() -> Vec<(ProjectionKey, ProjectionValue)> {
    let before = SystemTime::UNIX_EPOCH - Duration::from_nanos(1);
    let after = SystemTime::UNIX_EPOCH + Duration::from_nanos(1);
    let mut h = health(key());
    h.observed_at = before;
    h.partition.pending_count = 9007199254740993;
    h.dispatch_blockers.clear();
    h.partition.max_pending = i64::MAX as u64;
    h.provider_rate_version = i64::MAX as u64;
    let mut p = ready_page();
    p.queues[0].head.as_mut().unwrap().sequence = 9007199254740993;
    let mut result = vec![
        (
            ProjectionKey::ProviderRate(key()),
            ProjectionValue::ProviderRate(ProviderRateSnapshot {
                rate: ProviderRateLimit::new(Duration::from_micros(i64::MAX as u64)).unwrap(),
                version: i64::MAX as u64,
                last_authorized_start_at: Some(before),
                next_slot_at: Some(after),
            }),
        ),
        (
            ProjectionKey::ProviderConcurrency(key()),
            ProjectionValue::ProviderConcurrency(ProviderConcurrencySnapshot {
                max_in_flight: NonZeroU32::new(2).unwrap(),
                max_unstarted: NonZeroU32::new(1).unwrap(),
                in_flight: 3,
                unstarted: 1,
                version: 9007199254740993,
            }),
        ),
        (
            ProjectionKey::UnstartedCapacity(key()),
            ProjectionValue::UnstartedCapacity(UnstartedCapacitySnapshot {
                max_in_flight: NonZeroU32::new(2).unwrap(),
                max_unstarted: NonZeroU32::new(1).unwrap(),
                in_flight: 3,
                unstarted: 1,
                version: 2,
            }),
        ),
        (
            ProjectionKey::PartitionHealth(key()),
            ProjectionValue::PartitionHealth(Box::new(h)),
        ),
        (
            ProjectionKey::ActiveQueues {
                partition: key(),
                page: ActiveQueuePage::new(None, 6).unwrap(),
            },
            ProjectionValue::ActiveQueues(p),
        ),
        (
            ProjectionKey::ActiveQueues {
                partition: key(),
                page: ActiveQueuePage::new(Some(i64::MAX as u64), 1).unwrap(),
            },
            ProjectionValue::ActiveQueues(ActiveQueueSnapshot {
                observed_at: before,
                queues: vec![],
                next_after_ring_position: None,
            }),
        ),
        (
            ProjectionKey::Wake {
                partition: key(),
                limit: EligibilityLimit::new(2).unwrap(),
            },
            ProjectionValue::Wake(PartitionWakeHint {
                observed_at: before,
                sampled_count: 2,
                complete: true,
                next_timed_opportunity_at: Some(after),
            }),
        ),
        (
            ProjectionKey::Wake {
                partition: key(),
                limit: EligibilityLimit::new(3).unwrap(),
            },
            ProjectionValue::Wake(PartitionWakeHint {
                observed_at: before,
                sampled_count: 3,
                complete: false,
                next_timed_opportunity_at: None,
            }),
        ),
    ];
    for scope in [
        UserRateScope::ProviderOnly,
        UserRateScope::TenantGlobal,
        UserRateScope::NamespaceGlobal,
    ] {
        result.push((
            ProjectionKey::UserRate(
                scope.key(&key(), &EffectiveUserId::new("user/á\"\\").unwrap()),
            ),
            ProjectionValue::UserRate(UserRateSnapshot {
                rate: UserRateLimit::new(Duration::from_micros(7)).unwrap(),
                version: 9007199254740993,
                last_authorized_start_at: None,
                next_slot_at: None,
            }),
        ));
    }
    result
}
fn bytes(v: &Value) -> Vec<u8> {
    serde_json::to_vec(v).unwrap()
}
#[test]
fn every_family_roundtrips_wide_fields_exact_times_and_nullable_observations() {
    let codec = codec(CacheEntryLimit::MAX_BYTES);
    for (key, value) in values() {
        let encoded = codec.encode(&key, &value).unwrap();
        assert_eq!(codec.decode(&key, &encoded).unwrap(), value);
        let v: Value = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(v["schema"], 1);
        assert_eq!(v["identity"], codec.identity(&key).unwrap().storage_key());
        if let Some(version) = value.policy_version() {
            assert_eq!(v["value"]["data"]["version"], version.to_string());
        }
    }
    let k = ProjectionKey::PartitionHealth(key());
    let v = ProjectionValue::PartitionHealth(Box::new(health(key())));
    let wire: Value = serde_json::from_slice(&codec.encode(&k, &v).unwrap()).unwrap();
    assert_eq!(
        wire["value"]["data"]["partition"]["user_rate_scope"],
        "provider"
    );
}
#[test]
fn mode_scope_status_and_blocker_enums_roundtrip_without_core_serde_dependencies() {
    let codec = codec(8192);
    let k = ProjectionKey::PartitionHealth(key());
    for mode in [
        PartitionMode::Active,
        PartitionMode::Paused,
        PartitionMode::Draining,
    ] {
        for scope in [
            UserRateScope::ProviderOnly,
            UserRateScope::TenantGlobal,
            UserRateScope::NamespaceGlobal,
        ] {
            for status in [
                CoordinatorStatus::Unowned,
                CoordinatorStatus::Live,
                CoordinatorStatus::Expired,
            ] {
                let mut h = health(key());
                h.partition.mode = mode;
                h.partition.user_rate_scope = scope;
                h.coordinator_status = status;
                if status != CoordinatorStatus::Unowned {
                    h.coordinator_owner = Some(CoordinatorId::new("owner/private").unwrap());
                    h.partition.coordinator_fence =
                        Some(SchedulerFence::new(9007199254740993).unwrap());
                    h.partition.coordinator_expires_at =
                        Some(if status == CoordinatorStatus::Live {
                            SystemTime::UNIX_EPOCH + Duration::from_secs(1)
                        } else {
                            SystemTime::UNIX_EPOCH - Duration::from_secs(1)
                        });
                }
                h.partition.pending_count = 3;
                h.partition.in_flight = 3;
                h.partition.unstarted = 1;
                h.provider_next_slot_at = Some(h.observed_at + Duration::from_secs(1));
                h.dispatch_blockers = vec![
                    PartitionDispatchBlock::ProviderConcurrency,
                    PartitionDispatchBlock::UnstartedCapacity,
                    PartitionDispatchBlock::ProviderRate,
                ];
                if mode == PartitionMode::Paused {
                    h.dispatch_blockers.push(PartitionDispatchBlock::Paused);
                }
                let value = ProjectionValue::PartitionHealth(Box::new(h));
                assert_eq!(
                    codec
                        .decode(&k, &codec.encode(&k, &value).unwrap())
                        .unwrap(),
                    value
                );
            }
        }
    }
}
#[test]
fn byte_bounds_apply_before_parse_and_during_encoding_at_exact_boundary() {
    assert_eq!(CacheEntryLimit::new(0), Err(CacheCodecError::InvalidLimit));
    assert_eq!(
        CacheEntryLimit::new(CacheEntryLimit::MAX_BYTES + 1),
        Err(CacheCodecError::InvalidLimit)
    );
    let (key, value) = values().remove(0);
    let encoded = codec(8192).encode(&key, &value).unwrap();
    assert_eq!(codec(encoded.len()).encode(&key, &value).unwrap(), encoded);
    assert_eq!(
        codec(encoded.len() - 1).encode(&key, &value),
        Err(CacheCodecError::Oversized)
    );
    assert_eq!(
        codec(1).decode(&key, &[0xff, 0xff]),
        Err(CacheCodecError::Oversized)
    );
    assert_eq!(
        codec(8192).decode(&key, &[0xff]),
        Err(CacheCodecError::Malformed)
    );
}
#[test]
fn wrong_namespace_scope_page_budget_or_family_is_never_reused() {
    let c = codec(8192);
    let (key, value) = values().remove(0);
    let encoded = c.encode(&key, &value).unwrap();
    let other =
        ProjectionCodec::new("another-deployment", CacheEntryLimit::new(8192).unwrap()).unwrap();
    assert_eq!(
        other.decode(&key, &encoded),
        Err(CacheCodecError::WrongIdentity)
    );
    let mut wrong = key.clone();
    if let ProjectionKey::ProviderRate(p) = &mut wrong {
        p.provider = ProviderId::new("other").unwrap();
    }
    assert_eq!(
        c.decode(&wrong, &encoded),
        Err(CacheCodecError::WrongIdentity)
    );
    let mut wire: Value = serde_json::from_slice(&encoded).unwrap();
    let wrong_family = ProjectionKey::UserRate(
        UserRateScope::NamespaceGlobal.key(&support::key(), &EffectiveUserId::new("user").unwrap()),
    );
    wire["identity"] = json!(c.identity(&wrong_family).unwrap().storage_key());
    assert_eq!(
        c.decode(&wrong_family, &bytes(&wire)),
        Err(CacheCodecError::InvalidProjection)
    );
    let k = ProjectionKey::Wake {
        partition: support::key(),
        limit: EligibilityLimit::new(1).unwrap(),
    };
    let v = ProjectionValue::Wake(PartitionWakeHint {
        observed_at: SystemTime::UNIX_EPOCH,
        sampled_count: 1,
        complete: true,
        next_timed_opportunity_at: Some(SystemTime::UNIX_EPOCH),
    });
    let encoded = c.encode(&k, &v).unwrap();
    assert_eq!(
        c.decode(
            &ProjectionKey::Wake {
                partition: support::key(),
                limit: EligibilityLimit::new(2).unwrap()
            },
            &encoded
        ),
        Err(CacheCodecError::WrongIdentity)
    );
}
#[test]
fn closed_envelopes_and_typed_fields_reject_corruption_with_sanitized_errors() {
    let c = codec(8192);
    let (key, value) = values().remove(0);
    let encoded = c.encode(&key, &value).unwrap();
    let original: Value = serde_json::from_slice(&encoded).unwrap();
    let mut v = original.clone();
    v["schema"] = json!(2);
    assert_eq!(
        c.decode(&key, &bytes(&v)),
        Err(CacheCodecError::UnsupportedVersion)
    );
    let mut cases = vec![];
    let mut v = original.clone();
    v["private_sql"] = json!("synthetic-private-detail");
    cases.push(v);
    let mut v = original.clone();
    v["value"]["family"] = json!("unknown");
    cases.push(v);
    let mut v = original.clone();
    v["value"]["data"]["actor"] = json!("spoofed");
    cases.push(v);
    for version in [
        json!(1),
        json!("01"),
        json!("+1"),
        json!("18446744073709551616"),
    ] {
        let mut v = original.clone();
        v["value"]["data"]["version"] = version;
        cases.push(v);
    }
    for time in ["-0", "+1", "01", "170141183460469231731687303715884105727"] {
        let mut v = original.clone();
        v["value"]["data"]["next_slot_at"] = json!(time);
        cases.push(v);
    }
    for v in cases {
        let error = c.decode(&key, &bytes(&v)).unwrap_err();
        assert_eq!(error, CacheCodecError::Malformed);
        assert!(!error.to_string().contains("synthetic-private-detail"));
    }
    let duplicate = String::from_utf8(encoded.clone()).unwrap().replacen(
        "\"schema\":1",
        "\"schema\":1,\"schema\":1",
        1,
    );
    assert_eq!(
        c.decode(&key, duplicate.as_bytes()),
        Err(CacheCodecError::Malformed)
    );
    let duplicate = String::from_utf8(encoded).unwrap().replacen(
        "\"version\":",
        "\"version\":\"1\",\"version\":",
        1,
    );
    assert_eq!(
        c.decode(&key, duplicate.as_bytes()),
        Err(CacheCodecError::Malformed)
    );
}
#[test]
fn valid_json_still_requires_projection_invariants_on_encode_and_decode() {
    let c = codec(8192);
    let (key, value) = values().remove(0);
    let mut wire: Value = serde_json::from_slice(&c.encode(&key, &value).unwrap()).unwrap();
    wire["value"]["data"]["version"] = json!("0");
    assert_eq!(
        c.decode(&key, &bytes(&wire)),
        Err(CacheCodecError::InvalidProjection)
    );
    let key = ProjectionKey::PartitionHealth(support::key());
    let mut h = health(support::key());
    h.provider_start_interval = Duration::from_nanos(1);
    assert_eq!(
        c.encode(&key, &ProjectionValue::PartitionHealth(Box::new(h))),
        Err(CacheCodecError::InvalidProjection)
    );
    let key = ProjectionKey::ActiveQueues {
        partition: support::key(),
        page: ActiveQueuePage::new(None, 6).unwrap(),
    };
    let value = ProjectionValue::ActiveQueues(ready_page());
    let mut wire: Value = serde_json::from_slice(&c.encode(&key, &value).unwrap()).unwrap();
    wire["value"]["data"]["queues"][0]["partition"]["provider"] = json!("other");
    assert_eq!(
        c.decode(&key, &bytes(&wire)),
        Err(CacheCodecError::InvalidProjection)
    );
}

#[test]
fn encoded_values_exclude_payload_credentials_and_mutation_token_fields() {
    fn inspect(value: &Value) {
        match value {
            Value::Object(map) => {
                for (name, value) in map {
                    assert!(
                        ![
                            "payload",
                            "payload_bytes",
                            "body",
                            "lease_token",
                            "claim_token",
                            "actor",
                            "credentials"
                        ]
                        .contains(&name.as_str())
                    );
                    inspect(value);
                }
            }
            Value::Array(items) => {
                for value in items {
                    inspect(value);
                }
            }
            _ => {}
        }
    }
    let c = codec(CacheEntryLimit::MAX_BYTES);
    for (key, value) in values() {
        inspect(&serde_json::from_slice::<Value>(&c.encode(&key, &value).unwrap()).unwrap());
    }
}

#[test]
fn malformed_health_and_duplicate_queue_identity_are_not_valid_cache_observations() {
    let c = codec(8192);
    let k = ProjectionKey::PartitionHealth(key());
    for scenario in 0..11 {
        let mut h = health(key());
        match scenario {
            0 => h.partition.max_in_flight = 0,
            1 => h.coordinator_status = CoordinatorStatus::Live,
            2 => {
                h.dispatch_blockers = vec![
                    PartitionDispatchBlock::Paused,
                    PartitionDispatchBlock::Paused,
                ]
            }
            3 => h.partition.pending_count = u64::MAX,
            4 => h.provider_start_interval = Duration::ZERO,
            5 => h.dispatch_blockers.clear(),
            6 => h.partition.mode = PartitionMode::Paused,
            7 => h.partition.in_flight = h.partition.max_in_flight,
            8 => {
                h.partition.in_flight = 1;
                h.partition.unstarted = 1;
            }
            9 => h.provider_next_slot_at = Some(h.observed_at + Duration::from_secs(1)),
            10 => {
                h.partition.pending_count = h.partition.max_pending + 1;
                h.dispatch_blockers.clear();
            }
            _ => unreachable!(),
        }
        assert_eq!(
            c.encode(&k, &ProjectionValue::PartitionHealth(Box::new(h))),
            Err(CacheCodecError::InvalidProjection)
        );
    }
    let v = ProjectionValue::PartitionHealth(Box::new(health(key())));
    let mut wire: Value = serde_json::from_slice(&c.encode(&k, &v).unwrap()).unwrap();
    wire["value"]["data"]["dispatch_blockers"] = json!(["no_pending_work", "provider_rate"]);
    assert_eq!(
        c.decode(&k, &bytes(&wire)),
        Err(CacheCodecError::InvalidProjection)
    );
    wire["value"]["data"]["dispatch_blockers"] = json!(["no_pending_work"]);
    wire["value"]["data"]["coordinator_status"] = json!("live");
    assert_eq!(
        c.decode(&k, &bytes(&wire)),
        Err(CacheCodecError::InvalidProjection)
    );
    let k = ProjectionKey::ActiveQueues {
        partition: key(),
        page: ActiveQueuePage::new(None, 6).unwrap(),
    };
    let v = ProjectionValue::ActiveQueues(ready_page());
    let mut wire: Value = serde_json::from_slice(&c.encode(&k, &v).unwrap()).unwrap();
    wire["value"]["data"]["queues"][1]["effective_user"] =
        wire["value"]["data"]["queues"][0]["effective_user"].clone();
    assert_eq!(
        c.decode(&k, &bytes(&wire)),
        Err(CacheCodecError::InvalidProjection)
    );
}

#[test]
fn enum_labels_cannot_be_replaced_with_objects() {
    let c = codec(8192);
    let health_key = ProjectionKey::PartitionHealth(key());
    let encoded = c
        .encode(
            &health_key,
            &ProjectionValue::PartitionHealth(Box::new(health(key()))),
        )
        .unwrap();
    let original: Value = serde_json::from_slice(&encoded).unwrap();
    for path in [
        "/value/family",
        "/value/data/partition/mode",
        "/value/data/partition/user_rate_scope",
        "/value/data/coordinator_status",
        "/value/data/dispatch_blockers/0",
    ] {
        let mut wire = original.clone();
        let label = wire.pointer_mut(path).unwrap();
        *label = json!({ (label.as_str().unwrap()): null });
        assert_eq!(
            c.decode(&health_key, &bytes(&wire)),
            Err(CacheCodecError::Malformed),
            "{path}"
        );
    }
    let queues_key = ProjectionKey::ActiveQueues {
        partition: key(),
        page: ActiveQueuePage::new(None, 6).unwrap(),
    };
    let encoded = c
        .encode(&queues_key, &ProjectionValue::ActiveQueues(ready_page()))
        .unwrap();
    let mut wire: Value = serde_json::from_slice(&encoded).unwrap();
    wire["value"]["data"]["queues"][0]["head"]["state"] = json!({"pending": null});
    assert_eq!(
        c.decode(&queues_key, &bytes(&wire)),
        Err(CacheCodecError::Malformed)
    );
}

#[test]
fn positional_arrays_cannot_replace_wire_objects() {
    let c = codec(8192);
    for (key, value) in values() {
        let encoded = c.encode(&key, &value).unwrap();
        let mut wire: Value = serde_json::from_slice(&encoded).unwrap();
        let reject = |v: &Value| {
            assert_eq!(c.decode(&key, &bytes(v)), Err(CacheCodecError::Malformed));
        };
        reject(&json!([wire["schema"], wire["identity"], wire["value"]]));
        let mut tagged = wire.clone();
        tagged["value"] = json!([wire["value"]["family"], wire["value"]["data"]]);
        reject(&tagged);

        let data = &mut wire["value"]["data"];
        let positional = |record: &Value, fields: &[&str]| {
            Value::Array(fields.iter().map(|field| record[*field].clone()).collect())
        };
        match value {
            ProjectionValue::ProviderRate(_) | ProjectionValue::UserRate(_) => {
                *data = positional(
                    data,
                    &[
                        "rate",
                        "version",
                        "last_authorized_start_at",
                        "next_slot_at",
                    ],
                );
            }
            ProjectionValue::ProviderConcurrency(_) => {
                *data = positional(
                    data,
                    &[
                        "max_in_flight",
                        "max_unstarted",
                        "in_flight",
                        "unstarted",
                        "version",
                    ],
                );
            }
            ProjectionValue::UnstartedCapacity(_) => {
                *data = positional(
                    data,
                    &[
                        "max_unstarted",
                        "max_in_flight",
                        "unstarted",
                        "in_flight",
                        "version",
                    ],
                );
            }
            ProjectionValue::Wake(_) => {
                *data = positional(
                    data,
                    &[
                        "observed_at",
                        "sampled_count",
                        "complete",
                        "next_timed_opportunity_at",
                    ],
                );
            }
            ProjectionValue::PartitionHealth(_) => {
                let partition = &mut data["partition"]["key"];
                assert!(partition.is_object());
                *partition = positional(partition, &["namespace", "tenant", "provider"]);
            }
            ProjectionValue::ActiveQueues(page) if !page.queues.is_empty() => {
                let head = &mut data["queues"][0]["head"];
                assert!(head.is_object());
                *head = positional(
                    head,
                    &["id", "sequence", "cost", "state", "ready_at", "expires_at"],
                );
            }
            ProjectionValue::ActiveQueues(_) => {
                *data = positional(data, &["observed_at", "queues", "next_after_ring_position"]);
            }
        }
        reject(&wire);
    }
}
