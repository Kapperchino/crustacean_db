use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_native_database::blueprint::Plan;
use crustacean_runtime::{fault::Fault, host::Host};
use crustacean_wire::interface::{
    common::LocalityData,
    proxy::MutationRecord,
    replication::ReplicationPolicy,
    settings::{
        EncryptionKind, EncryptionMode, LogFormat, LogVersion, SpillKind, SpillType, StoreKind,
        StoreType,
    },
};

use crate::suitability::ControllerTrial;

const LOG_POLICY: &[u8] = b"\xff/conf/log_replication_policy";
const CONFIGURATION: &[u8] = b"\xff/conf/";
const ZONE: &[u8] = b"zoneid";
const PROTOCOL: usize = 8;

pub fn encryption(plan: &Plan) -> EncryptionMode {
    let kind = match plan.configuration().numbers.encryption_mode {
        1 => EncryptionKind::DomainAware,
        2 => EncryptionKind::ClusterAware,
        _ => EncryptionKind::Disabled,
    };
    EncryptionMode { kind }
}

pub fn store_type(code: i32) -> StoreType {
    let kind = match code {
        0 => StoreKind::SsdBtreeV1,
        1 => StoreKind::Memory,
        2 => StoreKind::SsdBtreeV2,
        3 => StoreKind::SsdRedwoodV1,
        4 => StoreKind::MemoryRadixTree,
        5 => StoreKind::SsdRocksDbV1,
        6 => StoreKind::SsdShardedRocksDb,
        7 => StoreKind::Absent,
        _ => StoreKind::Undecided,
    };
    StoreType { kind }
}

pub fn store_name(kind: StoreKind) -> &'static str {
    match kind {
        StoreKind::SsdBtreeV1 => "ssd-1",
        StoreKind::Memory => "memory",
        StoreKind::SsdBtreeV2 => "ssd-2",
        StoreKind::SsdRedwoodV1 => "ssd-redwood-1",
        StoreKind::MemoryRadixTree => "memory-radixtree-beta",
        StoreKind::SsdRocksDbV1 => "ssd-rocksdb-v1",
        StoreKind::SsdShardedRocksDb => "ssd-sharded-rocksdb",
        StoreKind::Absent => "none",
        StoreKind::Undecided => "unknown",
    }
}

pub fn log_version(plan: &Plan) -> LogVersion {
    let format = match plan.configuration().numbers.log_version {
        2 => LogFormat::V2,
        3 => LogFormat::V3,
        4 => LogFormat::V4,
        5 => LogFormat::V5,
        6 => LogFormat::V6,
        7 => LogFormat::V7,
        _ => LogFormat::Unset,
    };
    LogVersion { format }
}

pub fn spill_type(plan: &Plan) -> SpillType {
    let kind = match plan.configuration().numbers.log_spill {
        1 => SpillKind::Value,
        2 => SpillKind::Reference,
        _ => SpillKind::Unset,
    };
    SpillType { kind }
}

pub fn log_policy(plan: &Plan) -> ReplicationPolicy {
    let stored = plan.rows().get(LOG_POLICY);
    let stored = stored.and_then(|value| {
        let mut present = value.get(PROTOCOL..).map(Bytes::copy_from_slice)?;
        ReplicationPolicy::read_present(&mut present).ok()
    });
    stored.unwrap_or_else(|| ReplicationPolicy::Across {
        count: plan.configuration().numbers.log_replicas,
        attribute: Bytes::from_static(ZONE),
        each: Box::new(ReplicationPolicy::One),
    })
}

fn is_used(policy: &ReplicationPolicy, name: &Bytes) -> bool {
    match policy {
        ReplicationPolicy::Unset | ReplicationPolicy::One => false,
        ReplicationPolicy::Across {
            attribute, each, ..
        } => attribute == name || is_used(each, name),
        ReplicationPolicy::All(policies) => policies.iter().any(|policy| is_used(policy, name)),
    }
}

pub fn filtered(policy: &ReplicationPolicy, locality: &LocalityData) -> LocalityData {
    let entries = locality.entries.iter();
    LocalityData {
        entries: entries
            .filter(|entry| is_used(policy, &entry.key))
            .cloned()
            .collect(),
    }
}

pub fn obstacle(plan: &Plan, trial: ControllerTrial) -> Option<&'static str> {
    let configuration = plan.configuration();
    let numbers = &configuration.numbers;
    let has_regions = !configuration.regions.is_empty() || numbers.usable_regions > 1;
    match (
        has_regions,
        numbers.backup_workers,
        numbers.encryption_mode,
        trial,
    ) {
        (true, ..) => Some("regions are not led without C++ yet"),
        (false, 1.., ..) => Some("backup workers are not recruited without C++ yet"),
        (false, _, 1.., ControllerTrial::Refused | ControllerTrial::Elections) => {
            Some("encryption at rest needs --unproven-controller everything")
        }
        (false, ..) => None,
    }
}

pub fn cleared(mutation: &MutationRecord) -> Option<KeyRange> {
    match mutation.kind {
        MutationRecord::CLEAR_RANGE => {
            KeyRange::new(mutation.first.clone(), mutation.second.clone()).ok()
        }
        _ => None,
    }
}

pub fn amended(host: &impl Host, plan: &Plan, mutations: &[MutationRecord]) -> Result<Plan, Fault> {
    let mut rows = plan.rows().clone();
    mutations.iter().for_each(|mutation| match mutation.kind {
        MutationRecord::SET if mutation.first.starts_with(CONFIGURATION) => {
            rows.insert(mutation.first.clone(), mutation.second.clone());
        }
        _ => cleared(mutation)
            .into_iter()
            .for_each(|range| rows.retain(|key, _| !range.contains(key))),
    });
    let rows: Vec<(Bytes, Bytes)> = rows.into_iter().collect();
    plan.renewed(host, &rows)
}
