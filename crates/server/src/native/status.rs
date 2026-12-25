use std::{
    net::SocketAddr,
    time::{SystemTime, UNIX_EPOCH},
};

use crustacean_core::system::{COORDINATORS, DATABASE_LOCKED, GENERATION};
use crustacean_wire::{greeting::ProtocolVersion, uid::Uid};
use serde_json::{Value, json};

use crate::{native::cluster::Cluster, service::Moment};

const COMPATIBLE_VERSION: &str = "7.3.63";
const ROLES: [&str; 8] = [
    "coordinator",
    "cluster_controller",
    "master",
    "grv_proxy",
    "commit_proxy",
    "resolver",
    "log",
    "storage",
];

fn lock_state(moment: &Moment) -> Value {
    match moment.snapshot.get(DATABASE_LOCKED) {
        None => json!({ "locked": false }),
        Some(lock) => json!({
            "locked": true,
            "lock_uid": lock.last_chunk().map(|id| Uid::from_bytes(*id).to_string()),
        }),
    }
}

fn generation(moment: &Moment) -> u64 {
    moment
        .snapshot
        .get(GENERATION)
        .and_then(|generation| generation.first_chunk())
        .map_or(0, |generation| u64::from_le_bytes(*generation))
}

fn connection_string(moment: &Moment) -> String {
    moment
        .snapshot
        .get(COORDINATORS)
        .map(|coordinators| String::from_utf8_lossy(coordinators).into_owned())
        .unwrap_or_default()
}

pub fn document(moment: &Moment, cluster: &Cluster, address: SocketAddr) -> String {
    let id = cluster.id().to_string();
    let bytes = moment.snapshot.measure().0;
    let roles: Vec<_> = ROLES.iter().map(|role| json!({ "role": role })).collect();
    let locality = json!({ "machineid": id, "processid": id, "zoneid": id });
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs());
    json!({
        "cluster_controller_timestamp": now,
        "connection_string": connection_string(moment),
        "database_available": true,
        "database_lock_state": lock_state(moment),
        "full_replication": true,
        "generation": generation(moment),
        "protocol_version": format!("{:x}", ProtocolVersion::PLAIN.0),
        "recovery_state": {
            "name": "fully_recovered",
            "description": "Recovery complete.",
            "active_generations": 1,
        },
        "configuration": {
            "redundancy_mode": "single",
            "storage_engine": "memory",
            "coordinators_count": 1,
            "commit_proxies": 1,
            "grv_proxies": 1,
            "resolvers": 1,
            "logs": 1,
            "usable_regions": 1,
            "excluded_servers": [],
        },
        "data": {
            "state": {
                "healthy": true,
                "name": "healthy",
                "description": "",
                "min_replicas_remaining": 1,
            },
            "moving_data": {
                "in_flight_bytes": 0,
                "in_queue_bytes": 0,
                "total_written_bytes": 0,
            },
            "partitions_count": 1,
            "total_kv_size_bytes": bytes,
        },
        "fault_tolerance": {
            "max_zone_failures_without_losing_availability": 0,
            "max_zone_failures_without_losing_data": 0,
        },
        "processes": {
            &id: {
                "address": address.to_string(),
                "class_source": "command_line",
                "class_type": "unset",
                "excluded": false,
                "locality": locality,
                "machine_id": id,
                "messages": [],
                "roles": roles,
                "version": COMPATIBLE_VERSION,
            },
        },
        "machines": {
            &id: {
                "address": address.ip().to_string(),
                "contributing_workers": 1,
                "excluded": false,
                "locality": locality,
                "machine_id": id,
            },
        },
        "clients": { "count": 0 },
        "incompatible_connections": [],
        "layers": { "_valid": true },
        "messages": [],
    })
    .to_string()
}
