use std::{collections::BTreeSet, fmt::Display};

use crustacean_core::address::Address;
use crustacean_encryption::json::Json;
use crustacean_runtime::host::Host;
use crustacean_transport::station::{Availability, Correspondent, Latency};

use crate::database::NativeDatabase;

const PROTOCOL_BITS: u64 = 0x0FFF_FFFF_FFFF_FFFF;

fn text(text: impl ToString) -> Json {
    Json::Text(text.to_string().into_bytes())
}

fn texts<T: Display>(places: &[T]) -> Json {
    Json::Array(places.iter().map(text).collect())
}

fn number(number: impl Into<i128>) -> Json {
    Json::Integer(number.into())
}

pub fn protocol_text(version: u64) -> String {
    format!("{:x}", version & PROTOCOL_BITS)
}

fn connection(database: &NativeDatabase, address: Address) -> (Availability, Json) {
    let network = database.network();
    let availability = network.failures().of_address(address);
    let peer = network.station().peer(address);
    let is_connected = peer.as_ref().map(|peer| peer.standing().connected.get());
    let status = match (availability, is_connected) {
        (Availability::Failed, _) => "failed",
        (Availability::Available, None) => "disconnected",
        (Availability::Available, Some(true)) => "connected",
        (Availability::Available, Some(false)) => "connecting",
    };
    let known = Json::object([("Address", text(address)), ("Status", text(status))]);
    let now = database.host().now();
    let described = match peer {
        None => known,
        Some(peer) => {
            let (standing, logged) = (peer.standing(), peer.logged());
            let connected_at = standing.connected_at.get();
            let sampled_from = match logged.at.get() > 0.0 {
                true => logged.at.get(),
                false => connected_at,
            };
            let pings = peer.latencies(Latency::Ping).population;
            let protocol = peer.protocol();
            known
                .with("BytesReceived", Some(number(standing.received.get())))
                .with("BytesSampleTime", Some(Json::Real(now - sampled_from)))
                .with("BytesSent", Some(number(standing.sent.get())))
                .with("Compatible", Some(Json::Boolean(standing.compatible.get())))
                .with(
                    "ConnectFailedCount",
                    Some(number(peer.attempts().failed.get())),
                )
                .with("LastConnectTime", Some(Json::Real(now - connected_at)))
                .with("PingCount", Some(number(pings)))
                .with("PingTimeoutCount", Some(number(logged.timeouts.get())))
                .with(
                    "ProtocolVersion",
                    protocol.map(|protocol| text(protocol_text(protocol.0))),
                )
        }
    };
    (availability, described.sorted())
}

pub fn client_report(database: &NativeDatabase) -> Json {
    let record = database.record();
    let cluster = record.cluster();
    let coordinators = cluster.coordinators();
    let info = database.directory();
    let info = info.as_ref();
    let primary = |stream| database.host().place(stream).contact.primary;
    let versions = info.iter().flat_map(|info| &info.grv_proxies);
    let versions: Vec<Address> = versions
        .map(|proxy| primary(&proxy.get_read_version))
        .collect();
    let commits = info.iter().flat_map(|info| &info.commit_proxies);
    let commits: Vec<Address> = commits.map(|proxy| primary(&proxy.commit)).collect();
    let servers = database.atlas().known_servers();
    let everyone: BTreeSet<Address> = cluster
        .addresses()
        .iter()
        .chain(&versions)
        .chain(&commits)
        .chain(servers.iter().map(|(_, address)| address))
        .copied()
        .collect();
    let connections = everyone
        .iter()
        .map(|address| connection(database, *address));
    let (states, connections): (Vec<Availability>, Vec<Json>) = connections.unzip();
    let failed = states
        .iter()
        .filter(|state| **state == Availability::Failed)
        .count();
    let is_healthy = record.consulted().is_some()
        && !coordinators.is_empty()
        && !versions.is_empty()
        && !commits.is_empty()
        && failed == 0;
    let servers = servers
        .iter()
        .map(|(id, address)| Json::object([("Address", text(address)), ("SSID", text(id))]));
    Json::object([
        (
            "ClusterID",
            text(info.map(|info| info.cluster_id).unwrap_or_default()),
        ),
        ("CommitProxies", texts(&commits)),
        ("Connections", Json::Array(connections)),
        ("Coordinators", texts(&coordinators)),
        ("GrvProxies", texts(&versions)),
        ("Healthy", Json::Boolean(is_healthy)),
        ("NumConnectionsFailed", number(failed as i64)),
        ("StorageServers", Json::Array(servers.collect())),
    ])
    .with("CurrentCoordinator", record.consulted().map(text))
    .sorted()
}
