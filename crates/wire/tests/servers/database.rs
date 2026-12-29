use crustacean_core::version::Version;
use crustacean_wire::{
    interface::{coordination::*, database_info::*, master::LifetimeToken, worker::*},
    streaming::Streamed,
};

use crate::{support::*, values::*};

fn latencies(size: usize, first: f64) -> LatencyBands {
    LatencyBands {
        bands: many(size, |index| first + index as f64),
    }
}

fn latency_bands(size: usize) -> LatencyBandConfig {
    LatencyBandConfig {
        read_versions: latencies(size, 0.5),
        reads: ReadLatencyBands {
            latencies: latencies(size, 1.5),
            max_read_bytes: maybe(size, 1),
            max_key_selector_offset: maybe(size, 2),
        },
        commits: CommitLatencyBands {
            latencies: latencies(size, 2.5),
            max_commit_bytes: maybe(size, 3),
        },
    }
}

fn client(size: usize) -> ClientDbInfo {
    ClientDbInfo {
        grv_proxies: many(size, grv_proxy),
        commit_proxies: many(size, commit_proxy),
        id: uid(4),
        forward: maybe(size, text("elsewhere")),
        history: many(size, |index| VersionHistory {
            mutations: mutations(index),
            version: Version(5 + index as i64),
        }),
        tenant_mode: TenantMode { mode: 2 },
        encrypt_key_proxy: maybe(size, encrypt_key_proxy(size)),
        cluster_id: uid(8),
        cluster_type: 2,
        metacluster_name: maybe(size, text("meta")),
    }
}

fn information(size: usize) -> ServerDbInfo {
    ServerDbInfo {
        id: uid(9),
        controller: controller(),
        client: client(size),
        distributor: maybe(size, distributor(size)),
        master: master(size),
        ratekeeper: maybe(size, ratekeeper(size)),
        blob_manager: maybe(size, blob_manager(size)),
        blob_migrator: maybe(size, blob_migrator(size)),
        consistency_scan: maybe(size, consistency_scan(size)),
        resolvers: many(size, resolver),
        recovery_count: 10,
        recovery_state: RecoveryState::AcceptingCommits,
        master_lifetime: LifetimeToken {
            cluster_controller: uid(11),
            count: 12,
        },
        log_system: log_system(size),
        prior_committed_logs: many(size, |index| uid(13 + index as u64)),
        latency_bands: maybe(size, latency_bands(size)),
        generation: 16,
    }
}

#[test]
fn database() {
    let mut golden = Golden::load(
        "database/",
        "servers/database.txt",
        include_str!("recorded/database.txt"),
    );
    golden.each_answer("information", information);
    let unmeasured = ServerDbInfo {
        latency_bands: Some(latency_bands(0)),
        ..information(0)
    };
    golden.answer("unmeasured", unmeasured.clone());
    golden.streamed("unmeasured_streamed", unmeasured);
    golden.each_streamed("streamed", information);
    golden.message(
        "get_information",
        ServerDbInfoRequest {
            known: uid(17),
            reply: reply(18),
        },
    );
    golden.each("update_information", |size| DatabaseInfoRequest {
        information: information(0).streamed(),
        recipients: many(size, reachable),
        reply: reply(19),
    });
    golden.each_answer("missed_endpoints", |size| MissedEndpoints {
        endpoints: many(size, reachable),
    });
    golden.finish();
}
