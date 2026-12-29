use crustacean_wire::{
    domain::Flag,
    interface::{blob_manager::*, consistency_scan::*, distributor::*, proxy::ShardMetrics},
};

use crate::{support::*, values::*};

fn distributing(golden: &mut Golden) {
    golden.each("distributor", distributor);
    golden.message(
        "halt_distributor",
        HaltDataDistributorRequest {
            requester: uid(1),
            reply: reply(2),
        },
    );
    golden.each_answer("metrics", |size| DistributorMetricsReply {
        shards: many(size, |index| ShardMetrics {
            bytes: 3 + index as i64,
            begin: numbered("begin", index),
            bytes_per_ksecond: 4 + index as i64,
        }),
        middle_shard_size: maybe(size, 5),
    });
    golden.message(
        "get_metrics",
        DistributorMetricsRequest {
            range: key_range(0),
            limit: 6,
            reply: reply(7),
            only_middle: Flag::On,
        },
    );
    golden.each("snapshot", |size| DistributorSnapshotRequest {
        command: text("payload"),
        id: uid(8),
        reply: reply(10),
        debug_id: maybe(size, uid(9)),
    });
    golden.answer(
        "exclusion_safety",
        DistributorExclusionSafetyReply { safe: Flag::On },
    );
    golden.each("check_exclusion_safety", |size| {
        DistributorExclusionSafetyRequest {
            exclusions: many(size, exclusion),
            reply: reply(11),
        }
    });
    golden.each("split_range", |size| DistributorSplitRangeRequest {
        split_points: many(size, |index| numbered("point", index)),
        reply: reply(12),
    });
    golden.answer(
        "wiggler_state",
        StorageWigglerStateReply {
            primary: WigglerState::Running,
            remote: WigglerState::Paused,
        },
    );
    golden.message(
        "get_wiggler_state",
        StorageWigglerStateRequest { reply: reply(13) },
    );
    golden.each_answer("tenants_over_quota", |size| TenantsOverQuotaReply {
        tenants: hashed(size, |index| 14 + index as i64),
    });
    golden.message(
        "get_tenants_over_quota",
        TenantsOverQuotaRequest { reply: reply(17) },
    );
}

fn managing(golden: &mut Golden) {
    golden.each("consistency_scan", consistency_scan);
    golden.message(
        "halt_consistency_scan",
        HaltConsistencyScanRequest {
            requester: uid(18),
            reply: reply(19),
        },
    );
    golden.each("blob_manager", blob_manager);
    golden.message(
        "halt_blob_manager",
        HaltBlobManagerRequest {
            requester: uid(20),
            reply: reply(21),
        },
    );
    golden.message(
        "halt_blob_granules",
        HaltBlobGranulesRequest {
            requester: uid(22),
            reply: reply(23),
        },
    );
    golden.answer(
        "blob_exclusion_safety",
        BlobManagerExclusionSafetyReply { safe: Flag::On },
    );
    golden.each("check_blob_exclusion_safety", |size| {
        BlobManagerExclusionSafetyRequest {
            exclusions: many(size, exclusion),
            reply: reply(24),
        }
    });
    golden.answer("blob_blocked", BlobManagerBlockedReply { assignments: 25 });
    golden.message(
        "get_blob_blocked",
        BlobManagerBlockedRequest { reply: reply(26) },
    );
    golden.each("blob_migrator", blob_migrator);
    golden.message(
        "halt_blob_migrator",
        HaltBlobMigratorRequest {
            requester: uid(27),
            reply: reply(28),
        },
    );
}

#[test]
fn distribution() {
    let mut golden = Golden::load(
        "distribution/",
        "servers/distribution.txt",
        include_str!("recorded/distribution.txt"),
    );
    [distributing, managing]
        .iter()
        .for_each(|group| group(&mut golden));
    golden.finish();
}
