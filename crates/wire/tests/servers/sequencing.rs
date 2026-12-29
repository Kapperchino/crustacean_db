use crustacean_core::{tag::Locality, version::Version};
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::{TagCommit, VersionVector},
        master::*,
        proxy::*,
        resolver::*,
    },
};

use crate::{support::*, values::*};

fn state_transaction(index: usize) -> StateTransaction {
    StateTransaction {
        committed: off_at(1, index),
        mutations: mutations(2 * index),
        tenants: maybe(index, many(index, |at| 500 + at as i64)),
    }
}

fn transaction(index: usize) -> CommitTransaction {
    CommitTransaction {
        read_conflicts: many(index, key_range),
        write_conflicts: many(index + 1, key_range),
        mutations: mutations(3),
        read_snapshot: Version(1000 + index as i64),
        report_conflicting_keys: on_at(1, index),
        lock_aware: off_at(1, index),
        span: maybe(index, span()),
        tenants: None,
    }
}

fn tagged_versions(size: usize, first: u16, step: i64) -> LiveCommittedVersionReply {
    let version = |index: usize| Version(1000 + step * index as i64);
    LiveCommittedVersionReply {
        debug_id: None,
        version: Version(1),
        locked: Flag::Off,
        metadata_version: None,
        minimum_known_committed: Version(2),
        version_vector: VersionVector {
            newest: size.checked_sub(1).map_or(Version(-1), version),
            commits: many(size, |index| TagCommit {
                tag: tag(index as i8 / 2 - 1, first + index as u16),
                version: version(index),
            }),
        },
    }
}

#[test]
fn sequencing() {
    let mut golden = Golden::load(
        "sequencing/",
        "servers/sequencing.txt",
        include_str!("recorded/sequencing.txt"),
    );
    golden.each("master", master);
    golden.answer(
        "master_endpoints",
        endpoints([
            master(0).get_commit_version(),
            master(0).get_live_committed_version(),
            master(0).report_live_committed_version(),
            master(0).update_recovery_data(),
        ]),
    );
    golden.message(
        "change_coordinators",
        ChangeCoordinatorsRequest {
            connection: text("description:id@127.0.0.1:4500"),
            reply: reply(3),
            master: uid(2),
        },
    );
    golden.message(
        "get_commit_version",
        GetCommitVersionRequest {
            request_number: 4,
            most_recent_processed_request: 5,
            proxy: uid(6),
            reply: reply(7),
            span: span(),
        },
    );
    golden.each_answer("commit_version", |size| GetCommitVersionReply {
        resolver_changes: many(size, |index| ResolverMove {
            range: key_range(index),
            destination: 11 + index as i32,
        }),
        resolver_changes_version: Version(12),
        version: Version(8),
        previous_version: Version(9),
        request_number: 10,
    });
    golden.answer("previous_log_commit", PreviousCommitVersionReply {});
    golden.each("update_recovery_data", |size| UpdateRecoveryDataRequest {
        recovery_transaction_version: Version(13),
        last_epoch_end: Version(14),
        commit_proxies: many(size, commit_proxy),
        resolvers: many(size, resolver),
        version_epoch: maybe(size, 15),
        reply: reply(16),
        primary_locality: Locality(-4),
    });
    golden.each("report_committed_version", |size| {
        ReportCommittedVersionRequest {
            version: Version(17),
            locked: Flag::On,
            metadata_version: maybe(size, text("metadata")),
            minimum_known_committed: Version(18),
            previous_version: maybe(size, Version(19)),
            written_tags: maybe(size, tags(size)),
            reply: reply(20),
        }
    });
    golden.each("get_live_committed_version", |size| {
        LiveCommittedVersionRequest {
            debug_id: maybe(size, uid(21)),
            reply: reply(23),
            span: span(),
            max_version: Version(22),
        }
    });
    golden.each_answer("live_committed_version", |size| LiveCommittedVersionReply {
        debug_id: maybe(size, uid(24)),
        version: Version(25),
        locked: Flag::On,
        metadata_version: maybe(size, text("metadata")),
        minimum_known_committed: Version(26),
        version_vector: VersionVector::at(Version(27)),
    });
    golden.each_answer("tagged_versions", |size| tagged_versions(size, 300, 1));
    [1, 300, 70_000, 5_000_000_000]
        .iter()
        .enumerate()
        .for_each(|(index, step)| {
            let name = format!("version_steps/{index}");
            golden.answer(&name, tagged_versions(4, 7, *step));
        });
    golden.each("resolver", resolver);
    golden.each("resolve_batch", |size| ResolveBatchRequest {
        previous_version: Version(28),
        version: Version(29),
        last_received_version: Version(30),
        transactions: many(size, transaction),
        state_transactions: many(size, |index| 31 + index as i32),
        reply: reply(33),
        debug_id: maybe(size, uid(32)),
        written_tags: tags(size),
        span: span(),
    });
    golden.each_answer("resolved_batch", |size| ResolveBatchReply {
        committed: many(size, |index| 1 + index as u8),
        state_mutations: many(size, |version| many(version, state_transaction)),
        debug_id: maybe(size, uid(34)),
        conflicting_ranges: many(size, |version| ConflictingRanges {
            transaction: 35 + version as i32,
            ranges: many(version, |index| 36 + index as i32),
        }),
        private_mutations: many(size, |index| numbered("private", index)),
        private_mutation_count: 37,
        previous_log_commits: hashed(size, |index| PreviousLogCommit {
            log: 38 + index as u16,
            version: Version(39 + index as i64),
        }),
        written_tags: tags(size),
    });
    golden.message(
        "get_resolution_metrics",
        ResolutionMetricsRequest { reply: reply(40) },
    );
    golden.answer("resolution_metrics", ResolutionMetricsReply { value: 41 });
    golden.message(
        "resolution_split",
        ResolutionSplitRequest {
            range: key_range(0),
            offset: 42,
            front: Flag::On,
            reply: reply(43),
        },
    );
    golden.answer(
        "resolution_halved",
        ResolutionSplitReply {
            key: text("middle"),
            used: 44,
        },
    );
    golden.each("transaction_state", |size| TransactionStateRequest {
        rows: rows(size),
        sequence: 45,
        last: Flag::On,
        broadcast: many(size, reachable),
        reply: reply(46),
    });
    golden.finish();
}
