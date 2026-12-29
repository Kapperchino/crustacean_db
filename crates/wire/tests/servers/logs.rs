use crustacean_core::version::Version;
use crustacean_wire::{
    domain::Flag,
    interface::{common::Void, log::*},
};

use crate::{support::*, values::*};

fn peeked(size: usize) -> TLogPeekReply {
    TLogPeekReply {
        messages: text("messages"),
        end: Version(1),
        popped: maybe(size, Version(2)),
        max_known: Version(3),
        minimum_known_committed: Version(4),
        begin: maybe(size, Version(5)),
        only_spilled: Flag::On,
    }
}

#[test]
fn logs() {
    let mut golden = Golden::load(
        "logs/",
        "servers/logs.txt",
        include_str!("recorded/logs.txt"),
    );
    golden.each("tlog", tlog);
    let log = tlog(1);
    golden.answer(
        "tlog_endpoints",
        endpoints([
            log.pop(),
            log.commit(),
            log.lock(),
            log.get_queuing_metrics(),
            log.confirm_running(),
            log.wait_failure(),
            log.recovery_finished(),
            log.disable_pop(),
            log.enable_pop(),
            log.snapshot(),
            log.peek_stream(),
            log.track_recovery(),
            log.set_cluster_recovery_version(),
        ]),
    );
    golden.message("wait_failure", reply::<Void>(6));
    golden.message("lock", reply::<TLogLockResult>(7));
    golden.each_answer("locked", |size| TLogLockResult {
        end: Version(8),
        known_committed: Version(9),
        retired_unknown_versions: many(size, |index| RetiredUnknownVersion {
            version: Version(10 + index as i64),
            count: -11 - index as i32,
        }),
        id: uid(14),
        unknown_committed: many(size, |index| UnknownCommittedVersions {
            version: Version(12 + index as i64),
            previous: Version(13 + index as i64),
            logs: many(index, |log| 500 + log as u16),
        }),
        log: uid(15),
    });
    golden.message(
        "recovery_finished",
        TLogRecoveryFinishedRequest { reply: reply(16) },
    );
    golden.each("confirm_running", |size| TLogConfirmRunningRequest {
        debug_id: maybe(size, uid(17)),
        reply: reply(18),
    });
    golden.each_answer("peeked", peeked);
    golden.each("peek", |size| TLogPeekRequest {
        begin: Version(19),
        tag: tag(-2, 520),
        return_if_blocked: Flag::On,
        only_spilled: Flag::Off,
        sequence: maybe(
            size,
            PeekSequence {
                peeker: uid(20),
                number: 21,
            },
        ),
        reply: reply(22),
    });
    golden.each_answer("peek_streamed", |size| TLogPeekStreamReply {
        acknowledge: maybe(size, uid(23)),
        sequence: 24,
        peeked: peeked(size),
    });
    golden.message(
        "peek_stream",
        TLogPeekStreamRequest {
            begin: Version(25),
            tag: tag(2, 526),
            return_if_blocked: Flag::On,
            byte_limit: 27,
            reply: reply(28),
        },
    );
    golden.message(
        "pop",
        TLogPopRequest {
            to: Version(29),
            durable_known_committed: Version(30),
            tag: tag(-8, 531),
            reply: reply(32),
        },
    );
    golden.answer(
        "committed",
        TLogCommitReply {
            version: Version(33),
        },
    );
    golden.each("commit", |size| TLogCommitRequest {
        previous_version: Version(35),
        version: Version(36),
        known_committed: Version(37),
        minimum_known_committed: Version(38),
        messages: text("messages"),
        reply: reply(42),
        debug_id: maybe(size, uid(41)),
        log_count: 540,
        span: span(),
        sequencer_previous_version: Version(39),
        logs: many(size, |index| 534 + index as u16),
    });
    golden.message(
        "get_queuing_metrics",
        TLogQueuingMetricsRequest { reply: reply(43) },
    );
    golden.answer(
        "queuing_metrics",
        TLogQueuingMetricsReply {
            local_time: 44.5,
            instance: 45,
            bytes_durable: 46,
            bytes_input: 47,
            storage: StorageBytes {
                free: 48,
                total: 49,
                used: 50,
                available: 51,
            },
            version: Version(52),
        },
    );
    golden.each("disable_pop", |size| TLogDisablePopRequest {
        snapshot: uid(53),
        reply: reply(55),
        debug_id: maybe(size, uid(54)),
    });
    golden.each("enable_pop", |size| TLogEnablePopRequest {
        snapshot: uid(56),
        reply: reply(58),
        debug_id: maybe(size, uid(57)),
    });
    golden.message(
        "snapshot",
        TLogSnapshotRequest {
            reply: reply(60),
            command: text("payload"),
            snapshot: uid(59),
            role: text("log"),
        },
    );
    golden.message(
        "track_recovery",
        TrackTLogRecoveryRequest {
            oldest_generation_recover_at: Version(61),
            reply: reply(62),
        },
    );
    golden.answer(
        "recovery_tracked",
        TrackTLogRecoveryReply {
            oldest_unrecovered_start: Version(63),
        },
    );
    golden.message(
        "set_cluster_recovery_version",
        SetClusterRecoveryVersionRequest {
            recovery_version: Version(64),
            reply: reply(65),
        },
    );
    golden.each("backup_worker", backup_worker);
    golden.each("log_set", log_set);
    golden.each("old_logs", old_logs);
    golden.each("log_system", log_system);
    golden.finish();
}
