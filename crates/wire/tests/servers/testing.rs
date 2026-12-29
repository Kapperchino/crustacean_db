use crustacean_wire::{domain::Flag, interface::tester::*};

use crate::{support::*, values::*};

#[test]
fn testing() {
    let mut golden = Golden::load(
        "testing/",
        "servers/testing.txt",
        include_str!("recorded/testing.txt"),
    );
    golden.message("check", reply::<CheckReply>(1));
    golden.answer("checked", CheckReply { passed: Flag::On });
    golden.message("get_metrics", reply::<PerformanceMetrics>(2));
    golden.each_answer("metrics", |size| PerformanceMetrics {
        metrics: many(size, |index| PerformanceMetric {
            name: format!("metric{index}"),
            format: "%.2f".to_owned(),
            value: 3.5 + index as f64,
            averaged: off_at(1, index),
        }),
    });
    golden.message(
        "workload",
        WorkloadInterface {
            setup: stream(4),
            start: stream(5),
            check: stream(6),
            metrics: stream(7),
            stop: stream(8),
        },
    );
    golden.each("start_workload", |size| WorkloadRequest {
        title: text("title"),
        timeout: 9,
        database_ping_delay: 10.5,
        shared_random_number: 11,
        use_database: Flag::On,
        options: many(size, rows),
        client: 12,
        client_count: 13,
        reply: reply(14),
        default_tenant: maybe(size, text("tenant")),
        run_failure_workloads: Flag::Off,
        disabled_failure_workloads: many(size, |index| format!("Workload{index}")),
        ranges_to_check: many(size, key_range),
    });
    golden.message(
        "network",
        NetworkTestRequest {
            key: text("key"),
            reply_size: 15,
            reply: reply(16),
        },
    );
    golden.answer(
        "network_answer",
        NetworkTestReply {
            value: text("value"),
        },
    );
    golden.message(
        "network_stream",
        NetworkTestStreamingRequest { reply: reply(17) },
    );
    golden.each_answer("network_part", |size| NetworkTestStreamingReply {
        acknowledge: maybe(size, uid(19)),
        sequence: 20,
        index: 18,
    });
    golden.finish();
}
