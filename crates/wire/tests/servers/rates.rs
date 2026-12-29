use crustacean_core::version::Version;
use crustacean_wire::{
    domain::Flag,
    interface::{
        proxy::{TagThrottle, ThrottleLimits},
        ratekeeper::*,
    },
};

use crate::{support::*, values::*};

const PRIORITIES: [TransactionPriority; 3] = [
    TransactionPriority::Batch,
    TransactionPriority::Default,
    TransactionPriority::Immediate,
];

fn health(size: usize) -> HealthMetrics {
    HealthMetrics {
        worst_storage_queue: 1,
        worst_storage_durability_lag: 3,
        worst_log_queue: 5,
        tps_limit: 6.5,
        batch_limited: Flag::On,
        storage: many(size, |index| ServerHealth {
            server: uid(11 + index as u64),
            health: StorageHealth {
                storage_queue: 7 + index as i64,
                durability_lag: 8 + index as i64,
                disk_usage: 9.5 + index as f64,
                cpu_usage: 10.5 + index as f64,
            },
        }),
        log_queues: many(size, |index| LogQueue {
            log: uid(14 + index as u64),
            bytes: 17 + index as i64,
        }),
        limiting_storage_queue: 2,
        limiting_storage_durability_lag: 4,
    }
}

#[test]
fn rates() {
    let mut golden = Golden::load(
        "rates/",
        "servers/rates.txt",
        include_str!("recorded/rates.txt"),
    );
    golden.each("ratekeeper", ratekeeper);
    golden.each_answer("rate_info", |size| RateInfoReply {
        transaction_rate: 18.5,
        batch_transaction_rate: 19.5,
        lease_duration: 20.5,
        health: health(size),
        client_throttles: maybe(
            size,
            many(size, |priority| PriorityThrottles {
                priority: PRIORITIES[priority],
                throttles: hashed(priority, |index| TagThrottle {
                    tag: numbered("tag", index),
                    limits: ThrottleLimits {
                        tps_rate: 21.5 + index as f64,
                        expiration: 32.0 + index as f64,
                    },
                }),
            }),
        ),
        proxy_throttles: maybe(
            size,
            hashed(size, |index| TagRate {
                tag: numbered("tag", index),
                rate: 22.5 + index as f64,
            }),
        ),
    });
    golden.each("get_rate_info", |size| RateInfoRequest {
        requester: uid(23),
        released_transactions: 24,
        released_batch_transactions: 25,
        version: Version(26),
        throttled_tags: hashed(size, |index| ThrottledTagCount {
            tag: numbered("tag", index),
            count: 27 + index as u64,
        }),
        detailed: Flag::On,
        reply: reply(30),
    });
    golden.message(
        "halt_ratekeeper",
        HaltRatekeeperRequest {
            requester: uid(31),
            reply: reply(32),
        },
    );
    golden.each("report_commit_costs", |size| ReportCommitCostsRequest {
        costs: hashed(size, |server| ServerCommitCosts {
            server: uid(33 + server as u64),
            tags: hashed(server, |index| TagCommitCost {
                tag: numbered("tag", index),
                cost: CommitCost {
                    operations: 36 + index as i32,
                    cost: 39 + index as u64,
                },
            }),
        }),
        reply: reply(42),
    });
    golden.each_streamed("health_streamed", health);
    golden.finish();
}
