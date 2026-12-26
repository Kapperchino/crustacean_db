use crustacean_exported::exported;
use crustacean_runtime::coded;
use crustacean_status::settings::{Clock, LogRange, Redundancy, Replicas, separate_stream};

use crate::{memory::Items, status::asked};

struct ReplicationQuestion {
    redundancy: Redundancy,
    regions: Vec<Option<i32>>,
}

coded!(ReplicationQuestion {
    redundancy,
    regions
});

#[exported]
pub unsafe extern "C-unwind" fn crustacean_status_fully_replicated(question: Items<u8>) -> i32 {
    let ReplicationQuestion {
        redundancy,
        regions,
    } = unsafe { asked(&question) };
    let regions: Vec<_> = regions.into_iter().map(Replicas::from).collect();
    redundancy.is_met_by(&regions).into()
}

struct ExemptionQuestion {
    clock: Clock,
    until: i64,
}

coded!(ExemptionQuestion { clock, until });

const EXPIRED: i64 = -1;

#[exported]
pub unsafe extern "C-unwind" fn crustacean_status_exemption(question: Items<u8>) -> i64 {
    let ExemptionQuestion { clock, until } = unsafe { asked(&question) };
    clock.seconds_left(until).unwrap_or(EXPIRED)
}

struct StreamsQuestion {
    logged: Vec<LogRange>,
    shared: Vec<LogRange>,
}

coded!(StreamsQuestion { logged, shared });

const SHARED: i32 = -1;

#[exported]
pub unsafe extern "C-unwind" fn crustacean_status_separate_stream(question: Items<u8>) -> i32 {
    let StreamsQuestion { logged, shared } = unsafe { asked(&question) };
    separate_stream(&logged, &shared).map_or(SHARED, |index| index as i32)
}
