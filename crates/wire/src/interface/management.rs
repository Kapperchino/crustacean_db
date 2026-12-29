use crate::{domain::Flag, interface::configuration::Document, table};

table!(RangeConfiguration = 9193856 => { replication: Option<i32>, team: Option<i32> });

table!(WiggleMetrics = 4728961 => {
    last_wiggle_start: f64,
    last_wiggle_finish: f64,
    wiggle_duration: f64,
    finished_wiggle: i32,
    last_round_start: f64,
    last_round_finish: f64,
    round_duration: f64,
    finished_round: i32,
});

table!(ConsistencyScan = 732125 => {
    enabled: Flag,
    restart: Flag,
    ceiling: i64,
    interval: i64,
    bytes_read: i64,
    last_round_start: f64,
    last_round_finish: f64,
    round_duration: f64,
    finished_rounds: i32,
});

impl Document for ConsistencyScan {}
impl Document for RangeConfiguration {}
impl Document for WiggleMetrics {}
