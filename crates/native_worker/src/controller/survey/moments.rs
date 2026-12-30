use bytes::Bytes;
use crustacean_backup::local_time::LocalTime;
use crustacean_status::json::Object;
use crustacean_web::utc::Utc;
use crustacean_wire::{
    domain::Flag,
    interface::management::{ConsistencyScan, WiggleMetrics},
};

pub fn in_greenwich(epochs: f64) -> String {
    let thousandths = (1000.0 * epochs.fract()) as i32;
    format!(
        "{}.{thousandths:03} +0000",
        Utc::at(epochs as i64).spelled()
    )
}

pub fn locally(epochs: f64) -> Bytes {
    let moment = LocalTime(epochs as i64).formatted(c"%c");
    moment.unwrap_or_default().into()
}

fn with_moment(document: Object, name: &str, epochs: f64) -> Object {
    document
        .with(format!("{name}_datetime"), in_greenwich(epochs))
        .with(format!("{name}_timestamp"), epochs)
}

pub fn describe_scan(scan: &ConsistencyScan) -> Object {
    let document = Object::default()
        .with("consistency_scan_enabled", scan.enabled == Flag::On)
        .with("restart", scan.restart == Flag::On)
        .with("max_rate", scan.ceiling)
        .with("target_interval", scan.interval)
        .with("bytes_read_prev_round", scan.bytes_read);
    let document = with_moment(document, "last_round_start", scan.last_round_start);
    with_moment(document, "last_round_finish", scan.last_round_finish)
        .with("smoothed_round_seconds", scan.round_duration)
        .with("finished_rounds", scan.finished_rounds)
}

pub fn describe_wiggles(metrics: &WiggleMetrics, state: &str, since: f64) -> Object {
    let document = with_moment(
        Object::default(),
        "last_round_start",
        metrics.last_round_start,
    );
    let document = with_moment(document, "last_round_finish", metrics.last_round_finish)
        .with("smoothed_round_seconds", metrics.round_duration)
        .with("finished_round", metrics.finished_round);
    let document = with_moment(document, "last_wiggle_start", metrics.last_wiggle_start);
    let document = with_moment(document, "last_wiggle_finish", metrics.last_wiggle_finish)
        .with("smoothed_wiggle_seconds", metrics.wiggle_duration)
        .with("finished_wiggle", metrics.finished_wiggle)
        .with("state", state);
    with_moment(document, "last_state_change", since)
}
