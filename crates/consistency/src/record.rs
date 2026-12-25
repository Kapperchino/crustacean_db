use bytes::Bytes;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Switch {
    On,
    #[default]
    Off,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Restart {
    FromTheStart,
    #[default]
    WhereLeftOff,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ScanRecord {
    pub switch: Switch,
    pub restart: Restart,
    pub ceiling: i64,
    pub target_interval: i64,
    pub previous_bytes: i64,
    pub progress: Bytes,
    pub round_started: f64,
    pub round_finished: f64,
    pub round_duration: f64,
    pub finished_rounds: i32,
}
