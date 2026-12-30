#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct Tuning {
    pub compaction_bytes: i32,
    pub snapshot_bytes: i32,
    pub least_share: f64,
    pub decrease: f64,
    pub adjustment: Adjustment,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Adjustment {
    Fixed,
    Dynamic,
}

#[derive(Clone, Copy, Debug)]
enum Pace {
    Steady,
    CatchingUp,
}

#[derive(Clone, Copy, Debug)]
pub struct Amplification {
    tuning: Tuning,
    target: f64,
    compaction_bytes: i32,
    snapshot_bytes: i32,
    pace: Pace,
}

const DELTA_FILES_PER_COMPACTION: i32 = 10;

impl Amplification {
    pub fn new(tuning: Tuning) -> Self {
        Self {
            tuning,
            target: tuning.steady_target(),
            compaction_bytes: tuning.compaction_bytes,
            snapshot_bytes: tuning.snapshot_bytes,
            pace: Pace::Steady,
        }
    }

    pub fn reset(&mut self) {
        *self = Self::new(self.tuning);
    }

    pub fn delta_file_bytes(&self) -> u64 {
        (self.compaction_bytes / DELTA_FILES_PER_COMPACTION) as u64
    }

    pub fn compaction_bytes(&self) -> u64 {
        self.compaction_bytes as u64
    }

    pub fn fall_behind(&mut self, delta_bytes: i32) {
        match self.tuning.adjustment {
            Adjustment::Fixed => {}
            Adjustment::Dynamic => {
                self.pace = Pace::CatchingUp;
                self.target = (self.target * self.tuning.decrease).max(self.tuning.least_target());
                self.aim_for(self.snapshot_bytes.wrapping_add(delta_bytes));
            }
        }
    }

    pub fn note_snapshot(&mut self, bytes: i32) {
        match self.tuning.adjustment {
            Adjustment::Fixed => {}
            Adjustment::Dynamic => {
                let least = match self.pace {
                    Pace::Steady => self.tuning.snapshot_bytes,
                    Pace::CatchingUp => self.tuning.snapshot_bytes.max(self.snapshot_bytes),
                };
                self.aim_for(bytes.max(least));
            }
        }
    }

    fn aim_for(&mut self, snapshot_bytes: i32) {
        self.snapshot_bytes = snapshot_bytes;
        self.compaction_bytes = (f64::from(snapshot_bytes) / (self.target - 1.0)) as i32;
    }
}

impl Tuning {
    fn cycle_bytes(&self) -> f64 {
        f64::from(self.compaction_bytes.wrapping_add(self.snapshot_bytes))
    }

    fn steady_target(&self) -> f64 {
        self.cycle_bytes() / f64::from(self.compaction_bytes)
    }

    fn least_target(&self) -> f64 {
        self.least_share * self.cycle_bytes() / f64::from(self.compaction_bytes)
    }
}
