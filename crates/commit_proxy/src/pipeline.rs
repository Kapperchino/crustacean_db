use std::collections::BTreeMap;

use crustacean_core::version::Version;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct BatchNumber(pub i64);

impl BatchNumber {
    fn previous(self) -> Self {
        Self(self.0 - 1)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Queued,
    Refused,
    Versioned(Version),
    Processed(Version),
    Logging(Version),
    Durable(Version),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Room {
    Available,
    Crowded,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Announcement {
    Needed,
    Superseded,
}

pub struct Pipeline {
    window: i64,
    versioned: BatchNumber,
    logged: BatchNumber,
    newest: Version,
    committed: Version,
    batches: BTreeMap<BatchNumber, Stage>,
}

impl Pipeline {
    pub fn new(window: i64, committed: Version) -> Self {
        Self {
            window,
            versioned: BatchNumber(0),
            logged: BatchNumber(0),
            newest: Version(0),
            committed,
            batches: BTreeMap::new(),
        }
    }

    pub fn enter(&mut self, batch: BatchNumber) {
        let displaced = self.batches.insert(batch, Stage::Queued);
        assert_eq!(displaced, None, "a batch enters once");
    }

    pub fn assign(&mut self, batch: BatchNumber, version: Version) {
        self.advance(batch, |stage| match stage {
            Stage::Queued => Stage::Versioned(version),
            _ => panic!("{batch:?} got a version while {stage:?}"),
        });
        assert!(self.newest < version, "versions follow the batch order");
        self.newest = version;
    }

    pub fn release_versions(&mut self, batch: BatchNumber) {
        assert_eq!(
            self.versioned,
            batch.previous(),
            "versions are taken in turn"
        );
        self.versioned = batch;
    }

    pub fn refuse(&mut self, batch: BatchNumber) {
        self.advance(batch, |stage| match stage {
            Stage::Queued => Stage::Refused,
            _ => panic!("{batch:?} was refused while {stage:?}"),
        });
        self.release_versions(batch);
    }

    pub fn process(&mut self, batch: BatchNumber) {
        assert_eq!(
            self.logged,
            batch.previous(),
            "batches are processed in turn"
        );
        self.advance(batch, |stage| match stage {
            Stage::Versioned(version) => Stage::Processed(version),
            _ => panic!("{batch:?} was processed while {stage:?}"),
        });
    }

    pub fn room(&self, batch: BatchNumber) -> Room {
        match self.committed.0 < self.version(batch).0 - self.window {
            true => Room::Crowded,
            false => Room::Available,
        }
    }

    pub fn log(&mut self, batch: BatchNumber) {
        self.advance(batch, |stage| match stage {
            Stage::Processed(version) => Stage::Logging(version),
            _ => panic!("{batch:?} was logged while {stage:?}"),
        });
    }

    pub fn release_logging(&mut self, batch: BatchNumber) {
        assert_eq!(self.logged, batch.previous(), "batches are logged in turn");
        self.logged = batch;
    }

    pub fn skip_logging(&mut self, batch: BatchNumber) {
        self.expect_last_stage(batch, Stage::Refused);
        self.release_logging(batch);
    }

    pub fn persist(&mut self, batch: BatchNumber) -> Announcement {
        self.advance(batch, |stage| match stage {
            Stage::Logging(version) => Stage::Durable(version),
            _ => panic!("{batch:?} became durable while {stage:?}"),
        });
        match self.version(batch) >= self.committed {
            true => Announcement::Needed,
            false => Announcement::Superseded,
        }
    }

    pub fn observe_commit(&mut self, version: Version) {
        self.committed = self.committed.max(version);
    }

    pub fn answer(&mut self, batch: BatchNumber) {
        let version = self.version(batch);
        self.expect_last_stage(batch, Stage::Durable(version));
        assert!(version <= self.committed, "replies follow the announcement");
    }

    fn version(&self, batch: BatchNumber) -> Version {
        match self.batches[&batch] {
            Stage::Versioned(version)
            | Stage::Processed(version)
            | Stage::Logging(version)
            | Stage::Durable(version) => version,
            stage @ (Stage::Queued | Stage::Refused) => {
                panic!("{batch:?} has no version while {stage:?}")
            }
        }
    }

    fn advance(&mut self, batch: BatchNumber, next: impl FnOnce(Stage) -> Stage) {
        let stage = self.batches.get_mut(&batch).expect("the batch entered");
        *stage = next(*stage);
    }

    fn expect_last_stage(&mut self, batch: BatchNumber, expected: Stage) {
        let last = self.batches.remove(&batch);
        assert_eq!(last, Some(expected), "{batch:?} left early");
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PaceLimits {
    pub longest_delay: f64,
    pub longest_operation: f64,
    pub growth: f64,
}

pub struct Pace {
    limits: PaceLimits,
    operation: Vec<f64>,
}

impl Pace {
    pub fn new(limits: PaceLimits, buckets: usize) -> Self {
        Self {
            limits,
            operation: vec![0.0; buckets],
        }
    }

    pub fn operation(&self, bucket: usize) -> f64 {
        self.operation[bucket]
    }

    pub fn delay(&self, bucket: usize, operations: i64) -> f64 {
        (operations as f64 * self.operation[bucket]).min(self.limits.longest_delay)
    }

    pub fn learn(&mut self, bucket: usize, operations: i64, seconds: f64) {
        let PaceLimits {
            longest_operation,
            growth,
            ..
        } = self.limits;
        let known = self.operation[bucket];
        let measured = (seconds / operations as f64).min(longest_operation);
        self.operation[bucket] = match measured <= known {
            true => measured,
            false => growth.mul_add(measured, (1.0 - growth) * known),
        };
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Smoothing {
    pub shortest: f64,
    pub longest: f64,
    pub latency_fraction: f64,
    pub weight: f64,
}

impl Smoothing {
    pub fn interval(&self, current: f64, latency: f64) -> f64 {
        let target = latency * self.latency_fraction;
        target
            .mul_add(self.weight, current * (1.0 - self.weight))
            .min(self.longest)
            .max(self.shortest)
    }
}
