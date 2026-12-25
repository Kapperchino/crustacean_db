use std::time::Instant;

use crustacean_core::version::Version;

pub const VERSIONS_PER_SECOND: i64 = 1_000_000;
pub const RECOVERY_GAP: i64 = 100 * VERSIONS_PER_SECOND;

pub struct VersionClock {
    started: Instant,
    base: Version,
    last: Version,
}

impl VersionClock {
    pub fn recovered_from(durable: Version) -> Self {
        let base = Version(durable.0 + RECOVERY_GAP);
        Self {
            started: Instant::now(),
            base,
            last: base,
        }
    }

    pub fn last(&self) -> Version {
        self.last
    }

    pub fn advance(&mut self) -> Version {
        let elapsed = i64::try_from(self.started.elapsed().as_micros()).unwrap_or(i64::MAX);
        self.last = Version(self.base.0.saturating_add(elapsed).max(self.last.0 + 1));
        self.last
    }
}
