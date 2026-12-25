use std::cell::{Cell, RefCell};

use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::{notified::Notified, promise::Promised};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lock {
    Unlocked,
    Locked,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Report {
    pub version: Version,
    pub lock: Lock,
    pub metadata_version: Option<Bytes>,
    pub known_committed: Version,
    pub after: Option<Version>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    pub version: Version,
    pub lock: Lock,
    pub metadata_version: Option<Bytes>,
    pub known_committed: Version,
}

#[derive(Clone)]
struct Metadata {
    lock: Lock,
    version: Option<Bytes>,
}

pub struct Committed {
    latest: Notified<Version>,
    known: Cell<Version>,
    metadata: RefCell<Metadata>,
}

impl Default for Committed {
    fn default() -> Self {
        Self {
            latest: Notified::new(Self::NOTHING),
            known: Cell::new(Self::NOTHING),
            metadata: RefCell::new(Metadata {
                lock: Lock::Unlocked,
                version: None,
            }),
        }
    }
}

impl Committed {
    const NOTHING: Version = Version(-1);

    pub fn snapshot(&self, recovered: Version) -> Snapshot {
        if self.latest.get() == Self::NOTHING {
            self.latest.set(recovered);
        }
        let metadata = self.metadata.borrow().clone();
        Snapshot {
            version: self.latest.get(),
            lock: metadata.lock,
            metadata_version: metadata.version,
            known_committed: self.known.get(),
        }
    }

    pub fn missing(&self, report: &Report) -> Option<Promised<()>> {
        let latest = self.latest.get();
        report
            .after
            .filter(|earlier| latest != Self::NOTHING && latest < *earlier)
            .map(|earlier| self.latest.at_least(earlier))
    }

    pub fn adopt(&self, report: Report, supersede: impl FnOnce(Version)) {
        self.known.set(self.known.get().max(report.known_committed));
        let latest = self.latest.get();
        if report.version > latest {
            supersede(latest);
            self.metadata.replace(Metadata {
                lock: report.lock,
                version: report.metadata_version,
            });
            self.latest.set(report.version);
        }
    }
}
