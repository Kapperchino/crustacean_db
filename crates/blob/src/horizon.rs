use std::collections::VecDeque;

use crustacean_core::version::Version;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Retention {
    pub granularity: i64,
    pub most: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Advance {
    Unchanged,
    Newer,
}

#[derive(Clone, Debug)]
pub struct Horizon {
    latest: Version,
    kept: VecDeque<Version>,
    retention: Retention,
}

impl Horizon {
    pub fn new(retention: Retention) -> Self {
        Self {
            latest: Version(0),
            kept: VecDeque::new(),
            retention,
        }
    }

    pub fn note(&mut self, read: Version) -> Advance {
        match read > self.latest {
            true => {
                self.keep(read);
                self.latest = read;
                Advance::Newer
            }
            false => Advance::Unchanged,
        }
    }

    fn keep(&mut self, read: Version) {
        let spaced = self
            .kept
            .back()
            .is_none_or(|last| last.0 + self.retention.granularity <= read.0);
        self.kept.extend(spaced.then_some(read));
        let surplus = self.kept.len().saturating_sub(self.retention.most);
        self.kept.drain(..surplus);
    }

    pub fn covering(&self, version: Version) -> Option<Version> {
        let next = self.kept.partition_point(|kept| *kept < version);
        self.kept
            .get(next)
            .copied()
            .or(Some(self.latest))
            .filter(|covering| *covering >= version)
    }
}
