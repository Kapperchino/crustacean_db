use crustacean_core::version::Version;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LogId(pub u16);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogLink {
    pub log: LogId,
    pub previous: Version,
}

pub struct LogChain(Vec<Version>);

impl LogChain {
    const UNSET: Version = Version(-1);

    pub fn over(logs: usize) -> Self {
        Self(vec![Self::UNSET; logs])
    }

    pub fn all(&self) -> Vec<LogId> {
        (0..self.0.len()).map(|log| LogId(log as u16)).collect()
    }

    pub fn extend(&mut self, logs: &[LogId], from: Version, to: Version) -> Vec<LogLink> {
        if self.0.first() == Some(&Self::UNSET) {
            self.0.fill(from);
        }
        logs.iter()
            .map(|log| LogLink {
                log: *log,
                previous: std::mem::replace(&mut self.0[usize::from(log.0)], to),
            })
            .collect()
    }
}
