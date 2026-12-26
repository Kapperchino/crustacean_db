use std::fmt;

use bytes::Bytes;
use crustacean_coordination::codec::Coded;
use crustacean_core::version::Version;
use crustacean_runtime::fault::Fault;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Generation {
    pub committed: Version,
    pub live: Version,
}

impl Generation {
    pub fn at(version: Version) -> Self {
        Self {
            committed: version,
            live: version,
        }
    }

    pub fn successor(self, seen: Option<Version>) -> Result<Self, Fault> {
        let newest = seen.map_or(self.live, |seen| seen.max(self.live));
        let next = newest
            .0
            .checked_add(1)
            .ok_or_else(|| Fault::violated("the live version can grow"))?;
        Ok(Self {
            live: Version(next),
            ..self
        })
    }
}

impl fmt::Display for Generation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (live, committed) = (self.live.0, self.committed.0);
        write!(
            formatter,
            "liveVersion: {live}, committedVersion: {committed}"
        )
    }
}

impl Coded for Generation {
    fn write(&self, output: &mut Vec<u8>) {
        self.committed.0.write(output);
        self.live.0.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            committed: Version(i64::read(input)?),
            live: Version(i64::read(input)?),
        })
    }
}
