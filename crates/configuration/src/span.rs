use std::ops::Range;

use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    event::{Event, Reporter},
    fault::Fault,
    host::Host,
};

use crate::archive::mutation_keys;

const BEGINNING: Version = Version(-1);
const INVERTED: Fault = Fault::genuine(ErrorCode::INVERTED_RANGE);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Moment(Version);

impl Moment {
    pub fn new(version: Version) -> Result<Self, Fault> {
        (version.0 >= 0)
            .then_some(Self(version))
            .ok_or_else(|| Fault::violated("versions are not negative"))
    }

    fn following(version: Version) -> Result<Self, Fault> {
        let next = version
            .0
            .checked_add(1)
            .ok_or_else(|| Fault::violated("the version has a successor"))?;
        Self::new(Version(next))
    }

    pub fn version(self) -> Version {
        self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Span {
    start: Moment,
    end: Moment,
}

impl Span {
    pub fn new(after: Version, until: Version, host: &impl Host) -> Result<Self, Fault> {
        let span = Self {
            start: Moment::following(after)?,
            end: Moment::following(until)?,
        };
        match span.start <= span.end {
            true => Ok(span),
            false => Err(span.refused(host)),
        }
    }

    pub fn through(until: Version, host: &impl Host) -> Result<Self, Fault> {
        Self::new(BEGINNING, until, host)
    }

    fn refused(self, host: &impl Host) -> Fault {
        let Range { start, end } = mutation_keys(self);
        host.report(
            Event::info(c"InvertedRange")
                .by(Reporter::Nobody)
                .detail(c"Begin", &start)
                .detail(c"End", &end),
        );
        INVERTED
    }

    pub fn bounds(self) -> Range<Moment> {
        self.start..self.end
    }
}
