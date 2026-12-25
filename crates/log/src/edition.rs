use crustacean_core::{error::ErrorCode, tag::Tag};
use crustacean_runtime::{
    event::Event,
    host::{Host, Operation},
};
use futures::FutureExt;

use crate::{
    generation::SpillType,
    keys::{Field, Method},
    pop::Pop,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recognition {
    Readable,
    Succeeded,
    Unexpected,
    Foreign,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Records {
    Described,
    Assumed(SpillType),
}

impl Records {
    pub fn include(self, field: Field) -> bool {
        match (self, field) {
            (Self::Assumed(_), Field::SpillType)
            | (Self::Assumed(SpillType::Value), Field::Protocol) => false,
            (Self::Described | Self::Assumed(_), _) => true,
        }
    }

    pub fn format(self) -> &'static [u8] {
        match self.retention() {
            Retention::Referenced => b"FoundationDB/LogServer/3/0",
            Retention::Spilled => b"FoundationDB/LogServer/2/4",
        }
    }

    pub fn recognize(self, format: &[u8]) -> Recognition {
        let within = |first: &[u8], end: &[u8]| (first..end).contains(&format);
        match self.retention() {
            Retention::Referenced if format == self.format() => Recognition::Readable,
            Retention::Referenced if within(self.format(), b"FoundationDB/LogServer/4/0") => {
                Recognition::Unexpected
            }
            Retention::Spilled if format == b"FoundationDB/LogServer/2/3" => Recognition::Succeeded,
            Retention::Spilled
                if within(b"FoundationDB/LogServer/2/3", b"FoundationDB/LogServer/2/5") =>
            {
                Recognition::Readable
            }
            Retention::Referenced | Retention::Spilled => Recognition::Foreign,
        }
    }

    pub fn methods(self) -> &'static [Method] {
        match self.retention() {
            Retention::Referenced => &[Method::ByValue, Method::ByReference],
            Retention::Spilled => &[Method::ByValue],
        }
    }

    pub fn retention(self) -> Retention {
        match self {
            Self::Described | Self::Assumed(SpillType::Reference) => Retention::Referenced,
            Self::Assumed(SpillType::Value) => Retention::Spilled,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Retention {
    Referenced,
    Spilled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeadlineUse {
    Never,
    WhenFounding,
    WhenSpilling,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stops {
    Reported,
    Silent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamEnds {
    Tagged,
    Untagged,
}

impl StreamEnds {
    pub fn describe(self, ended: Event, tag: Tag) -> Event {
        match self {
            Self::Tagged => ended.detail(c"Tag", tag.to_string()),
            Self::Untagged => ended,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wording {
    Brief,
    Full,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommitLoop {
    Plain,
    Prioritized,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Threshold {
    Fixed,
    Lowered,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouterReads {
    LimitedEverywhere,
    UnlimitedAtSatellites,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusals {
    KeepSessionAge,
    RenewSession,
}

pub struct Edition<H: Host> {
    pub component: &'static str,
    pub records: Records,
    pub commit_loop: CommitLoop,
    pub running_threshold: Threshold,
    pub router_reads: RouterReads,
    pub refusals: Refusals,
    pub deadline: DeadlineUse,
    pub abandonment: ErrorCode,
    pub wording: Wording,
    pub stops: Stops,
    pub stream_ends: StreamEnds,
    pub pop: fn(Pop<H>) -> Operation<()>,
}

impl<H: Host> Default for Edition<H> {
    fn default() -> Self {
        Self {
            component: "TLogServer",
            records: Records::Described,
            commit_loop: CommitLoop::Prioritized,
            running_threshold: Threshold::Fixed,
            router_reads: RouterReads::UnlimitedAtSatellites,
            refusals: Refusals::RenewSession,
            deadline: DeadlineUse::WhenSpilling,
            abandonment: ErrorCode::TIMED_OUT,
            wording: Wording::Full,
            stops: Stops::Reported,
            stream_ends: StreamEnds::Tagged,
            pop: |pop| pop.request().boxed_local(),
        }
    }
}
