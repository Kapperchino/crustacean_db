use std::fmt::{Display, Formatter, Result};

use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use itertools::Itertools;

use crate::{
    placement::Placement,
    program::{Cursor, Pace, Stretch},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(C)]
pub struct Uid(pub [u64; 2]);

impl Uid {
    pub fn abbreviated(self) -> String {
        format!("{:016x}", self.0[0])
    }
}

impl Display for Uid {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> Result {
        let Self([first, second]) = self;
        write!(formatter, "{first:016x}{second:016x}")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reach {
    Local,
    Remote,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct LogFormat(pub u32);

impl LogFormat {
    pub const WITH_PARTITIONED_TRANSACTION_STATE: Self = Self(4);
    pub const WITH_PEEKABLE_SATELLITES: Self = Self(4);
}

#[derive(Clone, Copy, Debug)]
pub struct LogSet<'a> {
    pub locality: Locality,
    pub reach: Reach,
    pub start: Version,
    pub format: LogFormat,
    pub placement: Option<&'a Placement>,
    pub servers: &'a [Uid],
    pub routers: &'a [Uid],
    pub backups: &'a [Uid],
}

impl LogSet<'_> {
    pub fn local_positions(sets: &[Self]) -> impl Iterator<Item = usize> {
        (0..sets.len()).filter(|set| sets[*set].is_local() && sets[*set].has_servers())
    }

    pub fn local_start(sets: &[Self]) -> Version {
        let local = sets.iter().filter(|set| set.is_local());
        local.map(|set| set.start).fold(Version(0), Version::max)
    }

    pub fn has_servers(&self) -> bool {
        !self.servers.is_empty()
    }

    pub fn is_local(&self) -> bool {
        self.reach == Reach::Local
    }

    pub fn is_satellite(&self) -> bool {
        self.locality == Locality::SATELLITE
    }

    pub fn holds_every_region(&self) -> bool {
        matches!(self.locality, Locality::SPECIAL | Locality::UPGRADED)
    }

    pub fn employs(&self, worker: Uid) -> bool {
        self.routers.contains(&worker) || self.backups.contains(&worker)
    }

    pub fn preferred(&self, tag: Tag) -> usize {
        self.placement
            .expect("a set with servers places its tags")
            .preferred(tag)
    }

    pub fn server_names(&self) -> String {
        self.servers.iter().join(", ")
    }

    pub fn router_names(&self) -> String {
        self.routers.iter().join(", ")
    }
}

#[derive(Clone, Debug)]
pub struct Generation<'a> {
    pub sets: Vec<LogSet<'a>>,
    pub end: Version,
    pub router_tags: usize,
    pub transaction_state_tags: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Running,
    Stopped,
}

#[derive(Clone, Debug)]
pub struct History<'a> {
    pub sets: Vec<LogSet<'a>>,
    pub transaction_state_tags: usize,
    pub old: Vec<Generation<'a>>,
    pub status: Status,
    pub recover_at: Option<Version>,
    pub recovered_at: Option<Version>,
}

impl History<'_> {
    pub fn end(&self) -> Version {
        self.recover_at.map_or(Version(i64::MAX), after)
    }

    pub fn recovered_end(&self) -> Option<Version> {
        self.recovered_at.map(after)
    }

    pub fn nothing(&self, tag: Tag, begin: Version, pace: Pace) -> Cursor {
        let end = self.end();
        Cursor::Nothing(Stretch { tag, begin, end }, pace)
    }
}

pub fn after(version: Version) -> Version {
    Version(version.0 + 1)
}

pub fn is_transaction_state(tag: Tag) -> bool {
    tag == Tag::TRANSACTION_STATE || tag.locality == Locality::TRANSACTION_STATE
}
