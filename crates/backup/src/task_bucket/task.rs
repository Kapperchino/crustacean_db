use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
};

use crate::{database::Row, trace::unsigned, wire::Reader};

pub const KIND: &[u8] = b"type";
pub const ADDED_KIND: &[u8] = b"_add_task";
pub const DONE: &[u8] = b"done";
pub const PRIORITY: &[u8] = b"priority";
pub const FUTURE: &[u8] = b"future";
pub const BLOCK: &[u8] = b"blockid";
pub const VERSION: &[u8] = b"version";
pub const VALID_KEY: &[u8] = b"_validkey";
pub const VALID_VALUE: &[u8] = b"_validvalue";
pub const SCHEDULED: &[u8] = b"scheduledVersion";

pub trait Task: Clone + 'static {
    type Hold: 'static;

    fn key(&self) -> Bytes;
    fn deadline(&self) -> Version;
    fn postpone(&self, deadline: Version);
    fn claim(&self, key: &Bytes, deadline: Version);
    fn find(&self, name: &[u8]) -> Option<Bytes>;
    fn demand(&self, name: &[u8]) -> Bytes;
    fn set(&self, name: &[u8], value: &[u8]);
    fn parameters(&self) -> Vec<Row>;
    fn hold(&self) -> Operation<Self::Hold>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Description<'a> {
    pub kind: &'a [u8],
    pub version: u32,
    pub done: &'a [u8],
    pub priority: Priority,
}

impl Description<'_> {
    pub fn describe(&self, task: &impl Task) {
        let version = self.version.to_le_bytes();
        let priority = i64::from(self.priority.0).to_le_bytes();
        [
            (!self.kind.is_empty()).then_some((KIND, self.kind)),
            (self.version > 0).then_some((VERSION, &version[..])),
            (!self.done.is_empty()).then_some((DONE, self.done)),
            (self.priority != Priority::LOWEST).then_some((PRIORITY, &priority[..])),
        ]
        .into_iter()
        .flatten()
        .for_each(|(name, value)| task.set(name, value));
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Priority(pub u32);

impl Priority {
    pub const LOWEST: Self = Self(0);

    pub fn limited(self, highest: Self) -> Self {
        self.min(highest)
    }

    pub fn stored(value: Option<&Bytes>, highest: Self) -> Result<Self, Fault> {
        value.map_or(Ok(Self::LOWEST), |value| {
            let stored = Reader::new(value).array().map(i64::from_le_bytes)?;
            Ok(Self(stored.min(i64::from(highest.0)) as u32))
        })
    }

    pub fn downwards(self) -> impl Iterator<Item = Self> {
        (0..=self.0).rev().map(Self)
    }

    pub fn upwards(self) -> impl Iterator<Item = Self> {
        (0..=self.0).map(Self)
    }
}

pub fn version(host: &impl Host, stored: Option<&Bytes>) -> Result<u32, Fault> {
    match stored {
        Some(value) => Reader::new(value).array().map(u32::from_le_bytes),
        None => {
            host.report(missing_version());
            Ok(0)
        }
    }
}

fn missing_version() -> Event {
    unsigned(Severity::Warning, c"InvalidTaskVersion").detail(c"TaskHasNoVersion", 0_i64)
}

pub fn bind(task: &impl Task, key: &[u8], value: &[u8]) {
    task.set(VALID_KEY, key);
    task.set(VALID_VALUE, value);
}
