use crustacean_core::{tag::Tag, version::Version};
use crustacean_runtime::host::Operation;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Meter {
    BytesInput,
    BytesDurable,
    EmptyPeeks,
    NonEmptyPeeks,
    BlockingPeeks,
    BlockingPeekTimeouts,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Milestone {
    Spilled,
    DurablySpilled,
    Version,
    QueueCommitted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Redirection {
    Unavailable,
    Unmapped,
    To(Version),
}

pub trait Station {
    fn count(&self, meter: Meter, amount: i64);
    fn reach(&self, milestone: Milestone, version: Version);
    fn measure_blocking(&self, tag: Tag, seconds: f64);
    fn adopt(&self, work: Operation<()>);
    fn pop_routers(&self, version: Version, known_committed: Version);
    fn is_removed(&self) -> bool;
    fn end(&self);
    fn redirect(&self, tag: Tag, to: Version) -> Redirection;
}
