use std::fmt::{Display, Formatter};

use crustacean_core::{tag::Tag, version::Version};
use crustacean_runtime::{
    event::{Reporter, Value},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

use crate::{
    message::Page,
    reader::{Reply, Spill},
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Identity(pub [u64; 2]);

impl Display for Identity {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{:016x}", self.0[0])
    }
}

impl From<Identity> for Reporter {
    fn from(identity: Identity) -> Self {
        Self::Entity(identity.0)
    }
}

impl From<Identity> for Value {
    fn from(identity: Identity) -> Self {
        Self::from(identity.to_string())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Emptiness {
    Awaited,
    Reported,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Eagerness {
    OnDemand,
    Parallel,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Transport {
    Requests,
    Streams,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SmallReplies {
    Ignored,
    Counted,
}

#[derive(Clone, Copy, Debug)]
pub struct Settings {
    pub transport: Transport,
    pub parallel_requests: usize,
    pub tracker_expiration: f64,
    pub reset_interval: f64,
    pub longest_latency: f64,
    pub full_reply_bytes: usize,
    pub small_replies: SmallReplies,
    pub stats_interval: f64,
    pub slow_replies: f64,
    pub slow_ratio: f64,
    pub outstanding_messages: usize,
    pub gathering_delay: f64,
    pub prefetched_epochs: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Door {
    Requests,
    Streams,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Health {
    Available,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Turn {
    pub cursor: Identity,
    pub sequence: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Request {
    pub begin: Version,
    pub tag: Tag,
    pub emptiness: Emptiness,
    pub spill: Spill,
    pub turn: Option<Turn>,
}

pub trait Signal: 'static {
    fn wait(&self) -> Operation<()>;
}

pub trait Stream<P>: 'static {
    fn next(&self) -> Operation<Reply<P>>;
}

pub trait Address: Display + 'static {
    fn reset_connection(&self);
}

pub trait LogServer: Clone + 'static {
    type Page: Page;
    type Signal: Signal;
    type Stream: Stream<Self::Page>;
    type Address: Address;

    fn identity(&self) -> Option<Identity>;
    fn next_change(&self) -> Self::Signal;
    fn address(&self, door: Door) -> Result<Self::Address, Fault>;
    fn request(&self, request: Request, priority: Priority) -> Operation<Reply<Self::Page>>;
    fn open_stream(&self, request: Request) -> Result<Self::Stream, Fault>;
    fn health(&self, door: Door) -> Health;
    fn becomes(&self, door: Door, health: Health) -> Operation<()>;
}

pub trait LogNetwork: Host {
    type Page: Page;
    type Server: LogServer<Page = Self::Page>;

    fn random_identity(&self) -> Identity;
    fn partitions_end(&self) -> f64;
}
