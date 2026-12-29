use std::{cell::Cell, ops::Range};

use crustacean_core::address::{Address, Contact};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use crustacean_wire::{greeting::ProtocolVersion, uid::Uid};

pub type LinkId = [u64; 2];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Trust {
    Untrusted,
    Trusted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Availability {
    Available,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Role {
    Server,
    Client,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Reliability {
    Once,
    UntilCancelled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Latency {
    Ping,
    Connect,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(i32)]
pub enum Counter {
    BytesSent,
    PacketsReceived,
    PacketsGenerated,
    Established,
    ClosedWithError,
    ClosedWithoutError,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Audited {
    Admitted,
    Refused,
}

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct Rules {
    pub shortest_coalescing: f64,
    pub longest_coalescing: f64,
    pub monitor_interval: f64,
    pub monitor_timeout: f64,
    pub idle_timeout: f64,
    pub incoming_idle_factor: f64,
    pub unreferenced_delay: f64,
    pub rejection_delay: f64,
    pub connection_id_timeout: f64,
    pub cleanup_delay: f64,
    pub first_reconnection: f64,
    pub longest_reconnection: f64,
    pub reconnection_growth: f64,
    pub reconnection_reset: f64,
    pub always_accept_delay: f64,
    pub incompatible_delay: f64,
    pub ping_logging_interval: f64,
    pub server_request_interval: f64,
    pub failure_detection_delay: f64,
    pub crowding_reset_delay: f64,
    pub crowding_timeout: f64,
    pub unavailable_timeout: f64,
    pub history_interval: f64,
    pub shortest_notice: f64,
    pub parting_memory: f64,
    pub accept_batch: i64,
    pub largest_packet: i64,
    pub warned_packet: i64,
    pub largest_send: i64,
    pub smallest_buffer: i64,
    pub smallest_room: i64,
    pub most_partings: i64,
    pub marks_unstable: i32,
    pub logs_history: i32,
}

#[derive(Debug, Default)]
#[repr(C)]
pub struct Standing {
    pub compatible: Cell<bool>,
    pub connected: Cell<bool>,
    pub idle: Cell<bool>,
    pub connected_at: Cell<f64>,
    pub reconnection_delay: Cell<f64>,
    pub references: Cell<i32>,
    pub received: Cell<i64>,
    pub sent: Cell<i64>,
    pub data_sent_at: Cell<f64>,
    pub outstanding: Cell<i32>,
}

#[derive(Debug, Default)]
#[repr(C)]
pub struct Logged {
    pub at: Cell<f64>,
    pub received: Cell<i64>,
    pub sent: Cell<i64>,
    pub timeouts: Cell<i32>,
}

#[derive(Debug, Default)]
#[repr(C)]
pub struct Attempts {
    pub outgoing: Cell<i32>,
    pub incoming: Cell<i32>,
    pub failed: Cell<i32>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
#[repr(C)]
pub struct Summary {
    pub shortest: f64,
    pub longest: f64,
    pub mean: f64,
    pub median: f64,
    pub ninetieth: f64,
    pub population: u64,
}

pub trait Block: Clone + 'static {
    fn bytes(&self, place: Range<usize>) -> &[u8];
    fn copy_from(&self, source: &Self, place: Range<usize>);
    fn flip(&self, at: usize, bit: u32);
}

pub trait Link: Clone + 'static {
    type Block: Block;

    fn id(&self) -> LinkId;
    fn far_end(&self) -> Address;
    fn trust(&self) -> Trust;
    fn accept_handshake(&self) -> Operation<()>;
    fn connect_handshake(&self) -> Operation<()>;
    fn readable(&self) -> Operation<()>;
    fn writable(&self) -> Operation<()>;
    fn read(&self, block: &Self::Block, place: Range<usize>) -> Result<usize, Fault>;
    fn is_corruptible(&self) -> bool;
    fn note_corruption(&self);
    fn close(&self);
}

pub trait Listener: 'static {
    type Link: Link;

    fn address(&self) -> Address;
    fn accept(&self) -> Operation<Option<Self::Link>>;
}

pub trait Ping: 'static {
    fn answer(&self) -> Operation<()>;
}

pub enum Content<'a, M> {
    Message(&'a M),
    Token(Uid),
}

pub trait Draft {
    type Promise;

    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn visit(&self, chunk: &mut dyn FnMut(&[u8]));
    fn seal(self, header: &[u8]) -> Self::Promise;
}

pub trait Correspondent: Clone + 'static {
    type Link: Link;
    type Departure: Clone + 'static;
    type Message;
    type Draft: Draft;

    fn standing(&self) -> &Standing;
    fn logged(&self) -> &Logged;
    fn attempts(&self) -> &Attempts;
    fn note_latency(&self, latency: Latency, seconds: f64);
    fn latencies(&self, latency: Latency) -> Summary;
    fn clear_latencies(&self);
    fn has_unsent(&self) -> bool;
    fn has_reliable(&self) -> bool;
    fn write(&self, link: &Self::Link, limit: usize) -> Result<usize, Fault>;
    fn forget_sent(&self, bytes: usize);
    fn prepend(&self, greeting: &[u8]);
    fn discard_unreliable(&self);
    fn draft(
        &self,
        content: Content<Self::Message>,
        token: Uid,
        header: usize,
        reliability: Reliability,
    ) -> Result<Self::Draft, Fault>;
    fn learn_protocol(&self, protocol: Option<ProtocolVersion>);
    fn departure(&self) -> Self::Departure;
    fn depart(&self);
}

pub type LinkOf<S> = <S as Station>::Link;
pub type BlockOf<S> = <LinkOf<S> as Link>::Block;
pub type PeerOf<S> = <S as Station>::Peer;
pub type DepartureOf<S> = <PeerOf<S> as Correspondent>::Departure;
pub type MessageOf<S> = <PeerOf<S> as Correspondent>::Message;
pub type PromiseOf<S> = <<PeerOf<S> as Correspondent>::Draft as Draft>::Promise;

pub struct Letter<S: Station> {
    pub block: BlockOf<S>,
    pub place: Range<usize>,
    pub sender: Contact,
    pub trust: Trust,
    pub protocol: ProtocolVersion,
    pub departure: Option<DepartureOf<S>>,
}

pub trait Station: Host {
    type Link: Link;
    type Listener: Listener<Link = Self::Link>;
    type Peer: Correspondent<Link = Self::Link>;
    type Receiver: Copy + PartialEq + 'static;
    type Ping: Ping;

    fn role(&self) -> Role;
    fn protocol(&self) -> ProtocolVersion;
    fn contact(&self) -> Contact;
    fn set_contact(&self, contact: Contact);
    fn trace_as(&self, address: Address);
    fn random_id(&self) -> Uid;
    fn random_bits(&self) -> u32;
    fn in_turn(&self, priority: Priority) -> Operation<()>;
    fn count(&self, counter: Counter, amount: i64);
    fn audit(&self, audited: Audited, event: Event);
    fn degrade(&self);
    fn abort(&self);
    fn report_traced(&self, event: Event);
    fn append_history(&self, lines: String);

    fn connect(&self, address: Address) -> Operation<Self::Link>;
    fn listen(&self, address: Address) -> Result<Self::Listener, Fault>;
    fn allows(&self, address: Address) -> Trust;

    fn acquaint(&self, address: Address) -> Self::Peer;
    fn keep(&self, address: Address, peer: &Self::Peer);
    fn forget(&self, address: Address);
    fn ping(&self, address: Address) -> Self::Ping;

    fn empty_block(&self, len: usize) -> BlockOf<Self>;
    fn copied(&self, content: Content<MessageOf<Self>>) -> Result<Copied<Self>, Fault>;
    fn serves(&self, receiver: Self::Receiver, letter: &Letter<Self>) -> Service;
    fn receive(&self, receiver: Self::Receiver, letter: &Letter<Self>) -> Result<(), Fault>;
    fn describe(&self, receiver: Self::Receiver) -> String;
}

pub struct Copied<S: Station> {
    pub block: BlockOf<S>,
    pub len: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Service {
    Served,
    Private,
    Incompatible,
}
