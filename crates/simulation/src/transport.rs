use std::{
    ffi::c_void,
    ops::{Deref, Range},
    ptr::NonNull,
    rc::Rc,
    slice,
};

use crustacean_core::address::{Address, Contact};
use crustacean_exported::exported;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Hosted, Operation},
    priority::Priority,
};
use crustacean_transport::{
    directory::Stream,
    entrance::Entrance,
    failure::{Breach, Endpoint, Endurance, FailureMonitor},
    network::{Manner, Network, Sent, Stranger},
    station::{
        Attempts, Audited, Availability, Block, Content, Copied, Correspondent, Counter, Draft,
        Latency, Letter, Link, LinkId, Listener, Logged, Ping, Reliability, Role, Rules, Service,
        Standing, Station, Summary, Trust,
    },
};
use crustacean_wire::{greeting::ProtocolVersion, uid::Uid};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished, raised, started},
    host::{FlowHost, RawEvent},
    memory::{Collector, Items, written},
    warden::{RawAddress, RawContact},
};

type RawTransport = c_void;
type RawLink = c_void;
type RawListening = c_void;
type RawBlock = c_void;
type RawDeparture = c_void;
type RawPeer = c_void;
type RawMessage = c_void;
type RawDraft = c_void;
type RawPromise = c_void;
type RawPing = c_void;
type RawReceiver = c_void;

const HOST: FlowHost = FlowHost { id: [0, 0] };

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawUid([u64; 2]);

impl From<Uid> for RawUid {
    fn from(token: Uid) -> Self {
        Self([token.first, token.second])
    }
}

impl From<RawUid> for Uid {
    fn from(RawUid([first, second]): RawUid) -> Self {
        Self { first, second }
    }
}

#[repr(C)]
struct RawParts {
    standing: *const Standing,
    logged: *const Logged,
    attempts: *const Attempts,
}

#[repr(C)]
struct RawLetter {
    block: *mut RawBlock,
    begin: usize,
    end: usize,
    sender: RawContact,
    trust: Trust,
    protocol: u64,
    departure: *mut RawDeparture,
}

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawStream {
    receiver: *mut RawReceiver,
    priority: i32,
}

impl From<RawStream> for Stream<FlowReceiver> {
    fn from(raw: RawStream) -> Self {
        Self {
            receiver: FlowReceiver(raw.receiver),
            priority: Priority(raw.priority),
        }
    }
}

#[repr(C)]
pub struct RawStranger {
    address: RawAddress,
    connection: u64,
    since: f64,
}

#[repr(C)]
pub struct RawSent {
    peer: *mut RawPeer,
    promise: *mut RawPromise,
}

unsafe extern "C-unwind" {
    fn crustacean_link_drop(link: *mut RawLink);
    fn crustacean_link_id(link: *mut RawLink) -> RawUid;
    fn crustacean_link_far_end(link: *mut RawLink) -> RawAddress;
    fn crustacean_link_trusted(link: *mut RawLink) -> i32;
    fn crustacean_link_accept(link: *mut RawLink) -> *mut RawOperation;
    fn crustacean_link_connect(link: *mut RawLink) -> *mut RawOperation;
    fn crustacean_link_readable(link: *mut RawLink) -> *mut RawOperation;
    fn crustacean_link_writable(link: *mut RawLink) -> *mut RawOperation;
    fn crustacean_link_read(link: *mut RawLink, begin: *mut u8, end: *mut u8) -> Outcome;
    fn crustacean_link_corruptible(link: *mut RawLink) -> i32;
    fn crustacean_link_note_corruption();
    fn crustacean_link_close(link: *mut RawLink);

    fn crustacean_listening_drop(listening: *mut RawListening);
    fn crustacean_listening_address(listening: *mut RawListening) -> RawAddress;
    fn crustacean_listening_accept(listening: *mut RawListening) -> *mut RawOperation;

    fn crustacean_block_open(length: usize, start: &mut *mut u8) -> *mut RawBlock;
    fn crustacean_block_drop(block: *mut RawBlock);
    fn crustacean_departure_drop(departure: *mut RawDeparture);

    fn crustacean_peer_parts(peer: *mut RawPeer) -> RawParts;
    fn crustacean_peer_release(peer: *mut RawPeer);
    fn crustacean_peer_note_latency(peer: *mut RawPeer, latency: Latency, seconds: f64);
    fn crustacean_peer_latencies(peer: *mut RawPeer, latency: Latency) -> Summary;
    fn crustacean_peer_clear_latencies(peer: *mut RawPeer);
    fn crustacean_peer_has_unsent(peer: *mut RawPeer) -> i32;
    fn crustacean_peer_has_reliable(peer: *mut RawPeer) -> i32;
    fn crustacean_peer_write(peer: *mut RawPeer, link: *mut RawLink, limit: i32) -> Outcome;
    fn crustacean_peer_forget_sent(peer: *mut RawPeer, bytes: i32);
    fn crustacean_peer_prepend(peer: *mut RawPeer, introduction: Items<u8>);
    fn crustacean_peer_discard_unreliable(peer: *mut RawPeer);
    fn crustacean_peer_learn_protocol(peer: *mut RawPeer, protocol: Option<&u64>);
    fn crustacean_peer_departure(peer: *mut RawPeer) -> *mut RawDeparture;
    fn crustacean_peer_depart(peer: *mut RawPeer);

    fn crustacean_draft_open(
        peer: *mut RawPeer,
        message: *const RawMessage,
        content: Option<&RawUid>,
        token: RawUid,
        header: i32,
        reliability: Reliability,
    ) -> Outcome;
    fn crustacean_draft_length(draft: *mut RawDraft) -> usize;
    fn crustacean_draft_visit(draft: *mut RawDraft, visit: Collector<Items<u8>>);
    fn crustacean_draft_seal(draft: *mut RawDraft, header: Items<u8>) -> *mut RawPromise;

    fn crustacean_ping_drop(ping: *mut RawPing);
    fn crustacean_ping_answer(ping: *mut RawPing) -> *mut RawOperation;

    fn crustacean_transport_is_client() -> i32;
    fn crustacean_transport_protocol() -> u64;
    fn crustacean_transport_contact(transport: *mut RawTransport) -> RawContact;
    fn crustacean_transport_set_contact(transport: *mut RawTransport, contact: RawContact);
    fn crustacean_transport_trace_as(address: RawAddress);
    fn crustacean_transport_random_id() -> RawUid;
    fn crustacean_transport_random_bits() -> u32;
    fn crustacean_transport_in_turn(priority: i32) -> *mut RawOperation;
    fn crustacean_transport_count(transport: *mut RawTransport, counter: Counter, amount: i64);
    fn crustacean_transport_audit(audited: Audited, event: &RawEvent);
    fn crustacean_transport_degrade(transport: *mut RawTransport);
    fn crustacean_transport_abort();
    fn crustacean_transport_report_traced(event: &RawEvent);
    fn crustacean_transport_append_history(transport: *mut RawTransport, lines: Items<u8>);
    fn crustacean_transport_connect(address: RawAddress) -> *mut RawOperation;
    fn crustacean_transport_listen(address: RawAddress) -> Outcome;
    fn crustacean_transport_allows(transport: *mut RawTransport, address: RawAddress) -> i32;
    fn crustacean_transport_acquaint(
        transport: *mut RawTransport,
        address: RawAddress,
    ) -> *mut RawPeer;
    fn crustacean_transport_keep(
        transport: *mut RawTransport,
        address: RawAddress,
        peer: *mut RawPeer,
    );
    fn crustacean_transport_forget(transport: *mut RawTransport, address: RawAddress);
    fn crustacean_transport_ping(address: RawAddress) -> *mut RawPing;
    fn crustacean_transport_copy(
        message: *const RawMessage,
        content: Option<&RawUid>,
        start: &mut *mut u8,
        length: &mut usize,
    ) -> Outcome;
    fn crustacean_transport_serves(
        receiver: *mut RawReceiver,
        trust: Trust,
        protocol: u64,
    ) -> Service;
    fn crustacean_transport_receive(receiver: *mut RawReceiver, letter: &RawLetter) -> Outcome;
    fn crustacean_transport_describe(receiver: *mut RawReceiver, text: Collector<Items<u8>>);
}

type Release = unsafe extern "C-unwind" fn(*mut c_void);

pub struct Handle {
    raw: *mut c_void,
    release: Release,
}

impl Drop for Handle {
    fn drop(&mut self) {
        unsafe { (self.release)(self.raw) };
    }
}

#[derive(Clone)]
struct Shared(Rc<Handle>);

impl Shared {
    fn new(raw: *mut c_void, release: Release) -> Self {
        Self(Rc::new(Handle { raw, release }))
    }

    fn raw(&self) -> *mut c_void {
        self.0.raw
    }
}

#[derive(Clone)]
pub struct FlowBlock {
    raw: Shared,
    start: *mut u8,
}

impl Block for FlowBlock {
    fn bytes(&self, place: Range<usize>) -> &[u8] {
        match place.len() {
            0 => &[],
            len => unsafe { slice::from_raw_parts(self.start.add(place.start), len) },
        }
    }

    fn copy_from(&self, source: &Self, place: Range<usize>) {
        if !place.is_empty() {
            let from = unsafe { source.start.add(place.start) };
            unsafe { self.start.copy_from_nonoverlapping(from, place.len()) };
        }
    }

    fn flip(&self, at: usize, bit: u32) {
        let byte = unsafe { self.start.add(at) };
        unsafe { byte.write(byte.read() ^ (1 << bit)) };
    }
}

#[derive(Clone)]
pub struct FlowLink(Shared);

impl FlowLink {
    fn received(raw: u64) -> Self {
        Self(Shared::new(raw as *mut RawLink, crustacean_link_drop))
    }
}

impl Link for FlowLink {
    type Block = FlowBlock;

    fn id(&self) -> LinkId {
        let RawUid(id) = unsafe { crustacean_link_id(self.0.raw()) };
        id
    }

    fn far_end(&self) -> Address {
        unsafe { crustacean_link_far_end(self.0.raw()) }.into()
    }

    fn trust(&self) -> Trust {
        trusted(unsafe { crustacean_link_trusted(self.0.raw()) })
    }

    fn accept_handshake(&self) -> Operation<()> {
        finished(unsafe { crustacean_link_accept(self.0.raw()) })
    }

    fn connect_handshake(&self) -> Operation<()> {
        finished(unsafe { crustacean_link_connect(self.0.raw()) })
    }

    fn readable(&self) -> Operation<()> {
        finished(unsafe { crustacean_link_readable(self.0.raw()) })
    }

    fn writable(&self) -> Operation<()> {
        finished(unsafe { crustacean_link_writable(self.0.raw()) })
    }

    fn read(&self, block: &FlowBlock, place: Range<usize>) -> Result<usize, Fault> {
        let [begin, end] = [place.start, place.end].map(|at| unsafe { block.start.add(at) });
        let read = unsafe { crustacean_link_read(self.0.raw(), begin, end) };
        read.result().map(|read| read as usize)
    }

    fn is_corruptible(&self) -> bool {
        unsafe { crustacean_link_corruptible(self.0.raw()) != 0 }
    }

    fn note_corruption(&self) {
        unsafe { crustacean_link_note_corruption() };
    }

    fn close(&self) {
        unsafe { crustacean_link_close(self.0.raw()) };
    }
}

fn trusted(flag: i32) -> Trust {
    match flag {
        0 => Trust::Untrusted,
        _ => Trust::Trusted,
    }
}

pub struct FlowListener(Shared);

impl Listener for FlowListener {
    type Link = FlowLink;

    fn address(&self) -> Address {
        unsafe { crustacean_listening_address(self.0.raw()) }.into()
    }

    fn accept(&self) -> Operation<Option<FlowLink>> {
        started(unsafe { crustacean_listening_accept(self.0.raw()) })
            .map_ok(|link| Some(link).filter(|link| *link != 0).map(FlowLink::received))
            .boxed_local()
    }
}

pub struct FlowPing(Handle);

impl Ping for FlowPing {
    fn answer(&self) -> Operation<()> {
        finished(unsafe { crustacean_ping_answer(self.0.raw) })
    }
}

pub struct FlowMessage(NonNull<RawMessage>);

fn raw_content(content: &Content<FlowMessage>) -> (*const RawMessage, Option<RawUid>) {
    match content {
        Content::Message(FlowMessage(message)) => (message.as_ptr(), None),
        Content::Token(token) => (std::ptr::null(), Some(RawUid::from(*token))),
    }
}

pub struct FlowDraft(*mut RawDraft);

impl Draft for FlowDraft {
    type Promise = FlowPromise;

    fn len(&self) -> usize {
        unsafe { crustacean_draft_length(self.0) }
    }

    fn visit(&self, mut chunk: &mut dyn FnMut(&[u8])) {
        extern "C-unwind" fn visit(chunk: *mut c_void, bytes: Items<u8>) {
            let chunk = unsafe { &mut *chunk.cast::<&mut dyn FnMut(&[u8])>() };
            chunk(unsafe { bytes.as_slice() });
        }
        let visitor = Collector::new((&raw mut chunk).cast(), visit);
        unsafe { crustacean_draft_visit(self.0, visitor) };
    }

    fn seal(self, header: &[u8]) -> FlowPromise {
        FlowPromise(unsafe { crustacean_draft_seal(self.0, Items::from(header)) })
    }
}

pub struct FlowPromise(*mut RawPromise);

struct PeerParts {
    raw: Handle,
    parts: RawParts,
}

#[derive(Clone)]
pub struct FlowPeer(Rc<PeerParts>);

impl Deref for FlowPeer {
    type Target = Handle;

    fn deref(&self) -> &Handle {
        &self.0.raw
    }
}

impl Correspondent for FlowPeer {
    type Link = FlowLink;
    type Departure = FlowDeparture;
    type Message = FlowMessage;
    type Draft = FlowDraft;

    fn standing(&self) -> &Standing {
        unsafe { &*self.0.parts.standing }
    }

    fn logged(&self) -> &Logged {
        unsafe { &*self.0.parts.logged }
    }

    fn attempts(&self) -> &Attempts {
        unsafe { &*self.0.parts.attempts }
    }

    fn note_latency(&self, latency: Latency, seconds: f64) {
        unsafe { crustacean_peer_note_latency(self.raw, latency, seconds) };
    }

    fn latencies(&self, latency: Latency) -> Summary {
        unsafe { crustacean_peer_latencies(self.raw, latency) }
    }

    fn clear_latencies(&self) {
        unsafe { crustacean_peer_clear_latencies(self.raw) };
    }

    fn has_unsent(&self) -> bool {
        unsafe { crustacean_peer_has_unsent(self.raw) != 0 }
    }

    fn has_reliable(&self) -> bool {
        unsafe { crustacean_peer_has_reliable(self.raw) != 0 }
    }

    fn write(&self, link: &FlowLink, limit: usize) -> Result<usize, Fault> {
        let written = unsafe { crustacean_peer_write(self.raw, link.0.raw(), limit as i32) };
        written.result().map(|written| written as usize)
    }

    fn forget_sent(&self, bytes: usize) {
        unsafe { crustacean_peer_forget_sent(self.raw, bytes as i32) };
    }

    fn prepend(&self, introduction: &[u8]) {
        unsafe { crustacean_peer_prepend(self.raw, Items::from(introduction)) };
    }

    fn discard_unreliable(&self) {
        unsafe { crustacean_peer_discard_unreliable(self.raw) };
    }

    fn draft(
        &self,
        content: Content<FlowMessage>,
        token: Uid,
        header: usize,
        reliability: Reliability,
    ) -> Result<FlowDraft, Fault> {
        let (message, inner) = raw_content(&content);
        let opened = unsafe {
            crustacean_draft_open(
                self.raw,
                message,
                inner.as_ref(),
                token.into(),
                header as i32,
                reliability,
            )
        };
        opened
            .result()
            .map(|draft| FlowDraft(draft as *mut RawDraft))
    }

    fn learn_protocol(&self, protocol: Option<ProtocolVersion>) {
        let protocol = protocol.map(|ProtocolVersion(protocol)| protocol);
        unsafe { crustacean_peer_learn_protocol(self.raw, protocol.as_ref()) };
    }

    fn departure(&self) -> FlowDeparture {
        let departure = unsafe { crustacean_peer_departure(self.raw) };
        FlowDeparture(Shared::new(departure, crustacean_departure_drop))
    }

    fn depart(&self) {
        unsafe { crustacean_peer_depart(self.raw) };
    }
}

#[derive(Clone)]
pub struct FlowDeparture(Shared);

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct FlowReceiver(*mut RawReceiver);

#[derive(Clone)]
pub struct FlowTransport(*mut RawTransport);

impl Hosted for FlowTransport {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &HOST
    }
}

impl Station for FlowTransport {
    type Link = FlowLink;
    type Listener = FlowListener;
    type Peer = FlowPeer;
    type Receiver = FlowReceiver;
    type Ping = FlowPing;

    fn role(&self) -> Role {
        match unsafe { crustacean_transport_is_client() } {
            0 => Role::Server,
            _ => Role::Client,
        }
    }

    fn protocol(&self) -> ProtocolVersion {
        ProtocolVersion(unsafe { crustacean_transport_protocol() })
    }

    fn contact(&self) -> Contact {
        Contact::from(&unsafe { crustacean_transport_contact(self.0) })
    }

    fn set_contact(&self, contact: Contact) {
        unsafe { crustacean_transport_set_contact(self.0, contact.into()) };
    }

    fn trace_as(&self, address: Address) {
        unsafe { crustacean_transport_trace_as(address.into()) };
    }

    fn random_id(&self) -> Uid {
        unsafe { crustacean_transport_random_id() }.into()
    }

    fn random_bits(&self) -> u32 {
        unsafe { crustacean_transport_random_bits() }
    }

    fn in_turn(&self, Priority(priority): Priority) -> Operation<()> {
        finished(unsafe { crustacean_transport_in_turn(priority) })
    }

    fn count(&self, counter: Counter, amount: i64) {
        unsafe { crustacean_transport_count(self.0, counter, amount) };
    }

    fn audit(&self, audited: Audited, event: Event) {
        HOST.send(event, |event| unsafe {
            crustacean_transport_audit(audited, event);
        });
    }

    fn degrade(&self) {
        unsafe { crustacean_transport_degrade(self.0) };
    }

    fn abort(&self) {
        unsafe { crustacean_transport_abort() };
    }

    fn report_traced(&self, event: Event) {
        HOST.send(event, |event| unsafe {
            crustacean_transport_report_traced(event);
        });
    }

    fn append_history(&self, lines: String) {
        let lines = Items::from(lines.as_bytes());
        unsafe { crustacean_transport_append_history(self.0, lines) };
    }

    fn connect(&self, address: Address) -> Operation<FlowLink> {
        started(unsafe { crustacean_transport_connect(address.into()) })
            .map_ok(FlowLink::received)
            .boxed_local()
    }

    fn listen(&self, address: Address) -> Result<FlowListener, Fault> {
        let listening = unsafe { crustacean_transport_listen(address.into()) }.result()?;
        let listening = listening as *mut RawListening;
        Ok(FlowListener(Shared::new(
            listening,
            crustacean_listening_drop,
        )))
    }

    fn allows(&self, address: Address) -> Trust {
        trusted(unsafe { crustacean_transport_allows(self.0, address.into()) })
    }

    fn acquaint(&self, address: Address) -> FlowPeer {
        let raw = unsafe { crustacean_transport_acquaint(self.0, address.into()) };
        FlowPeer(Rc::new(PeerParts {
            parts: unsafe { crustacean_peer_parts(raw) },
            raw: Handle {
                raw,
                release: crustacean_peer_release,
            },
        }))
    }

    fn keep(&self, address: Address, peer: &FlowPeer) {
        unsafe { crustacean_transport_keep(self.0, address.into(), peer.raw) };
    }

    fn forget(&self, address: Address) {
        unsafe { crustacean_transport_forget(self.0, address.into()) };
    }

    fn ping(&self, address: Address) -> FlowPing {
        FlowPing(Handle {
            raw: unsafe { crustacean_transport_ping(address.into()) },
            release: crustacean_ping_drop,
        })
    }

    fn empty_block(&self, len: usize) -> FlowBlock {
        let mut start = std::ptr::null_mut();
        let raw = unsafe { crustacean_block_open(len, &mut start) };
        FlowBlock {
            raw: Shared::new(raw, crustacean_block_drop),
            start,
        }
    }

    fn copied(&self, content: Content<FlowMessage>) -> Result<Copied<Self>, Fault> {
        let (message, inner) = raw_content(&content);
        let (mut start, mut len) = (std::ptr::null_mut(), 0);
        let copy =
            unsafe { crustacean_transport_copy(message, inner.as_ref(), &mut start, &mut len) };
        copy.result().map(|raw| Copied {
            block: FlowBlock {
                raw: Shared::new(raw as *mut RawBlock, crustacean_block_drop),
                start,
            },
            len,
        })
    }

    fn serves(&self, FlowReceiver(receiver): FlowReceiver, letter: &Letter<Self>) -> Service {
        let ProtocolVersion(protocol) = letter.protocol;
        unsafe { crustacean_transport_serves(receiver, letter.trust, protocol) }
    }

    fn receive(
        &self,
        FlowReceiver(receiver): FlowReceiver,
        letter: &Letter<Self>,
    ) -> Result<(), Fault> {
        let ProtocolVersion(protocol) = letter.protocol;
        let departure = letter.departure.as_ref();
        let raw = RawLetter {
            block: letter.block.raw.raw(),
            begin: letter.place.start,
            end: letter.place.end,
            sender: letter.sender.into(),
            trust: letter.trust,
            protocol,
            departure: departure.map_or(std::ptr::null_mut(), |departure| departure.0.raw()),
        };
        unsafe { crustacean_transport_receive(receiver, &raw) }.finished()
    }

    fn describe(&self, FlowReceiver(receiver): FlowReceiver) -> String {
        written(|text| unsafe { crustacean_transport_describe(receiver, text) })
    }
}

type FlowNetwork = Network<FlowTransport>;

#[exported]
pub unsafe extern "C-unwind" fn crustacean_network_open(
    transport: *mut RawTransport,
    rules: &Rules,
    id: u64,
    reserved: usize,
) -> *mut FlowNetwork {
    let network = Network::open(FlowTransport(transport), *rules, id, reserved);
    Box::into_raw(Box::new(network))
}

type FlowFailures = FailureMonitor<FlowTransport>;

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawEndpoint {
    address: RawAddress,
    token: RawUid,
}

impl From<RawEndpoint> for Endpoint {
    fn from(raw: RawEndpoint) -> Self {
        Self {
            address: raw.address.into(),
            token: raw.token.into(),
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_network_failures(
    network: &FlowNetwork,
) -> *mut FlowFailures {
    Box::into_raw(Box::new(network.failures().clone()))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_failures_drop(failures: *mut FlowFailures) {
    drop(unsafe { Box::from_raw(failures) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_failures_learn(
    failures: &FlowFailures,
    address: RawAddress,
    availability: Availability,
) {
    failures.learn(address.into(), availability);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_failures_note_disconnect(
    failures: &FlowFailures,
    address: RawAddress,
) {
    failures.note_disconnect(address.into());
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_failures_note_breach(
    failures: &FlowFailures,
    endpoint: RawEndpoint,
    breach: Breach,
) {
    match breach {
        Breach::Missing => failures.note_missing(endpoint.into()),
        Breach::Forbidden => failures.note_forbidden(endpoint.into()),
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_failures_of_address(
    failures: &FlowFailures,
    address: RawAddress,
) -> Availability {
    failures.of_address(address.into())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_failures_of_endpoint(
    failures: &FlowFailures,
    endpoint: RawEndpoint,
) -> Availability {
    failures.of_endpoint(endpoint.into())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_failures_breaches(
    failures: &FlowFailures,
    endpoint: RawEndpoint,
    breaches: Collector<Breach>,
) {
    breaches.extend(failures.breach(endpoint.into()));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_failures_next_change(
    failures: &FlowFailures,
    endpoint: RawEndpoint,
    completion: RawCompletion,
) -> u64 {
    completion.run(failures.clone().next_change(endpoint.into()))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_failures_until_disconnected(
    failures: &FlowFailures,
    endpoint: RawEndpoint,
    completion: RawCompletion,
) -> u64 {
    completion.run(failures.clone().until_disconnected(endpoint.into()))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_failures_until(
    failures: &FlowFailures,
    endpoint: RawEndpoint,
    wanted: Availability,
    completion: RawCompletion,
) -> u64 {
    completion.run(failures.clone().until(endpoint.into(), wanted))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_failures_until_failed_for(
    failures: &FlowFailures,
    endpoint: RawEndpoint,
    seconds: f64,
    slope: f64,
    completion: RawCompletion,
) -> u64 {
    let endurance = Endurance { seconds, slope };
    completion.run(
        failures
            .clone()
            .until_failed_for(endpoint.into(), endurance),
    )
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_network_recently_parted(
    network: &FlowNetwork,
    addresses: Collector<RawAddress>,
) {
    let parted = network.recently_parted();
    addresses.extend(parted.keys().map(|address| (*address).into()));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_network_close(network: *mut FlowNetwork) {
    let network = unsafe { Box::from_raw(network) };
    network.close();
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_network_listen(
    network: &FlowNetwork,
    address: RawAddress,
    completion: RawCompletion,
) -> u64 {
    completion.run(Entrance(network.clone()).listen(address.into()))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_network_reserve(
    network: &FlowNetwork,
    token: RawUid,
    stream: RawStream,
) {
    let reserved = network.reserve(token.into(), stream.into());
    reserved.unwrap_or_else(raised);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_network_insert(
    network: &FlowNetwork,
    token: RawUid,
    stream: RawStream,
) -> RawUid {
    network.insert(stream.into(), token.into()).into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_network_insert_adjacent(
    network: &FlowNetwork,
    streams: Items<RawStream>,
    tokens: Collector<RawUid>,
) {
    let streams = unsafe { streams.to_vec() }.into_iter();
    let streams: Vec<Stream<FlowReceiver>> = streams.map(Stream::from).collect();
    let placed = network.insert_adjacent(&streams);
    tokens.extend(placed.into_iter().map(RawUid::from));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_network_remove(
    network: &FlowNetwork,
    token: RawUid,
    receiver: *mut RawReceiver,
) {
    network.remove(token.into(), FlowReceiver(receiver));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_network_refer(
    network: &FlowNetwork,
    address: RawAddress,
) {
    network.refer(address.into());
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_network_release(
    network: &FlowNetwork,
    address: RawAddress,
    token: RawUid,
) {
    network.release(address.into(), token.into());
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_network_reset(
    network: &FlowNetwork,
    address: RawAddress,
) {
    network.reset(address.into());
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_network_send(
    network: &FlowNetwork,
    message: NonNull<RawMessage>,
    token: RawUid,
    contact: RawContact,
    manner: Manner,
) -> RawSent {
    let message = FlowMessage(message);
    let content = Content::Message(&message);
    let sent = network.send(content, token.into(), Contact::from(&contact), manner);
    let Sent { peer, promise } = sent.unwrap_or_else(raised);
    RawSent {
        peer: peer.map_or(std::ptr::null_mut(), |peer| peer.raw.raw),
        promise: promise.map_or(std::ptr::null_mut(), |FlowPromise(promise)| promise),
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_network_hand_over_strangers(
    network: &FlowNetwork,
    strangers: Collector<RawStranger>,
) {
    let lasting = network.hand_over_strangers().into_iter();
    strangers.extend(
        lasting.map(|(address, Stranger { connection, since })| RawStranger {
            address: address.into(),
            connection,
            since,
        }),
    );
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_network_stranger_noticed(
    network: &FlowNetwork,
    completion: RawCompletion,
) -> u64 {
    completion.run(network.stranger_noticed().into_future())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_network_has_incompatible(network: &FlowNetwork) -> i32 {
    network.has_incompatible().into()
}
