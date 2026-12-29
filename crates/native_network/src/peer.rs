use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, VecDeque},
    io::IoSlice,
    rc::Rc,
};

use bytes::{Buf, Bytes};
use crustacean_core::sketch::Sketch;
use crustacean_runtime::{
    fault::Fault,
    promise::Promised,
    trigger::{Trigger, Watched},
};
use crustacean_transport::station::{
    Attempts, Content, Correspondent, Latency, Logged, Reliability, Rules, Standing, Summary,
};
use crustacean_wire::{greeting::ProtocolVersion, uid::Uid};

use crate::{draft::NativeDraft, link::TcpLink};

const ACCURACY: f64 = 0.1;
const MOST_CHUNKS: usize = 64;

#[derive(Default)]
pub struct Outbox {
    unsent: RefCell<VecDeque<Bytes>>,
    promised: RefCell<BTreeMap<u64, Bytes>>,
    issued: Cell<u64>,
}

impl Outbox {
    pub fn push(&self, packet: Bytes) {
        self.unsent.borrow_mut().push_back(packet);
    }

    pub fn promise(&self, packet: Bytes) -> u64 {
        let ticket = self.issued.replace(self.issued.get() + 1);
        self.promised.borrow_mut().insert(ticket, packet);
        ticket
    }

    pub fn release(&self, ticket: u64) {
        self.promised.borrow_mut().remove(&ticket);
    }

    fn start_over(&self) {
        let promised = self.promised.borrow();
        self.unsent.replace(promised.values().cloned().collect());
    }

    fn forget(&self, bytes: usize) {
        let mut unsent = self.unsent.borrow_mut();
        let mut left = bytes;
        while let Some(packet) = unsent.front_mut().filter(|_| left > 0) {
            let sent = left.min(packet.len());
            packet.advance(sent);
            left -= sent;
            if packet.is_empty() {
                unsent.pop_front();
            }
        }
    }
}

struct State {
    standing: Standing,
    logged: Logged,
    attempts: Attempts,
    pings: RefCell<Sketch>,
    connects: RefCell<Sketch>,
    outbox: Rc<Outbox>,
    protocol: Watched<Option<ProtocolVersion>>,
    departure: Trigger,
}

#[derive(Clone)]
pub struct NativePeer(Rc<State>);

impl NativePeer {
    pub fn new(now: f64, rules: &Rules) -> Self {
        let standing = Standing::default();
        standing.compatible.set(true);
        standing.idle.set(true);
        standing.reconnection_delay.set(rules.first_reconnection);
        standing.references.set(-1);
        standing.data_sent_at.set(now);
        Self(Rc::new(State {
            standing,
            logged: Logged::default(),
            attempts: Attempts::default(),
            pings: RefCell::new(Sketch::accurate_to(ACCURACY)),
            connects: RefCell::new(Sketch::accurate_to(ACCURACY)),
            outbox: Rc::default(),
            protocol: Watched::new(None),
            departure: Trigger::default(),
        }))
    }

    pub fn protocol(&self) -> Option<ProtocolVersion> {
        self.0.protocol.get()
    }

    pub fn protocol_changed(&self) -> Promised<()> {
        self.0.protocol.next_change()
    }

    fn sketch(&self, latency: Latency) -> &RefCell<Sketch> {
        match latency {
            Latency::Ping => &self.0.pings,
            Latency::Connect => &self.0.connects,
        }
    }
}

impl Correspondent for NativePeer {
    type Link = TcpLink;
    type Departure = Promised<()>;
    type Message = Bytes;
    type Draft = NativeDraft;

    fn standing(&self) -> &Standing {
        &self.0.standing
    }

    fn logged(&self) -> &Logged {
        &self.0.logged
    }

    fn attempts(&self) -> &Attempts {
        &self.0.attempts
    }

    fn note_latency(&self, latency: Latency, seconds: f64) {
        self.sketch(latency).borrow_mut().add(seconds);
    }

    fn latencies(&self, latency: Latency) -> Summary {
        let sketch = self.sketch(latency).borrow();
        Summary {
            shortest: sketch.least(),
            longest: sketch.greatest(),
            mean: sketch.mean(),
            median: sketch.median(),
            ninetieth: sketch.percentile(0.9),
            population: sketch.population(),
        }
    }

    fn clear_latencies(&self) {
        self.0.pings.borrow_mut().clear();
        self.0.connects.borrow_mut().clear();
    }

    fn has_unsent(&self) -> bool {
        !self.0.outbox.unsent.borrow().is_empty()
    }

    fn has_reliable(&self) -> bool {
        !self.0.outbox.promised.borrow().is_empty()
    }

    fn write(&self, link: &TcpLink, limit: usize) -> Result<usize, Fault> {
        let unsent = self.0.outbox.unsent.borrow();
        let mut left = limit;
        let chunks: Vec<IoSlice> = unsent
            .iter()
            .take(MOST_CHUNKS)
            .map(|packet| {
                let len = packet.len().min(left);
                left -= len;
                IoSlice::new(&packet[..len])
            })
            .filter(|chunk| !chunk.is_empty())
            .collect();
        link.write(&chunks)
    }

    fn forget_sent(&self, bytes: usize) {
        self.0.outbox.forget(bytes);
    }

    fn prepend(&self, greeting: &[u8]) {
        let mut unsent = self.0.outbox.unsent.borrow_mut();
        unsent.push_front(Bytes::copy_from_slice(greeting));
    }

    fn discard_unreliable(&self) {
        self.0.outbox.start_over();
    }

    fn draft(
        &self,
        content: Content<Bytes>,
        token: Uid,
        header: usize,
        reliability: Reliability,
    ) -> Result<NativeDraft, Fault> {
        let own = message(&content);
        let chunks = [&token.to_bytes()[..], &own];
        Ok(NativeDraft::new(
            &self.0.outbox,
            header,
            chunks,
            reliability,
        ))
    }

    fn learn_protocol(&self, protocol: Option<ProtocolVersion>) {
        self.0.protocol.set(protocol);
    }

    fn departure(&self) -> Promised<()> {
        self.0.departure.next()
    }

    fn depart(&self) {
        self.0.departure.fire();
    }
}

pub fn message(content: &Content<Bytes>) -> Bytes {
    match content {
        Content::Message(message) => (*message).clone(),
        Content::Token(token) => crustacean_wire::packet::encode(token).finish(),
    }
}
