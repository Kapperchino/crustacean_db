use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, VecDeque},
    io::IoSlice,
    rc::Rc,
};

use bytes::{Buf, Bytes, BytesMut};
use crustacean_core::sketch::Sketch;
use crustacean_runtime::{
    fault::Fault,
    promise::Promised,
    trigger::{Trigger, Watched},
};
use crustacean_transport::station::{
    Attempts, Content, Correspondent, Latency, Logged, Reliability, Standing, Summary,
};
use crustacean_wire::{greeting::ProtocolVersion, uid::Uid};

use crate::{draft::NativeDraft, link::TcpLink, rules::NetworkRules};

const MOST_CHUNKS: usize = 64;
const SMALL_PACKET: usize = 4_096;
const GATHERED: usize = 65_536;

#[derive(Default)]
struct Unsent {
    packets: VecDeque<Bytes>,
    gathered: BytesMut,
}

impl Unsent {
    fn is_empty(&self) -> bool {
        self.packets.is_empty() && self.gathered.is_empty()
    }

    fn push(&mut self, packet: Bytes) {
        let is_small = packet.len() <= SMALL_PACKET;
        if !is_small || self.gathered.len() + packet.len() > GATHERED {
            let gathered = self.gathered.split().freeze();
            self.packets
                .extend((!gathered.is_empty()).then_some(gathered));
        }
        match is_small {
            true => self.gathered.extend_from_slice(&packet),
            false => self.packets.push_back(packet),
        }
    }

    fn chunks(&self, limit: usize) -> Vec<IoSlice<'_>> {
        let gathered = std::iter::once(&self.gathered[..]);
        let packets = self.packets.iter().map(|packet| &packet[..]);
        let mut left = limit;
        packets
            .chain(gathered)
            .take(MOST_CHUNKS)
            .map(|packet| {
                let len = packet.len().min(left);
                left -= len;
                IoSlice::new(&packet[..len])
            })
            .filter(|chunk| !chunk.is_empty())
            .collect()
    }

    fn forget(&mut self, bytes: usize) {
        let mut left = bytes;
        while let Some(packet) = self.packets.front_mut().filter(|_| left > 0) {
            let sent = left.min(packet.len());
            packet.advance(sent);
            left -= sent;
            if packet.is_empty() {
                self.packets.pop_front();
            }
        }
        self.gathered.advance(left);
    }
}

#[derive(Default)]
pub struct Outbox {
    unsent: RefCell<Unsent>,
    promised: RefCell<BTreeMap<u64, Bytes>>,
    issued: Cell<u64>,
}

impl Outbox {
    pub fn push(&self, packet: Bytes) {
        self.unsent.borrow_mut().push(packet);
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
        self.unsent.replace(Unsent {
            packets: promised.values().cloned().collect(),
            gathered: BytesMut::new(),
        });
    }

    fn forget(&self, bytes: usize) {
        self.unsent.borrow_mut().forget(bytes);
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
    pub fn new(now: f64, rules: &NetworkRules) -> Self {
        let accuracy = rules.accuracy;
        let standing = Standing::default();
        standing.compatible.set(true);
        standing.idle.set(true);
        standing
            .reconnection_delay
            .set(rules.transport.first_reconnection);
        standing.references.set(-1);
        standing.data_sent_at.set(now);
        Self(Rc::new(State {
            standing,
            logged: Logged::default(),
            attempts: Attempts::default(),
            pings: RefCell::new(Sketch::accurate_to(accuracy)),
            connects: RefCell::new(Sketch::accurate_to(accuracy)),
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
        link.write(&unsent.chunks(limit))
    }

    fn forget_sent(&self, bytes: usize) {
        self.0.outbox.forget(bytes);
    }

    fn prepend(&self, greeting: &[u8]) {
        let mut unsent = self.0.outbox.unsent.borrow_mut();
        let greeting = Bytes::copy_from_slice(greeting);
        unsent.packets.push_front(greeting);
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

#[cfg(test)]
mod tests {
    use super::*;

    fn sent(unsent: &mut Unsent, limit: usize) -> Vec<u8> {
        let chunks = unsent.chunks(limit);
        let sent: Vec<u8> = chunks.iter().flat_map(|chunk| chunk.to_vec()).collect();
        drop(chunks);
        unsent.forget(sent.len());
        sent
    }

    #[test]
    fn packets_of_all_sizes_are_sent_in_their_order() {
        let sizes = [10, 5_000, 300, 4_096, 4_097, 1, 70_000, 20];
        let packets = (0..400).map(|number| {
            let size = sizes[number % sizes.len()];
            Bytes::from(vec![number as u8; size])
        });
        let packets: Vec<Bytes> = packets.collect();
        let mut unsent = Unsent::default();
        let mut heard = Vec::new();
        packets.iter().for_each(|packet| {
            unsent.push(packet.clone());
            heard.extend(sent(&mut unsent, 3_333));
        });
        while !unsent.is_empty() {
            heard.extend(sent(&mut unsent, 100_000));
        }
        assert!(heard == packets.concat());
    }

    #[test]
    fn small_packets_share_a_chunk() {
        let mut unsent = Unsent::default();
        (0..200).for_each(|_| unsent.push(Bytes::from_static(&[7; 280])));
        assert_eq!(unsent.chunks(usize::MAX).len(), 1);
        assert_eq!(sent(&mut unsent, usize::MAX).len(), 56_000);
        assert!(unsent.is_empty());
    }
}
