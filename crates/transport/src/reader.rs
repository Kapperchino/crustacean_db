use std::{ops::Range, rc::Rc};

use crustacean_core::{
    address::{Address, PRIVATE},
    error::ErrorCode,
};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Odds, Setting, Site},
    priority::Priority,
    promise::Promise,
};
use crustacean_wire::{greeting::ProtocolVersion, uid::Uid};
use xxhash_rust::xxh3::xxh3_64;

use crate::{
    delivery::Post,
    introduction::{Introduction, SHORTEST},
    network::{Network, Opening, Peer, is_stream},
    station::{Block, BlockOf, Correspondent, Counter, DepartureOf, Letter, Link, Station, Trust},
};

const LENGTH: usize = 4;
const CHECKSUM: usize = 8;
const CORRUPTION: Site = Site {
    component: "Transport",
    number: 1,
};
const CORRUPTION_ODDS: f64 = 0.0001;
const TOO_LARGE: Fault = Fault::genuine(ErrorCode::PLATFORM_ERROR);
const CORRUPT: Fault = Fault::genuine(ErrorCode::CHECKSUM_FAILED);
const INCOMPATIBLE: Fault = Fault::genuine(ErrorCode::INCOMPATIBLE_PROTOCOL_VERSION);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Acquaintance {
    Expected,
    Compatible,
    Incompatible,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Flow {
    Drained,
    More,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Integrity {
    Untouched,
    Corrupted,
}

struct Buffer<B> {
    block: B,
    begin: usize,
    end: usize,
    len: usize,
}

struct Frame {
    checksum: Option<u64>,
    body: Range<usize>,
}

impl<B: Block> Buffer<B> {
    fn waiting(&self) -> &[u8] {
        self.block.bytes(self.begin..self.end)
    }

    fn length(&self) -> Option<u32> {
        self.waiting()
            .first_chunk::<LENGTH>()
            .map(|length| u32::from_le_bytes(*length))
    }
}

pub struct Reader<S: Station> {
    network: Network<S>,
    link: S::Link,
    peer: Option<Rc<Peer<S>>>,
    introduced: Promise<Rc<Peer<S>>>,
    buffer: Buffer<BlockOf<S>>,
    address: Address,
    trust: Trust,
    protocol: ProtocolVersion,
    acquaintance: Acquaintance,
}

impl<S: Station> Reader<S> {
    pub fn outgoing(network: &Network<S>, link: S::Link, peer: Rc<Peer<S>>) -> Self {
        Self::new(network, link, Some(peer), Promise::default())
    }

    pub fn incoming(network: &Network<S>, link: S::Link, introduced: Promise<Rc<Peer<S>>>) -> Self {
        Self::new(network, link, None, introduced)
    }

    fn new(
        network: &Network<S>,
        link: S::Link,
        peer: Option<Rc<Peer<S>>>,
        introduced: Promise<Rc<Peer<S>>>,
    ) -> Self {
        let (station, address) = (network.station(), link.far_end());
        let trust = match (station.allows(address), link.trust()) {
            (Trust::Trusted, Trust::Trusted) => Trust::Trusted,
            _ => Trust::Untrusted,
        };
        Self {
            network: network.clone(),
            peer,
            introduced,
            buffer: Buffer {
                block: station.empty_block(0),
                begin: 0,
                end: 0,
                len: 0,
            },
            address,
            trust,
            protocol: ProtocolVersion(0),
            acquaintance: Acquaintance::Expected,
            link,
        }
    }

    fn station(&self) -> &S {
        self.network.station()
    }

    pub async fn read(mut self) -> Result<(), Fault> {
        (self.peer.is_some() || !self.address.is_public())
            .then_some(())
            .ok_or_else(|| Fault::violated("a visitor comes from a private address"))?;
        let network = self.network.clone();
        let station = network.station();
        loop {
            while self.absorb().await? == Flow::More {
                if let Some(turn) = station.give_way(Priority::READ_SOCKET) {
                    turn.await?;
                }
            }
            self.link.readable().await?;
            station.pause(0.0, Priority::READ_SOCKET).await?;
        }
    }

    async fn absorb(&mut self) -> Result<Flow, Fault> {
        let room = self.make_room()?;
        let total = self.fill().await?;
        if let Some(peer) = &self.peer {
            let received = &peer.raw.standing().received;
            received.set(received.get() + total as i64);
        }
        if total > 0 {
            self.meet().await?;
            self.scan()?;
        }
        Ok(match total > 0 && total == room {
            true => Flow::More,
            false => Flow::Drained,
        })
    }

    fn make_room(&mut self) -> Result<usize, Fault> {
        let rules = self.network.rules();
        if self.buffer.len - self.buffer.end < rules.smallest_room as usize {
            let len = match self.buffer.length() {
                None => rules.smallest_buffer as usize,
                Some(length) => {
                    self.limit(length)?;
                    let words = match self.address.is_encrypted() {
                        true => 2,
                        false => 3,
                    };
                    (length as usize + LENGTH * words).max(rules.smallest_buffer as usize)
                }
            };
            let block = self.station().empty_block(len);
            block.copy_from(&self.buffer.block, self.buffer.begin..self.buffer.end);
            self.buffer = Buffer {
                block,
                begin: 0,
                end: self.buffer.end - self.buffer.begin,
                len,
            };
        }
        Ok(self.buffer.len - self.buffer.end)
    }

    fn receive(&self) -> Result<usize, Fault> {
        let room = self.buffer.len - self.buffer.end;
        match room.min(self.network.rules().largest_send as usize) {
            0 => Ok(0),
            len => {
                let place = self.buffer.end..self.buffer.end + len;
                self.link.read(&self.buffer.block, place)
            }
        }
    }

    async fn fill(&mut self) -> Result<usize, Fault> {
        let mut total = 0;
        let mut latest = self.receive()?;
        while latest > 0 {
            if let Some(turn) = self.station().give_way(Priority::READ_SOCKET) {
                turn.await?;
            }
            total += latest;
            self.buffer.end += latest;
            latest = self.receive()?;
        }
        Ok(total)
    }

    fn limit(&self, length: u32) -> Result<(), Fault> {
        match i64::from(length) > self.network.rules().largest_packet {
            true => {
                self.station().report(
                    Event::new(Severity::Error, c"PacketLimitExceeded")
                        .unnamed()
                        .detail(c"FromPeer", self.address.to_string())
                        .detail(c"Length", i64::from(length as i32)),
                );
                Err(TOO_LARGE)
            }
            false => Ok(()),
        }
    }

    async fn meet(&mut self) -> Result<(), Fault> {
        let waiting = self.buffer.waiting();
        let is_expected = self.acquaintance == Acquaintance::Expected;
        if is_expected && waiting.len() >= SHORTEST {
            let len = Introduction::len(waiting)?;
            if waiting.len() as i32 >= len {
                let introduction = Introduction::parse(waiting)?;
                self.acknowledge(introduction, len as usize).await?;
            }
        }
        Ok(())
    }

    fn origin(&self, introduction: &Introduction) -> Address {
        match introduction.port {
            0 => self.link.far_end(),
            port => Address {
                flags: PRIVATE,
                ip: introduction.ip,
                port,
                origin: crustacean_core::address::Origin::Literal,
            },
        }
    }

    fn judge(&self, introduction: &Introduction) -> Result<Acquaintance, Fault> {
        let (station, connection) = (self.station(), introduction.connection);
        let is_compatible = introduction.protocol.is_for_objects()
            && introduction.protocol.is_compatible_with(station.protocol());
        match is_compatible {
            true => {
                let far_end = self.link.far_end().to_string();
                station.report(
                    Event::info(c"ConnectionEstablished")
                        .about(self.link.id())
                        .once_per_second()
                        .detail(c"Peer", far_end.clone())
                        .detail(c"PeerAddress", far_end)
                        .detail(c"ConnectionId", connection.to_string()),
                );
                Ok(Acquaintance::Compatible)
            }
            false => {
                self.reject(introduction);
                match introduction.protocol.has_inexpensive_clients() {
                    true => Ok(Acquaintance::Incompatible),
                    false => {
                        let peer = self.peer.iter();
                        peer.for_each(|peer| peer.raw.learn_protocol(Some(introduction.protocol)));
                        Err(INCOMPATIBLE)
                    }
                }
            }
        }
    }

    fn reject(&self, introduction: &Introduction) {
        let connection = introduction.connection;
        let origin = self.origin(introduction);
        match self.network.is_companion(connection) {
            true if connection > 1 => self.network.note_companion(connection),
            true => {}
            false => {
                let port = match connection {
                    1 => origin.port,
                    _ => 0,
                };
                let spelled = |protocol: ProtocolVersion| format!("0x{:016X}", protocol.version());
                let stranger = Address { port, ..origin };
                self.network.reject(stranger, connection, || {
                    Event::new(Severity::Warning, c"ConnectionRejected")
                        .about(self.link.id())
                        .detail(c"Reason", "IncompatibleProtocolVersion")
                        .detail(c"LocalVersion", spelled(self.station().protocol()))
                        .detail(c"RejectedVersion", spelled(introduction.protocol))
                        .detail(c"Peer", origin.to_string())
                        .detail(c"PeerAddress", origin.to_string())
                        .detail(c"ConnectionId", connection.to_string())
                });
            }
        }
    }

    async fn acknowledge(&mut self, introduction: Introduction, len: usize) -> Result<(), Fault> {
        let acquaintance = self.judge(&introduction)?;
        if introduction.connection > 1 {
            self.network.note_companion(introduction.connection);
        }
        self.buffer.begin += len;
        self.protocol = introduction.protocol;
        let peer = match self.peer.clone() {
            Some(peer) => {
                let place = Address {
                    flags: PRIVATE,
                    ip: introduction.ip,
                    port: introduction.port,
                    origin: crustacean_core::address::Origin::Literal,
                };
                self.station().report(
                    Event::info(c"ConnectedOutgoing")
                        .unnamed()
                        .once_per_second()
                        .detail(c"PeerAddr", place.to_string())
                        .detail(c"PeerAddress", place.to_string()),
                );
                self.settle(&peer, acquaintance);
                (introduction.port == self.address.port)
                    .then_some(())
                    .ok_or_else(|| Fault::violated("a peer listens where it was dialled"))?;
                peer
            }
            None => {
                if introduction.port != 0 {
                    self.address = Address {
                        flags: self.address.flags & !PRIVATE,
                        ip: introduction.ip,
                        port: introduction.port,
                        origin: self.address.origin,
                    };
                }
                let peer = self.network.acquaint(self.address, Opening::Incoming);
                self.settle(&peer, acquaintance);
                self.introduced.settle(Ok(peer.clone()));
                self.station().pause(0.0, Priority::DEFAULT_DELAY).await?;
                peer
            }
        };
        peer.raw.learn_protocol(Some(self.protocol));
        Ok(())
    }

    fn settle(&mut self, peer: &Rc<Peer<S>>, acquaintance: Acquaintance) {
        let is_compatible = acquaintance == Acquaintance::Compatible;
        self.peer = Some(peer.clone());
        self.acquaintance = acquaintance;
        peer.raw.standing().compatible.set(is_compatible);
        if !is_compatible {
            self.network.count_incompatible();
        }
    }

    fn scan(&mut self) -> Result<(), Fault> {
        let is_readable = match self.acquaintance {
            Acquaintance::Expected => None,
            Acquaintance::Compatible => Some(true),
            Acquaintance::Incompatible => Some(self.protocol.has_stable_interfaces()),
        };
        match (is_readable, self.peer.clone()) {
            (Some(true), Some(peer)) => {
                let departure = peer.raw.departure();
                while let Some(frame) = self.frame()? {
                    self.verify(&frame)?;
                    self.dispatch(&frame, &departure)?;
                    self.buffer.begin = frame.body.end;
                }
            }
            (Some(false), Some(peer)) => {
                self.buffer.begin = self.buffer.end;
                peer.pulse.fire();
            }
            _ => {}
        }
        Ok(())
    }

    fn frame(&self) -> Result<Option<Frame>, Fault> {
        let waiting = self.buffer.waiting();
        let header = match self.address.is_encrypted() {
            true => LENGTH,
            false => LENGTH + CHECKSUM,
        };
        let length = self.buffer.length().filter(|_| waiting.len() >= header);
        length.iter().try_for_each(|length| self.limit(*length))?;
        let whole = length.filter(|length| waiting.len() - header >= *length as usize);
        whole
            .map(|length| {
                self.fit(length)?;
                let begin = self.buffer.begin + header;
                Ok(Frame {
                    checksum: waiting[LENGTH..header]
                        .first_chunk()
                        .map(|checksum| u64::from_le_bytes(*checksum)),
                    body: begin..begin + length as usize,
                })
            })
            .transpose()
    }

    fn fit(&self, length: u32) -> Result<(), Fault> {
        match (length as usize >= Uid::SIZE, self.station().setting()) {
            (true, _) => Ok(()),
            (false, Setting::Simulated) => Err(Fault::violated("a packet holds a token")),
            (false, Setting::Real) => {
                self.station().report(
                    Event::new(Severity::Error, c"PacketTooSmall")
                        .unnamed()
                        .detail(c"FromPeer", self.address.to_string())
                        .detail(c"Length", i64::from(length)),
                );
                Err(TOO_LARGE)
            }
        }
    }

    fn corrupt(&self, body: &Range<usize>) -> Integrity {
        let station = self.station();
        let is_corrupted = self.link.is_corruptible()
            && station.misbehaves(CORRUPTION, Odds::Chance(CORRUPTION_ODDS));
        match is_corrupted {
            false => Integrity::Untouched,
            true => {
                self.link.note_corruption();
                station.report(Event::info(c"BitsFlip").unnamed());
                let flips = 32 - f64::from(station.random_bits()).log2().floor() as i32;
                let len = (body.end - body.start) as u32;
                let place = || (station.random_bits() % len, station.between(0..8) as u32);
                let flip = |(byte, bit): (u32, u32)| {
                    self.buffer.block.flip(body.start + byte as usize, bit);
                };
                let first = place();
                flip(first);
                (1..flips)
                    .map(|_| place())
                    .filter(|other| *other != first)
                    .for_each(flip);
                Integrity::Corrupted
            }
        }
    }

    fn verify(&self, frame: &Frame) -> Result<(), Fault> {
        match frame.checksum {
            None => Ok(()),
            Some(expected) => {
                let integrity = self.corrupt(&frame.body);
                let found = xxh3_64(self.buffer.block.bytes(frame.body.clone()));
                let event = |severity, kind| {
                    Event::new(severity, kind)
                        .unnamed()
                        .detail(c"PacketChecksum", expected.to_string())
                        .detail(c"CalculatedChecksum", found.to_string())
                };
                match (integrity, found == expected) {
                    (Integrity::Untouched, true) => Ok(()),
                    (Integrity::Corrupted, true) => {
                        self.station()
                            .report(event(Severity::Error, c"ChecksumMatchUnexp"));
                        Ok(())
                    }
                    (Integrity::Corrupted, false) => {
                        let mismatch = event(Severity::Info, c"ChecksumMismatchExp");
                        self.station()
                            .report(mismatch.detail(c"PeerAddress", self.address.to_string()));
                        Err(CORRUPT)
                    }
                    (Integrity::Untouched, false) => {
                        self.station()
                            .report(event(Severity::Alarm, c"ChecksumMismatchUnexp"));
                        Err(CORRUPT)
                    }
                }
            }
        }
    }

    fn dispatch(&self, frame: &Frame, departure: &DepartureOf<S>) -> Result<(), Fault> {
        let station = self.station();
        let bytes = self.buffer.block.bytes(frame.body.clone());
        let token = bytes
            .first_chunk()
            .filter(|_| bytes.len() > Uid::SIZE)
            .map(|token| Uid::from_bytes(*token))
            .ok_or_else(|| Fault::violated("a packet holds a message"));
        station.count(Counter::PacketsReceived, 1);
        let token = token?;
        if bytes.len() as i64 > self.network.rules().warned_packet {
            station.report(
                Event::new(Severity::Warning, c"LargePacketReceived")
                    .unnamed()
                    .once_per_second()
                    .detail(c"FromPeer", self.address.to_string())
                    .detail(c"Length", bytes.len())
                    .detail(c"Token", token.to_string()),
            );
        }
        let priority = self.network.priority(token);
        if priority.is_some() || is_stream(token) {
            let letter = Letter {
                block: self.buffer.block.clone(),
                place: frame.body.start + Uid::SIZE..frame.body.end,
                sender: crustacean_core::address::Contact {
                    primary: self.address,
                    secondary: None,
                },
                trust: self.trust,
                protocol: ProtocolVersion(self.protocol.version()),
                departure: Some(departure.clone()),
            };
            Post::of(&self.network).deliver(token, priority, letter);
        }
        Ok(())
    }
}

impl<S: Station> Drop for Reader<S> {
    fn drop(&mut self) {
        if self.acquaintance == Acquaintance::Incompatible {
            self.network.discount_incompatible();
        }
    }
}
