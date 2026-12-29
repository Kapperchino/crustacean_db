use std::rc::Rc;

use crustacean_core::address::{Contact, UNKNOWN};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    priority::Priority,
};
use crustacean_wire::uid::Uid;
use futures::FutureExt;
use xxhash_rust::xxh3::{Xxh3, xxh3_64};

use crate::{
    network::{Network, Opening, PING, Peer, is_stream},
    station::{
        Audited, Content, Copied, Correspondent, Counter, Draft, Letter, MessageOf, PromiseOf,
        Reliability, Role, Service, Station, Trust,
    },
};

const NOT_FOUND: Uid = Uid::well_known(0);
const UNAUTHORIZED: Uid = Uid::well_known(2);
const LENGTH: usize = 4;
const CHECKSUM: usize = 8;

pub struct Post<S: Station> {
    network: Network<S>,
}

#[derive(Default)]
enum Digest {
    #[default]
    Nothing,
    Whole(u64),
    Stream(Box<Xxh3>),
}

impl Digest {
    fn including(self, chunk: &[u8], left: usize) -> Self {
        match self {
            Self::Nothing if chunk.len() == left => Self::Whole(xxh3_64(chunk)),
            Self::Nothing => {
                let mut stream = Box::new(Xxh3::new());
                stream.update(chunk);
                Self::Stream(stream)
            }
            Self::Stream(mut stream) => {
                stream.update(chunk);
                Self::Stream(stream)
            }
            whole @ Self::Whole(_) => whole,
        }
    }

    fn value(&self) -> u64 {
        match self {
            Self::Nothing => xxh3_64(&[]),
            Self::Whole(value) => *value,
            Self::Stream(stream) => stream.digest(),
        }
    }
}

fn checksum(draft: &impl Draft) -> u64 {
    let (mut digest, mut left) = (Digest::default(), draft.len());
    draft.visit(&mut |chunk| {
        if !chunk.is_empty() {
            digest = std::mem::take(&mut digest).including(chunk, left);
            left -= chunk.len();
        }
    });
    digest.value()
}

impl<S: Station> Post<S> {
    pub fn of(network: &Network<S>) -> Self {
        Self {
            network: network.clone(),
        }
    }

    pub fn deliver(self, token: Uid, priority: Option<Priority>, letter: Letter<S>) {
        let priority = priority.unwrap_or(Priority::UNKNOWN_ENDPOINT);
        let is_urgent = letter.departure.is_some() && priority >= Priority::READ_SOCKET;
        let station = self.network.station().clone();
        match is_urgent {
            true => {
                station.set_priority(priority);
                self.hand(token, &letter);
            }
            false => {
                let turn = station.in_turn(priority);
                let handing = async move {
                    if turn.await.is_ok() {
                        self.hand(token, &letter);
                    }
                };
                station.spawn(handing.boxed_local());
            }
        }
    }

    pub fn deliver_locally(
        self,
        content: Content<MessageOf<S>>,
        token: Uid,
        contact: Contact,
    ) -> Result<(), Fault> {
        let Copied { block, len } = self.network.station().copied(content)?;
        (len > 0)
            .then_some(())
            .ok_or_else(|| Fault::violated("a message is never empty"))?;
        let priority = self.network.priority(token);
        if priority.is_some() || is_stream(token) {
            let letter = Letter {
                block,
                place: 0..len,
                sender: contact,
                trust: Trust::Trusted,
                protocol: crustacean_wire::greeting::ProtocolVersion::PLAIN,
                departure: None,
            };
            self.deliver(token, priority, letter);
        }
        Ok(())
    }

    fn hand(&self, token: Uid, letter: &Letter<S>) {
        let station = self.network.station();
        let receiver = self.network.receiver(token);
        let service = receiver.map(|receiver| station.serves(receiver, letter));
        match (receiver, service) {
            (Some(receiver), Some(Service::Served)) => {
                if let Err(fault) = station.receive(receiver, letter) {
                    self.complain(token, letter, fault);
                }
            }
            (Some(receiver), Some(Service::Private)) if is_stream(token) => {
                self.refuse(token, letter, receiver);
            }
            (None, _) if is_stream(token) && token.first != u64::MAX => {
                self.answer(token, NOT_FOUND, letter);
            }
            _ => {}
        }
    }

    fn complain(&self, token: Uid, letter: &Letter<S>, fault: Fault) {
        let station = self.network.station();
        let sender = letter.sender.primary.to_string();
        station.report(
            Event::error(c"ReceiverError")
                .unnamed()
                .because(fault)
                .detail(c"Token", token.to_string())
                .detail(c"Peer", sender.clone())
                .detail(c"PeerAddress", sender),
        );
        if station.role() == Role::Server {
            station.abort();
        }
    }

    fn refuse(&self, token: Uid, letter: &Letter<S>, receiver: S::Receiver) {
        let station = self.network.station();
        let sender = match letter.departure {
            Some(_) => letter.sender.primary.to_string(),
            None => UNKNOWN.to_string(),
        };
        station.audit(
            Audited::Refused,
            Event::new(Severity::Alarm, c"AttemptedRPCToPrivatePrevented")
                .unnamed()
                .detail(c"From", sender)
                .detail(c"Token", token.to_string())
                .detail(c"Receiver", station.describe(receiver)),
        );
        self.answer(token, UNAUTHORIZED, letter);
    }

    fn answer(&self, token: Uid, kind: Uid, letter: &Letter<S>) {
        let address = letter.sender.primary;
        let content = Content::Token(token);
        let answered = match self.network.is_local(address) {
            true => Self::of(&self.network).deliver_locally(content, kind, letter.sender),
            false => {
                let peer = Some(self.network.acquaint(address, Opening::Outgoing));
                self.dispatch(&peer, content, kind, Reliability::Once)
                    .map(drop)
            }
        };
        answered.unwrap_or_default();
    }

    pub fn dispatch(
        &self,
        peer: &Option<Rc<Peer<S>>>,
        content: Content<MessageOf<S>>,
        token: Uid,
        reliability: Reliability,
    ) -> Result<Option<PromiseOf<S>>, Fault> {
        self.network.station().count(Counter::PacketsGenerated, 1);
        let reachable = peer.as_ref().filter(|peer| {
            let standing = peer.raw.standing();
            (!standing.idle.get() || peer.address.is_public())
                && (standing.compatible.get() || token == PING)
        });
        reachable
            .map(|peer| self.pack(peer, content, token, reliability))
            .transpose()
    }

    fn pack(
        &self,
        peer: &Peer<S>,
        content: Content<MessageOf<S>>,
        token: Uid,
        reliability: Reliability,
    ) -> Result<PromiseOf<S>, Fault> {
        let is_first = !peer.raw.has_unsent();
        let header = match peer.address.is_encrypted() {
            true => LENGTH,
            false => LENGTH + CHECKSUM,
        };
        let draft = peer.raw.draft(content, token, header, reliability)?;
        let len = draft.len();
        let checksum = (header > LENGTH).then(|| checksum(&draft).to_le_bytes());
        let mut sealing = (len as u32).to_le_bytes().to_vec();
        sealing.extend(checksum.iter().flatten());
        self.warn(peer, token, len as i64);
        let promise = draft.seal(&sealing);
        if is_first {
            peer.data.fire();
        }
        if token != PING {
            let now = self.network.station().now();
            peer.raw.standing().data_sent_at.set(now);
        }
        Ok(promise)
    }

    fn warn(&self, peer: &Peer<S>, token: Uid, len: i64) {
        let (station, rules) = (self.network.station(), self.network.rules());
        let addressed = |severity, kind| {
            Event::new(severity, kind)
                .unnamed()
                .detail(c"ToPeer", peer.address.to_string())
                .detail(c"Length", len)
        };
        if len > rules.largest_packet {
            station.report(addressed(Severity::Error, c"PacketLimitExceeded"));
        } else if len > rules.warned_packet {
            station.report_traced(
                addressed(Severity::Warning, c"LargePacketSent")
                    .once_per_second()
                    .detail(c"Token", token.to_string()),
            );
        }
    }
}
