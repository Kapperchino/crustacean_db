use crustacean_core::version::Version;

use crate::{
    message::{Entry, Frame, Message, Opening, Page, Scroll},
    position::{LogVersion, Position},
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Protocol(pub u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Spill {
    Partial,
    Only,
}

#[derive(Clone)]
pub struct Reply<P> {
    pub page: P,
    pub begin: Option<Version>,
    pub end: Version,
    pub popped: Option<Version>,
    pub known: Known,
    pub spill: Spill,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Known {
    pub latest: Version,
    pub committed: Version,
}

#[derive(Clone, Copy)]
enum Place {
    Message { version: LogVersion, frame: Frame },
    Clear(LogVersion),
}

#[derive(Clone)]
struct Delivery<P> {
    scroll: Scroll<P>,
    end: Version,
}

#[derive(Clone)]
pub struct Reader<P> {
    place: Place,
    end: LogVersion,
    popped: Version,
    known: Known,
    protocol: Protocol,
    delivery: Option<Delivery<P>>,
}

impl<P: Page> Delivery<P> {
    fn next_message(&mut self, version: Version) -> Place {
        let Entry { sub, frame } = self.scroll.next_entry();
        Place::Message {
            version: LogVersion { version, sub },
            frame,
        }
    }
}

impl<P: Page> Reader<P> {
    pub fn new(begin: Version, end: Version) -> Self {
        Self {
            place: Place::Clear(LogVersion::start_of(begin)),
            end: LogVersion::start_of(end),
            popped: Version(0),
            known: Known::default(),
            protocol: Protocol::default(),
            delivery: None,
        }
    }

    pub fn snapshot(&self) -> Self {
        Self {
            place: match self.place {
                Place::Message { version, .. } if version >= self.end => Place::Clear(version),
                place => place,
            },
            known: Known::default(),
            protocol: Protocol::default(),
            ..self.clone()
        }
    }

    pub fn position(&self) -> Position {
        match self.place {
            Place::Message { version, .. } => Position::Message(version),
            Place::Clear(version) => Position::Clear(version),
        }
    }

    pub fn message(&self) -> Option<Message<P>> {
        match (self.place, &self.delivery) {
            (Place::Message { frame, .. }, Some(delivery)) => {
                Some(Message::new(delivery.scroll.page().clone(), frame))
            }
            (Place::Message { .. }, None) | (Place::Clear(_), _) => None,
        }
    }

    pub fn popped(&self) -> Version {
        self.popped
    }

    pub fn known(&self) -> Known {
        self.known
    }

    pub fn protocol(&self) -> Protocol {
        self.protocol
    }

    pub fn set_protocol(&mut self, protocol: Protocol) {
        self.protocol = protocol;
    }

    pub fn is_exhausted(&self) -> bool {
        self.position().version() >= self.end
    }

    pub fn finish_here(&mut self) {
        self.end = LogVersion::start_of(self.position().version().version);
    }

    pub fn accept(&mut self, reply: Reply<P>) {
        let resume = self.position().version();
        self.popped = reply.popped.map_or(self.popped, |popped| {
            self.popped.max(popped).min(self.end.version)
        });
        self.known = reply.known;
        self.protocol = Protocol::default();
        self.delivery = Some(Delivery {
            scroll: Scroll::unrolled(reply.page),
            end: reply.end,
        });
        self.step();
        self.advance_to(resume);
    }

    pub fn advance(&mut self) {
        assert!(
            self.position().has_message(),
            "only a cursor on a message moves to the next"
        );
        self.step();
    }

    pub fn advance_to(&mut self, target: LogVersion) {
        while matches!(self.place, Place::Message { version, .. } if version < target) {
            self.step();
        }
        self.place = match self.place {
            Place::Clear(version) => Place::Clear(version.max(target)),
            message => message,
        };
    }

    fn step(&mut self) {
        let current = self.position().version().version;
        let delivery = self
            .delivery
            .as_mut()
            .expect("messages arrive in a delivery");
        self.place = match delivery.scroll.open() {
            Opening::Nothing => {
                Place::Clear(LogVersion::start_of(delivery.end.min(self.end.version)))
            }
            Opening::Version(version) if LogVersion::start_of(version) >= self.end => {
                Place::Clear(self.end)
            }
            Opening::Version(version) => delivery.next_message(version),
            Opening::Message => delivery.next_message(current),
        };
    }
}
