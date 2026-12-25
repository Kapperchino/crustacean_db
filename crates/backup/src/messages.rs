use std::{
    cell::RefCell,
    collections::VecDeque,
    fmt::{Display, Formatter},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
    permits::{Permit, Permits},
    priority::Priority,
};

use crate::{change::Kind, keys::INVALID};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Moment {
    pub version: Version,
    pub sub: u32,
}

impl Display for Moment {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}.{}", self.version.0, self.sub as i32)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Audience {
    Storage,
    Recovery,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Message {
    pub at: Moment,
    pub audience: Audience,
    pub text: Bytes,
}

impl Message {
    fn is_sealed(&self) -> bool {
        self.text.first() == Some(&Kind::SEALED.0)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Harvest {
    pub through: Version,
    pub messages: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reach {
    pub settled: Harvest,
    pub latest: Harvest,
}

impl Reach {
    fn starting_after(version: Version) -> Self {
        Self {
            settled: Harvest {
                through: INVALID,
                messages: 0,
            },
            latest: Harvest {
                through: version,
                messages: 0,
            },
        }
    }

    fn including(self, version: Version) -> Self {
        let settled = match version > self.latest.through {
            true => self.latest,
            false => self.settled,
        };
        Self {
            settled,
            latest: Harvest {
                through: version.max(self.latest.through),
                messages: self.latest.messages + 1,
            },
        }
    }
}

pub struct Room<H: Host> {
    bytes: i64,
    _permit: Permit<H>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Placement {
    OpensChunk,
    SharesChunk,
}

struct Held<H: Host> {
    message: Message,
    room: Option<Room<H>>,
}

impl<H: Host> Held<H> {
    fn placement(&self) -> Placement {
        match self.room {
            Some(_) => Placement::OpensChunk,
            None => Placement::SharesChunk,
        }
    }

    fn bytes(&self) -> i64 {
        self.room.as_ref().map_or(0, |room| room.bytes)
    }
}

pub struct Backlog<H: Host> {
    host: H,
    messages: RefCell<VecDeque<Held<H>>>,
    retained: RefCell<Vec<Room<H>>>,
    permits: Rc<Permits<H>>,
    capacity: i64,
}

impl<H: Host> Backlog<H> {
    pub fn new(host: H, capacity: i64) -> Self {
        Self {
            messages: RefCell::default(),
            retained: RefCell::default(),
            permits: Permits::new(host.clone(), capacity),
            host,
            capacity,
        }
    }

    fn mention(&self, describe: impl FnOnce(Event) -> Event) {
        let event = Event::new(Severity::Verbose, c"BackupWorkerMemory");
        self.host.mention(event, describe);
    }

    pub async fn make_room(&self, bytes: i64) -> Result<Room<H>, Fault> {
        self.mention(|event| {
            event
                .detail(c"Take", bytes)
                .detail(c"Current", self.buffered_bytes())
        });
        let permits = self.permits.clone();
        permits
            .take(bytes, Priority::DEFAULT_YIELD)
            .await
            .map(|permit| Room {
                bytes,
                _permit: permit,
            })
    }

    pub fn push(&self, message: Message, room: Option<Room<H>>) {
        self.messages.borrow_mut().push_back(Held { message, room });
    }

    pub fn len(&self) -> usize {
        self.messages.borrow().len()
    }

    pub fn is_empty(&self) -> bool {
        self.messages.borrow().is_empty()
    }

    pub fn is_blocked(&self) -> bool {
        self.permits.waiting() > 0
    }

    pub fn buffered_bytes(&self) -> i64 {
        self.permits.active()
    }

    pub fn available_bytes(&self) -> i64 {
        self.capacity - self.permits.active()
    }

    pub fn first_version(&self) -> Option<Version> {
        self.messages
            .borrow()
            .front()
            .map(|held| held.message.at.version)
    }

    pub fn at(&self, index: usize) -> Message {
        self.messages.borrow()[index].message.clone()
    }

    pub fn reach(&self, after: Version, limit: Version) -> Reach {
        self.messages
            .borrow()
            .iter()
            .map(|held| held.message.at.version)
            .take_while(|version| *version <= limit)
            .fold(Reach::starting_after(after), Reach::including)
    }

    pub fn sealed(&self, messages: usize) -> Vec<Bytes> {
        self.messages
            .borrow()
            .iter()
            .take(messages)
            .filter(|held| held.message.is_sealed())
            .map(|held| held.message.text.clone())
            .collect()
    }

    pub fn forget_first(&self, messages: usize) {
        match messages == self.len() {
            true => self.forget_all(),
            false => self.forget_some(messages),
        }
    }

    fn forget_some(&self, messages: usize) {
        let forgotten: Vec<Held<H>> = self.messages.borrow_mut().drain(..messages).collect();
        let next = self.messages.borrow().front().map(Held::placement);
        let followers = forgotten.iter().skip(1).map(Held::placement);
        let followers: Vec<Placement> = followers.chain(next).collect();
        let (released, retained): (Vec<_>, Vec<_>) = forgotten
            .into_iter()
            .zip(followers)
            .partition(|(_, follower)| *follower == Placement::OpensChunk);
        self.retain(retained.into_iter().map(|(held, _)| held));
        released.iter().for_each(|(held, _)| {
            self.mention(|event| event.detail(c"Release", held.bytes()));
        });
        drop(released);
    }

    fn retain(&self, forgotten: impl IntoIterator<Item = Held<H>>) {
        let rooms = forgotten.into_iter().filter_map(|held| held.room);
        self.retained.borrow_mut().extend(rooms);
    }

    pub fn forget_after(&self, version: Version) {
        let kept = self
            .messages
            .borrow()
            .iter()
            .rposition(|held| held.message.at.version <= version)
            .map_or(0, |last| last + 1);
        let forgotten = self.messages.borrow_mut().split_off(kept);
        self.retain(forgotten);
    }

    pub fn forget_all(&self) {
        if !self.is_empty() {
            let forgotten = (self.messages.take(), self.retained.take());
            self.mention(|event| event.detail(c"ReleaseAll", self.buffered_bytes()));
            drop(forgotten);
        }
    }
}
