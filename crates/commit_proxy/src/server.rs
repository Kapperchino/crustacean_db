use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, btree_map::Entry},
    rc::Rc,
};

use crustacean_core::{
    error::ErrorCode,
    interval::Interval,
    tag::{Locality, Tag},
};
use crustacean_runtime::fault::Fault;

use crate::{
    fields::{Fields, Protocol},
    system::{SERVER_LISTINGS, SERVER_TAGS},
    uid::Uid,
    world::{Row, StateStore, World},
};

const OLD_INVALID: i16 = -100;
const OLD_TRANSACTION_STATE: i16 = -1;

pub fn tag_key(server: Uid) -> Vec<u8> {
    [SERVER_TAGS.prefix(), &server.encoded()].concat()
}

pub fn listing_key(server: Uid) -> Vec<u8> {
    [SERVER_LISTINGS.prefix(), &server.encoded()].concat()
}

pub fn decode_tag(value: &[u8]) -> Tag {
    let mut fields = Fields::versioned(value);
    match fields.protocol() < Protocol::TAG_LOCALITY {
        false => Tag::from(fields.take()),
        true => match i16::from_le_bytes(fields.take()) {
            OLD_INVALID => Tag::INVALID,
            OLD_TRANSACTION_STATE => Tag::TRANSACTION_STATE,
            id => Tag {
                locality: Locality::UPGRADED,
                id: u16::try_from(id).expect("an old tag is not negative"),
            },
        },
    }
}

pub fn tag_of(store: &impl StateStore, server: Uid) -> Option<Tag> {
    store.get(&tag_key(server)).map(|value| decode_tag(&value))
}

pub type Roster = BTreeMap<Tag, Uid>;

pub fn roster(store: &impl StateStore) -> Roster {
    TaggedServer::within(store, SERVER_TAGS.interval())
        .into_iter()
        .map(|server| (server.tag, server.id))
        .collect()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TaggedServer {
    pub id: Uid,
    pub tag: Tag,
}

impl TaggedServer {
    pub fn decode(row: &Row) -> Self {
        Self {
            id: Uid::leading(&row.key[SERVER_TAGS.prefix().len()..]),
            tag: decode_tag(&row.value),
        }
    }

    pub fn within(store: &impl StateStore, interval: Interval) -> Vec<Self> {
        store.scan(interval).iter().map(Self::decode).collect()
    }
}

pub struct Server<C> {
    pub id: Uid,
    tag: Cell<Tag>,
    contact: RefCell<C>,
}

impl<C: Clone> Server<C> {
    fn new(id: Uid, tag: Tag, contact: C) -> Rc<Self> {
        Rc::new(Self {
            id,
            tag: Cell::new(tag),
            contact: RefCell::new(contact),
        })
    }

    pub fn tag(&self) -> Tag {
        self.tag.get()
    }

    pub fn contact(&self) -> C {
        self.contact.borrow().clone()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Renown {
    New,
    Known,
}

pub struct Servers<W: World> {
    world: W,
    known: BTreeMap<Uid, Rc<Server<W::Contact>>>,
}

impl<W: World> Servers<W> {
    pub fn new(world: W) -> Self {
        Self {
            world,
            known: BTreeMap::new(),
        }
    }

    pub fn get(&self, id: Uid) -> Option<&Rc<Server<W::Contact>>> {
        self.known.get(&id)
    }

    pub fn require(&mut self, id: Uid) -> Result<Rc<Server<W::Contact>>, ErrorCode> {
        let world = &self.world;
        match self.known.entry(id) {
            Entry::Occupied(known) => Ok(known.get().clone()),
            Entry::Vacant(vacancy) => {
                let tag = tag_of(world, id)
                    .ok_or_else(|| Fault::violated("a known server has a tag").code)?;
                let server = Server::new(id, tag, world.blank_contact());
                let listing = world
                    .get(&listing_key(id))
                    .ok_or_else(|| Fault::violated("a known server is listed").code)?;
                server.contact.replace(world.contact(&listing)?);
                Ok(vacancy.insert(server).clone())
            }
        }
    }

    pub fn retag(&mut self, id: Uid, tag: Tag) -> Result<Renown, ErrorCode> {
        match self.known.entry(id) {
            Entry::Occupied(known) => {
                known.get().tag.set(tag);
                Ok(Renown::Known)
            }
            Entry::Vacant(vacancy) => {
                let server = Server::new(id, tag, self.world.blank_contact());
                if let Some(listing) = self.world.get(&listing_key(id)) {
                    server.contact.replace(self.world.contact(&listing)?);
                }
                vacancy.insert(server);
                Ok(Renown::New)
            }
        }
    }

    pub fn relist(&mut self, id: Uid, listing: &[u8]) -> Result<(), ErrorCode> {
        let contact = self.world.contact(listing)?;
        match self.known.entry(id) {
            Entry::Occupied(known) => {
                known.get().contact.replace(contact);
            }
            Entry::Vacant(vacancy) => {
                let tag = tag_of(&self.world, id).unwrap_or(Tag::INVALID);
                let server = Server::new(id, tag, self.world.blank_contact());
                server.contact.replace(contact);
                vacancy.insert(server);
            }
        }
        Ok(())
    }

    pub fn forget(&mut self, id: Uid) {
        self.known.remove(&id);
    }
}
