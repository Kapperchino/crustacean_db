use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    ops::Bound,
    rc::Rc,
};

use crustacean_core::{
    address::{Address, Contact, Ip},
    chained::ChainedSet,
};
use crustacean_runtime::{
    crew::Crew,
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    priority::Priority,
    trigger::Trigger,
};
use crustacean_wire::uid::Uid;

use crate::{
    delivery::Post,
    directory::{Directory, Stream},
    failure::FailureMonitor,
    introduction::Introduction,
    journal::{Encounter, Journal},
    keeper::Keeper,
    partings::Partings,
    station::{
        Availability, Content, Correspondent, MessageOf, PeerOf, PromiseOf, Reliability, Role,
        Rules, Station,
    },
};

const STREAM: u64 = 1;

pub const PING: Uid = Uid::well_known(1);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Opening {
    Outgoing,
    Incoming,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Stranger {
    pub connection: u64,
    pub since: f64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Closures {
    first: f64,
    latest: f64,
}

pub struct Peer<S: Station> {
    pub address: Address,
    pub raw: PeerOf<S>,
    pub data: Trigger,
    pub pulse: Trigger,
    pub reset: Trigger,
    keeper: RefCell<Option<Eventual<()>>>,
}

impl<S: Station> Peer<S> {
    pub fn has_nothing_to_do(&self) -> bool {
        !self.raw.has_reliable()
            && !self.raw.has_unsent()
            && self.raw.standing().outstanding.get() == 0
    }

    pub fn dismiss(&self) {
        let keeper = self.keeper.take();
        keeper.iter().for_each(Eventual::cancel);
    }

    pub fn employ(&self, keeper: Eventual<()>) {
        self.keeper.replace(Some(keeper));
    }

    pub fn describe(&self, event: Event) -> Event {
        event
            .detail(c"PeerAddr", self.address.to_string())
            .detail(c"PeerAddress", self.address.to_string())
    }
}

struct Core<S: Station> {
    station: S,
    rules: Rules,
    id: u64,
    directory: RefCell<Directory<S::Receiver>>,
    peers: RefCell<BTreeMap<Address, Rc<Peer<S>>>>,
    rounds: RefCell<BTreeSet<Address>>,
    closures: RefCell<BTreeMap<Address, Closures>>,
    strangers: RefCell<BTreeMap<Address, Stranger>>,
    stranger_noticed: Trigger,
    companions: RefCell<BTreeMap<u64, f64>>,
    incompatible: Cell<u32>,
    rejected_at: Cell<f64>,
    encounters: RefCell<Vec<Encounter>>,
    failures: FailureMonitor<S>,
    partings: RefCell<Partings>,
    duties: Crew,
}

pub struct Network<S: Station>(Rc<Core<S>>);

impl<S: Station> Clone for Network<S> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<S: Station> Network<S> {
    pub fn open(station: S, rules: Rules, id: u64, reserved: usize) -> Self {
        let own = station.contact().primary;
        let failures = FailureMonitor::new(station.clone(), own, rules.shortest_notice);
        let partings = Partings::remembered_for(rules.parting_memory);
        let network = Self(Rc::new(Core {
            station,
            rules,
            id,
            directory: RefCell::new(Directory::new(reserved)),
            peers: RefCell::default(),
            rounds: RefCell::default(),
            closures: RefCell::default(),
            strangers: RefCell::default(),
            stranger_noticed: Trigger::default(),
            companions: RefCell::default(),
            incompatible: Cell::new(0),
            rejected_at: Cell::new(0.0),
            encounters: RefCell::default(),
            failures,
            partings: RefCell::new(partings),
            duties: Crew::default(),
        }));
        let journal = Journal(network.clone());
        network.0.duties.add(journal.clone().note_latencies());
        network.0.duties.add(journal.note_encounters());
        network.0.duties.add(network.clone().forget_strangers());
        network
    }

    pub fn close(&self) {
        self.everyone().iter().for_each(|peer| peer.dismiss());
        self.0.duties.dismiss();
    }

    pub fn station(&self) -> &S {
        &self.0.station
    }

    pub fn rules(&self) -> &Rules {
        &self.0.rules
    }

    pub fn id(&self) -> u64 {
        self.0.id
    }

    fn everyone(&self) -> Vec<Rc<Peer<S>>> {
        self.0.peers.borrow().values().cloned().collect()
    }

    pub fn peer(&self, address: Address) -> Option<Rc<Peer<S>>> {
        self.0.peers.borrow().get(&address).cloned()
    }

    pub fn after(&self, address: Address) -> Option<Address> {
        let rounds = self.0.rounds.borrow();
        let later = rounds.range((Bound::Excluded(address), Bound::Unbounded));
        later.chain(rounds.first()).next().copied()
    }

    pub fn is_first(&self, address: Address) -> bool {
        self.0.rounds.borrow().first() == Some(&address)
    }

    pub fn is_local(&self, address: Address) -> bool {
        let Contact { primary, secondary } = self.0.station.contact();
        address == primary || secondary == Some(address)
    }

    pub fn acquaint(&self, address: Address, opening: Opening) -> Rc<Peer<S>> {
        self.peer(address).unwrap_or_else(|| {
            let raw = self.0.station.acquaint(address);
            self.0.failures.learn(address, Availability::Available);
            let peer = Rc::new(Peer {
                address,
                raw,
                data: Trigger::default(),
                pulse: Trigger::default(),
                reset: Trigger::default(),
                keeper: RefCell::default(),
            });
            if opening == Opening::Outgoing && !self.is_local(address) {
                Keeper::employ(self, &peer, None);
            }
            self.0.station.keep(address, &peer.raw);
            self.0.peers.borrow_mut().insert(address, peer.clone());
            if address.is_public() {
                self.0.rounds.borrow_mut().insert(address);
            }
            peer
        })
    }

    pub fn forget(&self, peer: &Peer<S>) {
        let forgotten = self.0.peers.borrow_mut().remove(&peer.address);
        self.0.rounds.borrow_mut().remove(&peer.address);
        self.0.station.forget(peer.address);
        drop(forgotten);
    }

    pub fn note_closure(&self, peer: &Peer<S>, conclude: impl FnOnce()) {
        let (now, rules) = (self.0.station.now(), self.rules());
        let known = self.0.closures.borrow().get(&peer.address).copied();
        let known = known.unwrap_or(Closures {
            first: 0.0,
            latest: 0.0,
        });
        let is_fresh = now - known.latest > rules.crowding_reset_delay;
        if !is_fresh && now - known.first > rules.crowding_timeout {
            conclude();
        }
        let first = match is_fresh {
            true => now,
            false => known.first,
        };
        let closures = Closures { first, latest: now };
        self.0.closures.borrow_mut().insert(peer.address, closures);
    }

    pub fn count_incompatible(&self) {
        self.0.incompatible.set(self.0.incompatible.get() + 1);
    }

    pub fn discount_incompatible(&self) {
        self.0.incompatible.set(self.0.incompatible.get() - 1);
    }

    pub fn has_incompatible(&self) -> bool {
        self.0.incompatible.get() > 0
    }

    pub fn note_encounter(&self, encounter: Encounter) {
        if self.rules().logs_history != 0 {
            self.0.encounters.borrow_mut().push(encounter);
        }
    }

    pub fn take_encounters(&self) -> Vec<Encounter> {
        self.0.encounters.take()
    }

    pub fn is_companion(&self, connection: u64) -> bool {
        self.0.companions.borrow().contains_key(&connection)
    }

    pub fn note_companion(&self, connection: u64) {
        let until = self.0.station.now() + self.rules().connection_id_timeout;
        self.0.companions.borrow_mut().insert(connection, until);
    }

    pub fn reject(&self, stranger: Address, connection: u64, rejection: impl FnOnce() -> Event) {
        let now = self.0.station.now();
        if now - self.0.rejected_at.get() > self.rules().rejection_delay {
            self.0.station.report(rejection());
            self.0.rejected_at.set(now);
        }
        let mut strangers = self.0.strangers.borrow_mut();
        strangers.entry(stranger).or_insert(Stranger {
            connection,
            since: now,
        });
    }

    pub fn hand_over_strangers(&self) -> Vec<(Address, Stranger)> {
        let lasting = self.lasting_strangers();
        let mut strangers = self.0.strangers.borrow_mut();
        lasting.iter().for_each(|(address, _)| {
            strangers.remove(address);
        });
        lasting
    }

    fn lasting_strangers(&self) -> Vec<(Address, Stranger)> {
        let (now, delay) = (self.0.station.now(), self.rules().incompatible_delay);
        let mut strangers = self.0.strangers.borrow_mut();
        strangers.retain(|_, stranger| !self.is_companion(stranger.connection));
        strangers
            .iter()
            .filter(|(_, stranger)| now - stranger.since > delay)
            .map(|(address, stranger)| (*address, *stranger))
            .collect()
    }

    pub fn stranger_noticed(&self) -> Eventual<()> {
        let noticed = self.0.stranger_noticed.next();
        Eventual::launch(noticed)
    }

    async fn forget_strangers(self) -> Result<(), Fault> {
        let (station, rules) = (self.station(), self.rules());
        loop {
            station
                .pause(rules.cleanup_delay, Priority::DEFAULT_DELAY)
                .await?;
            let now = station.now();
            let is_noticed = !self.lasting_strangers().is_empty();
            self.0
                .companions
                .borrow_mut()
                .retain(|_, until| *until >= now);
            if is_noticed {
                self.0.stranger_noticed.fire();
            }
        }
    }

    pub fn reserve(&self, token: Uid, stream: Stream<S::Receiver>) -> Result<(), Fault> {
        self.0.directory.borrow_mut().reserve(token, stream)
    }

    pub fn insert(&self, stream: Stream<S::Receiver>, token: Uid) -> Uid {
        self.0.directory.borrow_mut().insert(token, stream)
    }

    pub fn insert_adjacent(&self, streams: &[Stream<S::Receiver>]) -> Vec<Uid> {
        let base = self.0.station.random_id();
        let mut directory = self.0.directory.borrow_mut();
        directory.insert_adjacent(base, streams)
    }

    pub fn remove(&self, token: Uid, receiver: S::Receiver) {
        self.0.directory.borrow_mut().remove(token, receiver);
    }

    pub fn priority(&self, token: Uid) -> Option<Priority> {
        self.0.directory.borrow().priority(token)
    }

    pub fn receiver(&self, token: Uid) -> Option<S::Receiver> {
        let (found, is_unannounced) = {
            let directory = self.0.directory.borrow();
            (directory.find(token), directory.is_unannounced(token))
        };
        if is_unannounced {
            self.0.station.report_traced(
                Event::new(Severity::Alarm, c"WellKnownEndpointNotAdded")
                    .unnamed()
                    .detail(c"Token", token.to_string())
                    .detail(c"Index", i64::from(token.second as u32)),
            );
        }
        found
    }

    pub fn refer(&self, address: Address) {
        let peer = self.acquaint(address, Opening::Outgoing);
        let references = &peer.raw.standing().references;
        references.set(match references.get() {
            -1 => 1,
            count => count + 1,
        });
    }

    pub fn release(&self, address: Address, token: Uid) {
        if let Some(peer) = self.peer(address) {
            let standing = peer.raw.standing();
            let left = standing.references.get() - 1;
            standing.references.set(left);
            if left < 0 {
                self.0.station.report(
                    Event::new(Severity::Error, c"InvalidPeerReferences")
                        .unnamed()
                        .detail(c"References", i64::from(left))
                        .detail(c"Address", address.to_string())
                        .detail(c"Token", token.to_string()),
                );
            }
            let quiet_since = self.0.station.now() - self.rules().unreferenced_delay;
            if left == 0 && peer.has_nothing_to_do() && standing.data_sent_at.get() < quiet_since {
                peer.pulse.fire();
            }
        }
    }

    pub fn reset(&self, address: Address) {
        let peer = self.peer(address);
        peer.iter().for_each(|peer| peer.reset.fire());
    }

    pub fn send(
        &self,
        content: Content<MessageOf<S>>,
        token: Uid,
        contact: Contact,
        manner: Manner,
    ) -> Result<Sent<S>, Fault> {
        let address = contact.primary;
        match self.is_local(address) {
            true => {
                Post::of(self).deliver_locally(content, token, contact)?;
                Ok(Sent {
                    peer: None,
                    promise: None,
                })
            }
            false => {
                let peer = match manner {
                    Manner::Reliable | Manner::Connecting => {
                        Some(self.acquaint(address, Opening::Outgoing))
                    }
                    Manner::Connected => self.peer(address),
                };
                let reliability = match manner {
                    Manner::Reliable => Reliability::UntilCancelled,
                    Manner::Connecting | Manner::Connected => Reliability::Once,
                };
                let promise = Post::of(self).dispatch(&peer, content, token, reliability)?;
                Ok(Sent { peer, promise })
            }
        }
    }

    pub fn introduce(&self, peer: &Peer<S>) {
        let Contact { primary, secondary } = self.0.station.contact();
        let is_alike = |local: &Address| local.is_encrypted() == peer.address.is_encrypted();
        let place = Some(primary).filter(is_alike).or(secondary);
        let introduction = Introduction {
            protocol: self.0.station.protocol().for_objects(),
            port: place.map_or(0, |place| place.port),
            connection: self.0.id,
            ip: place.map_or(Ip::Four(0), |place| place.ip),
        };
        peer.raw.prepend(&introduction.encoded());
    }

    pub fn failures(&self) -> &FailureMonitor<S> {
        &self.0.failures
    }

    pub fn note_parting(&self, address: Address) {
        let now = self.0.station.now();
        self.0.partings.borrow_mut().note(now, address);
    }

    pub fn partings(&self, address: Address) -> i64 {
        let now = self.0.station.now();
        self.0.partings.borrow_mut().count(now, address)
    }

    pub fn parts_too_often(&self, address: Address) -> bool {
        self.partings(address) > self.0.rules.most_partings
    }

    pub fn recently_parted(&self) -> ChainedSet<Address> {
        let now = self.0.station.now();
        self.0.partings.borrow_mut().recent(now)
    }

    pub fn mark_available(&self, address: Address) {
        if self.0.station.role() == Role::Client {
            self.0.failures.learn(address, Availability::Available);
        }
    }
}

pub fn is_stream(token: Uid) -> bool {
    token.first & STREAM != 0
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Manner {
    Reliable,
    Connecting,
    Connected,
}

pub struct Sent<S: Station> {
    pub peer: Option<Rc<Peer<S>>>,
    pub promise: Option<PromiseOf<S>>,
}
