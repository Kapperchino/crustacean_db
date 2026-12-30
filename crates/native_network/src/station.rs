use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, HashMap},
    process,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{
    address::{Address, Contact},
    error::ErrorCode,
};
use crustacean_knobs::book::Knobs;
use crustacean_reactor::{offload::Offload, reactor::Reactor};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Hosted, Operation},
    priority::Priority,
};
use crustacean_tls::settings::Settings;
use crustacean_transport::{
    directory::Stream,
    network::{Manner, Network, PING},
    station::{
        Audited, Block, Content, Copied, Counter, Letter, Ping, Role, Service, Station, Trust,
    },
};
use crustacean_wire::{
    address::RequestStream,
    greeting::ProtocolVersion,
    interface::common::{PingRequest, Void},
    uid::Uid,
};
use futures::{FutureExt, TryFutureExt, future::pending};

use crate::{
    access::{Access, AccessRules},
    block::NativeBlock,
    link::{Exchange, TcpEntrance, TcpLink, Volume},
    peer::{NativePeer, message},
    rules::NetworkRules,
    security::Security,
    service::{Complaint, ComplaintDesk, Mail, PingDesk, Place, Receiver, Slot},
    socket::wire::contact,
};

const FAILURE: i32 = 1;
const NOT_FOUND: Uid = Uid::well_known(0);
const UNAUTHORIZED: Uid = Uid::well_known(2);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ReceiverId(u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Condition {
    Sound,
    Degraded,
}

struct State {
    exchange: Exchange,
    role: Role,
    knobs: Knobs,
    rules: NetworkRules,
    contact: Cell<Contact>,
    protocol: Cell<ProtocolVersion>,
    condition: Cell<Condition>,
    receivers: RefCell<HashMap<ReceiverId, Rc<dyn Receiver>>>,
    issued: Cell<u64>,
    peers: RefCell<BTreeMap<Address, NativePeer>>,
    network: RefCell<Option<Network<Native>>>,
    tallies: RefCell<BTreeMap<Counter, i64>>,
    clerk: RefCell<Option<Offload>>,
    access: RefCell<Rc<Access>>,
}

#[derive(Clone)]
pub struct Native(Rc<State>);

pub type NativeNetwork = Network<Native>;

impl Native {
    pub fn open(
        reactor: Reactor,
        role: Role,
        own: Contact,
        knobs: &Knobs,
        settings: Settings,
    ) -> NativeNetwork {
        const RESERVED: usize = 30;
        let rules = NetworkRules::from(knobs);
        let native = Self(Rc::new(State {
            exchange: Exchange {
                security: Security::new(&reactor, rules.security, settings),
                reactor,
                received: Volume::default(),
            },
            role,
            knobs: knobs.clone(),
            rules,
            contact: Cell::new(own),
            protocol: Cell::new(ProtocolVersion::PLAIN),
            condition: Cell::new(Condition::Sound),
            receivers: RefCell::default(),
            issued: Cell::default(),
            peers: RefCell::default(),
            network: RefCell::default(),
            tallies: RefCell::default(),
            clerk: RefCell::default(),
            access: RefCell::new(Rc::new(Access::from(AccessRules::default()))),
        }));
        let id = fastrand::u64(2..);
        let network = Network::open(native.clone(), rules.transport, id, RESERVED);
        native.0.network.replace(Some(network.clone()));
        let pings = native.employ(PingDesk(network.clone()), Priority::READ_SOCKET);
        let complaints = |complaint, priority| {
            let network = network.clone();
            native.employ(ComplaintDesk { network, complaint }, priority)
        };
        let reserved = [
            (PING, pings),
            (
                NOT_FOUND,
                complaints(Complaint::Missing, Priority::DEFAULT_ENDPOINT),
            ),
            (
                UNAUTHORIZED,
                complaints(Complaint::Forbidden, Priority::READ_SOCKET),
            ),
        ];
        reserved.into_iter().for_each(|(token, stream)| {
            network.reserve(token, stream).unwrap_or_default();
        });
        network
    }

    pub fn speak(&self, protocol: ProtocolVersion) {
        self.0.protocol.set(protocol);
    }

    pub fn close(&self) {
        let network = self.0.network.take();
        network.iter().for_each(Network::close);
        self.0.receivers.take();
        self.0.peers.take();
    }

    pub fn employ(&self, receiver: impl Receiver, priority: Priority) -> Stream<ReceiverId> {
        let id = ReceiverId(self.0.issued.replace(self.0.issued.get() + 1));
        let mut receivers = self.0.receivers.borrow_mut();
        receivers.insert(id, Rc::new(receiver));
        Stream {
            receiver: id,
            priority,
        }
    }

    pub fn dismiss(&self, id: ReceiverId) {
        let dismissed = self.0.receivers.borrow_mut().remove(&id);
        drop(dismissed);
    }

    pub fn place(&self, RequestStream { endpoint }: &RequestStream) -> Place {
        Place {
            contact: contact(endpoint.addresses.clone()).facing(&self.0.contact.get()),
            token: endpoint.token,
        }
    }

    pub fn peer(&self, address: Address) -> Option<NativePeer> {
        self.0.peers.borrow().get(&address).cloned()
    }

    pub fn busy_seconds(&self) -> f64 {
        self.0.exchange.reactor.busy_seconds()
    }

    pub fn received_bytes(&self) -> i64 {
        self.0.exchange.received.get()
    }

    pub async fn dial(&self, far_end: Address) -> Result<TcpLink, Fault> {
        TcpLink::dial(self.0.exchange.clone(), far_end).await
    }

    pub fn seal(&self, tunnel: &TcpLink, far_end: Address) -> Result<TcpLink, Fault> {
        tunnel.towards(&self.0.exchange, far_end)
    }

    pub fn clerk(&self) -> Result<Offload, Fault> {
        let hire = || Offload::with_threads(1, self.0.exchange.reactor.bell());
        let mut clerk = self.0.clerk.borrow_mut();
        let hired = clerk.take().map_or_else(hire, Ok).map_err(|_| Fault::IO)?;
        *clerk = Some(hired.clone());
        Ok(hired)
    }

    pub fn knobs(&self) -> &Knobs {
        &self.0.knobs
    }

    pub fn rules(&self) -> &NetworkRules {
        &self.0.rules
    }

    pub fn restrict(&self, rules: AccessRules) {
        let access = Rc::new(Access::from(rules));
        access.begin(self);
        self.0.access.replace(access);
    }

    pub fn access(&self) -> Rc<Access> {
        self.0.access.borrow().clone()
    }

    pub fn is_secured(&self) -> bool {
        self.0.exchange.security.is_ready()
    }

    pub fn tls_refusals(&self) -> i64 {
        self.0.exchange.security.refusals()
    }

    pub fn tally(&self, counter: Counter) -> i64 {
        let tallies = self.0.tallies.borrow();
        tallies.get(&counter).copied().unwrap_or_default()
    }

    pub fn condition(&self) -> Condition {
        self.0.condition.get()
    }

    fn receiver(&self, id: ReceiverId) -> Option<Rc<dyn Receiver>> {
        self.0.receivers.borrow().get(&id).cloned()
    }

    fn mail(letter: &Letter<Self>) -> Mail {
        let message = letter.block.bytes(letter.place.clone());
        Mail {
            message: Bytes::copy_from_slice(message),
            sender: letter.sender,
            trust: letter.trust,
            departure: letter.departure.clone(),
        }
    }
}

impl Hosted for Native {
    type Host = Reactor;

    fn host(&self) -> &Reactor {
        &self.0.exchange.reactor
    }
}

pub struct NativePing(Option<Slot<Void>>);

impl Ping for NativePing {
    fn answer(&self) -> Operation<()> {
        let answer = self.0.as_ref().map(Slot::answer);
        answer.map_or(pending().boxed_local(), |answer| {
            answer.map_ok(drop).boxed_local()
        })
    }
}

impl Station for Native {
    type Link = TcpLink;
    type Listener = TcpEntrance;
    type Peer = NativePeer;
    type Receiver = ReceiverId;
    type Ping = NativePing;

    fn role(&self) -> Role {
        self.0.role
    }

    fn protocol(&self) -> ProtocolVersion {
        self.0.protocol.get()
    }

    fn contact(&self) -> Contact {
        self.0.contact.get()
    }

    fn set_contact(&self, contact: Contact) {
        self.0.contact.set(contact);
    }

    fn trace_as(&self, _address: Address) {}

    fn random_id(&self) -> Uid {
        Uid::random()
    }

    fn random_bits(&self) -> u32 {
        fastrand::u32(..)
    }

    fn in_turn(&self, priority: Priority) -> Operation<()> {
        self.pause(0.0, priority)
    }

    fn count(&self, counter: Counter, amount: i64) {
        let mut tallies = self.0.tallies.borrow_mut();
        *tallies.entry(counter).or_default() += amount;
    }

    fn audit(&self, _audited: Audited, event: Event) {
        self.report(event);
    }

    fn degrade(&self) {
        self.0.condition.set(Condition::Degraded);
    }

    fn abort(&self) {
        process::exit(FAILURE);
    }

    fn report_traced(&self, event: Event) {
        self.report(event);
    }

    fn append_history(&self, _lines: String) {}

    fn connect(&self, address: Address) -> Operation<TcpLink> {
        TcpLink::dial(self.0.exchange.clone(), address).boxed_local()
    }

    fn listen(&self, address: Address) -> Result<TcpEntrance, Fault> {
        TcpEntrance::open(self.0.exchange.clone(), address)
            .map_err(|_| Fault::genuine(ErrorCode::ADDRESS_IN_USE))
    }

    fn allows(&self, address: Address) -> Trust {
        self.access().trust(address)
    }

    fn acquaint(&self, _address: Address) -> NativePeer {
        NativePeer::new(self.now(), &self.0.rules)
    }

    fn keep(&self, address: Address, peer: &NativePeer) {
        self.0.peers.borrow_mut().insert(address, peer.clone());
    }

    fn forget(&self, address: Address) {
        self.0.peers.borrow_mut().remove(&address);
    }

    fn ping(&self, address: Address) -> NativePing {
        let network = self.0.network.borrow().clone();
        let slot = network.map(|network| {
            let slot = Slot::open(&network, Priority::DEFAULT_ENDPOINT);
            let request = PingRequest {
                reply: slot.reply(),
            };
            let place = Place {
                contact: Contact {
                    primary: address,
                    secondary: None,
                },
                token: PING,
            };
            place
                .send(&network, &request, Manner::Connecting)
                .unwrap_or_default();
            slot
        });
        NativePing(slot)
    }

    fn empty_block(&self, len: usize) -> NativeBlock {
        NativeBlock::empty(len)
    }

    fn copied(&self, content: Content<Bytes>) -> Result<Copied<Self>, Fault> {
        let bytes = message(&content).to_vec();
        Ok(Copied {
            len: bytes.len(),
            block: NativeBlock::from(bytes),
        })
    }

    fn serves(&self, receiver: ReceiverId, letter: &Letter<Self>) -> Service {
        let receiver = self.receiver(receiver);
        receiver.map_or(Service::Private, |receiver| receiver.admits(letter.trust))
    }

    fn receive(&self, receiver: ReceiverId, letter: &Letter<Self>) -> Result<(), Fault> {
        let receiver = self.receiver(receiver);
        receiver.map_or(Ok(()), |receiver| receiver.receive(Self::mail(letter)))
    }

    fn describe(&self, receiver: ReceiverId) -> String {
        let receiver = self.receiver(receiver);
        receiver.map_or_else(String::new, |receiver| receiver.name().to_owned())
    }
}
