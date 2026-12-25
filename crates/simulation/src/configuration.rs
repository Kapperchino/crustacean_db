use std::{collections::BTreeMap, ffi::c_void, rc::Rc};

use bytes::Bytes;
use crustacean_configuration::{
    archive::{Place, Section},
    dialect::Dialect,
    enrolment::BroadcastRequest,
    follower::FollowerRequest,
    key::ConfigKey,
    local::{Effect, LocalConfiguration, LocalRequest, Overrides, Receipt, Update, Workplace},
    mutation::{Knob, Mutation},
    node::Node,
    path::ConfigPath,
    span::Moment,
    station::{Station, Tally},
    transactions::TransactionRequest,
};
use crustacean_coordination::{ask::Ask, codec::Coded, store::Row};
use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_runtime::fault::Fault;
use futures::{Stream, future::ready};

use crate::{
    coordination::{NOBODY, RawShelf, Shelf},
    flow::{Outcome, RawCompletion, RawOperation, Text},
    host::FlowHost,
    identity::RawIdentity,
    memory::Items,
    message::{Listener, Message, in_order},
};

#[repr(C)]
pub struct RawStation {
    opaque: [u8; 0],
}

#[repr(C)]
pub struct RawWorkplace {
    opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_knob_open(document: Items<u8>) -> Outcome;
    fn crustacean_mutation_open(document: Items<u8>) -> Outcome;
    fn crustacean_config_station_count(station: *mut RawStation, tally: Tally);

    fn crustacean_workplace_count(workplace: *mut RawWorkplace, receipt: Receipt);
    fn crustacean_workplace_parse(name: Items<u8>, text: Items<u8>) -> Outcome;
    fn crustacean_workplace_restarts(workplace: *mut RawWorkplace, name: Items<u8>) -> i32;
    fn crustacean_workplace_turn(
        workplace: *mut RawWorkplace,
        name: Items<u8>,
        document: Items<u8>,
    ) -> Outcome;
    fn crustacean_workplace_reset(workplace: *mut RawWorkplace);
}

fn described<T: Coded>(outcome: Outcome) -> Result<T, Fault> {
    let text = outcome.result()?;
    T::decoded(Text::received(text as *mut c_void).to_vec().into())
}

pub fn host_named(id: RawIdentity) -> FlowHost {
    let id = crustacean_coordination::identity::Identity::from(id);
    FlowHost {
        id: [id.first, id.second],
    }
}

fn knob(document: Bytes) -> Result<Knob, Fault> {
    described(unsafe { crustacean_knob_open(Items::from(document.as_ref())) })
}

pub struct FlowStation {
    station: *mut RawStation,
    host: FlowHost,
    shelf: Shelf,
}

impl Dialect for FlowStation {
    fn knob(&self, document: Bytes) -> Result<Knob, Fault> {
        knob(document)
    }
}

impl Station for FlowStation {
    type Host = FlowHost;
    type Store = Shelf;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn store(&self) -> &Shelf {
        &self.shelf
    }

    fn mutation(&self, document: Bytes) -> Result<Mutation, Fault> {
        described(unsafe { crustacean_mutation_open(Items::from(document.as_ref())) })
    }

    fn count(&self, tally: Tally) {
        unsafe { crustacean_config_station_count(self.station, tally) };
    }
}

type Door<R> = fn(Message) -> Result<R, Fault>;

const BROADCASTS: [Door<BroadcastRequest>; 2] = [
    |message| message.into_ask().map(BroadcastRequest::Registered),
    |message| message.into_ask().map(BroadcastRequest::Ready),
];

const TRANSACTIONS: [Door<TransactionRequest>; 5] = [
    |message| message.into_ask().map(TransactionRequest::Open),
    |message| message.into_ask().map(TransactionRequest::Get),
    |message| message.into_ask().map(TransactionRequest::Commit),
    |message| message.into_ask().map(TransactionRequest::Classes),
    |message| message.into_ask().map(TransactionRequest::Knobs),
];

const FOLLOWS: [Door<FollowerRequest>; 5] = [
    |message| message.into_ask().map(FollowerRequest::Contents),
    |message| message.into_ask().map(FollowerRequest::Changes),
    |message| message.into_ask().map(FollowerRequest::Rollforward),
    |message| message.into_ask().map(FollowerRequest::Standing),
    |message| message.into_ask().map(FollowerRequest::Lock),
];

const COMPACTIONS: [Door<Ask<i64, ()>>; 1] = [Message::into_ask];

const UPDATES: [Door<LocalRequest>; 2] = [
    |message| message.into_ask().map(LocalRequest::Replace),
    |message| message.into_ask().map(LocalRequest::Update),
];

unsafe fn arriving<R: 'static, const DOORS: usize>(
    listeners: &Items<*mut RawOperation>,
    doors: [Door<R>; DOORS],
) -> impl Stream<Item = Result<R, Fault>> + Unpin + 'static {
    let listeners = unsafe { listeners.as_slice() }
        .iter()
        .zip(doors)
        .map(|(listener, translate)| unsafe { Listener::new(*listener, translate) })
        .collect();
    in_order(listeners)
}

type FlowNode = Node<FlowStation>;

#[exported]
pub extern "C-unwind" fn crustacean_node_open(
    station: *mut RawStation,
    shelf: *mut RawShelf,
    id: RawIdentity,
) -> *mut Rc<FlowNode> {
    Box::into_raw(Box::new(Node::new(FlowStation {
        station,
        host: host_named(id),
        shelf: Shelf(shelf),
    })))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_node_close(node: *mut Rc<FlowNode>) {
    drop(unsafe { Box::from_raw(node) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_node_serve(
    node: &Rc<FlowNode>,
    broadcasts: Items<*mut RawOperation>,
    transactions: Items<*mut RawOperation>,
    follows: Items<*mut RawOperation>,
    compactions: Items<*mut RawOperation>,
    completion: RawCompletion,
) -> u64 {
    completion.run(node.clone().serve(
        unsafe { arriving(&broadcasts, BROADCASTS) },
        unsafe { arriving(&transactions, TRANSACTIONS) },
        unsafe { arriving(&follows, FOLLOWS) },
        unsafe { arriving(&compactions, COMPACTIONS) },
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_node_serve_broadcasts(
    node: &Rc<FlowNode>,
    broadcasts: Items<*mut RawOperation>,
    completion: RawCompletion,
) -> u64 {
    let broadcasts = unsafe { arriving(&broadcasts, BROADCASTS) };
    completion.run(node.clone().serve_broadcasts(broadcasts))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_node_serve_transactions(
    node: &Rc<FlowNode>,
    transactions: Items<*mut RawOperation>,
    completion: RawCompletion,
) -> u64 {
    let transactions = unsafe { arriving(&transactions, TRANSACTIONS) };
    completion.run(node.clone().serve_transactions(transactions))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_node_serve_follower(
    node: &Rc<FlowNode>,
    follows: Items<*mut RawOperation>,
    compactions: Items<*mut RawOperation>,
    completion: RawCompletion,
) -> u64 {
    completion.run(
        node.clone()
            .serve_follower(unsafe { arriving(&follows, FOLLOWS) }, unsafe {
                arriving(&compactions, COMPACTIONS)
            }),
    )
}

#[exported]
pub extern "C-unwind" fn crustacean_mutation_key(
    version: i64,
    index: u32,
    completion: RawCompletion,
) -> u64 {
    let place = Moment::new(Version(version)).map(|moment| Place { moment, index });
    completion.run(ready(place.map(Place::key)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_mutation_key_version(key: Items<u8>) -> i64 {
    Section::MUTATIONS
        .version_of(&unsafe { key.to_bytes() }, &NOBODY)
        .map_or(-1, |version| version.0)
}

pub struct FlowWorkplace {
    workplace: *mut RawWorkplace,
    host: FlowHost,
    shelf: Shelf,
}

impl Dialect for FlowWorkplace {
    fn knob(&self, document: Bytes) -> Result<Knob, Fault> {
        knob(document)
    }
}

impl Workplace for FlowWorkplace {
    type Host = FlowHost;
    type Store = Shelf;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn store(&self) -> &Shelf {
        &self.shelf
    }

    fn count(&self, receipt: Receipt) {
        unsafe { crustacean_workplace_count(self.workplace, receipt) };
    }

    fn parse(&self, name: &Bytes, text: &Bytes) -> Result<Knob, Fault> {
        let (name, text) = (Items::from(name.as_ref()), Items::from(text.as_ref()));
        described(unsafe { crustacean_workplace_parse(name, text) })
    }

    fn effect_of(&self, name: &Bytes) -> Effect {
        let name = Items::from(name.as_ref());
        match unsafe { crustacean_workplace_restarts(self.workplace, name) } {
            0 => Effect::Immediate,
            _ => Effect::AfterRestart,
        }
    }

    fn turn(&self, name: &Bytes, knob: &Knob) -> Result<(), Fault> {
        let name = Items::from(name.as_ref());
        let document = Items::from(knob.document.as_ref());
        unsafe { crustacean_workplace_turn(self.workplace, name, document) }.finished()
    }

    fn reset_test_knobs(&self) {
        unsafe { crustacean_workplace_reset(self.workplace) };
    }
}

type FlowConfiguration = LocalConfiguration<FlowWorkplace>;

unsafe fn configured(
    workplace: FlowWorkplace,
    path: Items<u8>,
    manual: Items<u8>,
) -> Result<FlowConfiguration, Fault> {
    let path = ConfigPath::parse(&unsafe { path.to_bytes() }, &workplace.host)?;
    let manual: BTreeMap<Bytes, Bytes> = Vec::decoded(unsafe { manual.to_bytes() })?
        .into_iter()
        .map(|Row { key, value }| (key, value))
        .collect();
    LocalConfiguration::new(workplace, path, manual)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_local_open(
    workplace: *mut RawWorkplace,
    shelf: *mut RawShelf,
    id: RawIdentity,
    path: Items<u8>,
    manual: Items<u8>,
) -> Outcome {
    let workplace = FlowWorkplace {
        workplace,
        host: host_named(id),
        shelf: Shelf(shelf),
    };
    let configuration = unsafe { configured(workplace, path, manual) };
    configuration
        .map(|configuration| Box::into_raw(Box::new(configuration)) as u64)
        .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_local_close(configuration: *mut FlowConfiguration) {
    drop(unsafe { Box::from_raw(configuration) });
}

#[exported]
pub extern "C-unwind" fn crustacean_local_load(
    configuration: &FlowConfiguration,
    completion: RawCompletion,
) -> u64 {
    completion.run(configuration.load())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_local_consume(
    configuration: &FlowConfiguration,
    updates: Items<*mut RawOperation>,
    completion: RawCompletion,
) -> u64 {
    completion.run(configuration.consume(unsafe { arriving(&updates, UPDATES) }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_local_update(
    configuration: &FlowConfiguration,
    update: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let update = Update::decoded(unsafe { update.to_bytes() });
    let updating = update.map(|update| configuration.update(update));
    completion.run(async move { updating?.await })
}

#[exported]
pub extern "C-unwind" fn crustacean_local_seen(configuration: &FlowConfiguration) -> i64 {
    configuration.seen().0
}

#[exported]
pub extern "C-unwind" fn crustacean_local_path(
    configuration: &FlowConfiguration,
    completion: RawCompletion,
) -> u64 {
    completion.run(ready(Ok(Bytes::from(configuration.path().encoded()))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_workplace_try(
    workplace: *mut RawWorkplace,
    shelf: *mut RawShelf,
    name: Items<u8>,
    document: Items<u8>,
) -> Outcome {
    let workplace = FlowWorkplace {
        workplace,
        host: NOBODY,
        shelf: Shelf(shelf),
    };
    let key = ConfigKey {
        class: None,
        knob: unsafe { name.to_bytes() },
    };
    let mut overrides = Overrides::default();
    knob(unsafe { document.to_bytes() })
        .map(|knob| overrides.set(key, knob))
        .and_then(|()| overrides.install(&workplace))
        .map(|()| 0)
        .into()
}
