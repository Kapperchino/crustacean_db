use std::{ffi::c_void, ptr::NonNull, rc::Rc};

use bytes::Bytes;
use crustacean_configuration::{
    client::{
        Catalogue, ConfigTransaction,
        draft::{Amendment, Proposal},
        nodes::{
            Dictionary, Directory, Errand, Node, Nodes, Patience, Readers, Residence, Setting,
        },
        quorum::QuorumTransaction,
        relocation::{Address, relocated},
        single::SingleTransaction,
    },
    generation::Generation,
    key::ConfigKey,
};
use crustacean_coordination::codec::Coded;
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_exported::exported;
use crustacean_runtime::{
    fault::{Fault, Origin},
    host::Operation,
};
use futures::TryFutureExt;

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, Text, finished},
    host::FlowHost,
    identity::RawIdentity,
    memory::{Items, flagged},
    message::asked,
};

const HOST: FlowHost = FlowHost { id: [0; 2] };
const NO_VERSION: i64 = -1;

#[repr(C)]
pub struct RawConfigClient {
    opaque: [u8; 0],
}

#[repr(C)]
struct RawConfigNodes {
    opaque: [u8; 0],
}

#[repr(C)]
struct RawConfigReaders {
    opaque: [u8; 0],
}

#[repr(C)]
pub struct RawRelocation {
    opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_config_client_drop(client: *mut RawConfigClient);
    fn crustacean_config_client_nodes(client: *mut RawConfigClient) -> *mut RawConfigNodes;
    fn crustacean_config_client_open(client: *mut RawConfigClient) -> *mut RawOperation;
    fn crustacean_config_client_value(
        client: *mut RawConfigClient,
        lookup: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_config_client_classes(
        client: *mut RawConfigClient,
        generation: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_config_client_knobs(
        client: *mut RawConfigClient,
        generation: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_config_client_commit(
        client: *mut RawConfigClient,
        proposal: Items<u8>,
    ) -> *mut RawOperation;

    fn crustacean_config_patience() -> Patience;
    fn crustacean_config_key(name: Items<u8>) -> Outcome;
    fn crustacean_config_setting(name: Items<u8>, value: Items<u8>) -> Outcome;
    fn crustacean_config_clearing(name: Items<u8>) -> Outcome;

    fn crustacean_config_nodes_drop(nodes: *mut RawConfigNodes);
    fn crustacean_config_nodes_count(nodes: *mut RawConfigNodes) -> usize;
    fn crustacean_config_nodes_have_moved(nodes: *mut RawConfigNodes) -> i32;
    fn crustacean_config_nodes_open(
        nodes: *mut RawConfigNodes,
        node: usize,
        seen: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_config_nodes_commit(
        nodes: *mut RawConfigNodes,
        node: usize,
        proposal: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_config_nodes_select(
        nodes: *mut RawConfigNodes,
        readers: Items<usize>,
    ) -> *mut RawConfigReaders;

    fn crustacean_config_readers_drop(readers: *mut RawConfigReaders);
    fn crustacean_config_readers_connect(
        readers: *mut RawConfigReaders,
        errand: Errand,
    ) -> *mut RawOperation;
    fn crustacean_config_readers_assemble(readers: *mut RawConfigReaders);
    fn crustacean_config_readers_value(
        readers: *mut RawConfigReaders,
        lookup: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_config_readers_classes(
        readers: *mut RawConfigReaders,
        generation: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_config_readers_knobs(
        readers: *mut RawConfigReaders,
        listing: Items<u8>,
    ) -> *mut RawOperation;

    fn crustacean_relocation_drop(relocation: *mut RawRelocation);
    fn crustacean_relocation_connection(relocation: *mut RawRelocation) -> *mut c_void;
    fn crustacean_relocation_leader_changed(relocation: *mut RawRelocation) -> *mut RawOperation;
}

fn sent<T: Coded, R>(message: &T, send: impl FnOnce(Items<u8>) -> R) -> R {
    send(Items::from(message.encoded().as_slice()))
}

fn described<T: Coded>(outcome: Outcome) -> Result<T, Fault> {
    let text = outcome.result()?;
    T::decoded(Text::received(text as *mut c_void).to_vec().into())
}

fn encoded_lookup(generation: Generation, key: &ConfigKey) -> Vec<u8> {
    let mut lookup = generation.encoded();
    key.write(&mut lookup);
    lookup
}

fn encoded_listing(generation: Generation, class: Option<Bytes>) -> Vec<u8> {
    let mut listing = generation.encoded();
    class.write(&mut listing);
    listing
}

fn names_from(
    generation: Generation,
    catalogue: &Catalogue,
    classes: impl FnOnce(Items<u8>) -> *mut RawOperation,
    knobs: impl FnOnce(Items<u8>) -> *mut RawOperation,
) -> Operation<Vec<Bytes>> {
    let listing = |class| encoded_listing(generation, class);
    asked(match catalogue {
        Catalogue::Classes => sent(&generation, classes),
        Catalogue::GlobalKnobs => knobs(Items::from(listing(None).as_slice())),
        Catalogue::KnobsOf(class) => knobs(Items::from(listing(Some(class.clone())).as_slice())),
    })
}

struct FlowConfigClient(NonNull<RawConfigClient>);

impl FlowConfigClient {
    fn raw(&self) -> *mut RawConfigClient {
        self.0.as_ptr()
    }
}

impl Drop for FlowConfigClient {
    fn drop(&mut self) {
        unsafe { crustacean_config_client_drop(self.raw()) };
    }
}

impl Dictionary for FlowConfigClient {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &HOST
    }

    fn patience(&self) -> Patience {
        unsafe { crustacean_config_patience() }
    }

    fn key(&self, name: &Bytes) -> Result<ConfigKey, Fault> {
        described(unsafe { crustacean_config_key(Items::from(name.as_ref())) })
    }

    fn setting(&self, name: &Bytes, value: &Bytes) -> Result<Amendment, Fault> {
        let (name, value) = (Items::from(name.as_ref()), Items::from(value.as_ref()));
        described(unsafe { crustacean_config_setting(name, value) })
    }

    fn clearing(&self, name: &Bytes) -> Result<Amendment, Fault> {
        described(unsafe { crustacean_config_clearing(Items::from(name.as_ref())) })
    }
}

impl Directory for FlowConfigClient {
    type Nodes = FlowConfigNodes;

    fn nodes(&self) -> FlowConfigNodes {
        FlowConfigNodes(unsafe { crustacean_config_client_nodes(self.raw()) })
    }
}

struct FlowConfigNode(FlowConfigClient);

impl Readers for FlowConfigNode {
    fn value(&self, generation: Generation, key: &ConfigKey) -> Operation<Option<Setting>> {
        let lookup = encoded_lookup(generation, key);
        let lookup = Items::from(lookup.as_slice());
        asked(unsafe { crustacean_config_client_value(self.0.raw(), lookup) })
    }

    fn names(&self, generation: Generation, catalogue: &Catalogue) -> Operation<Vec<Bytes>> {
        let client = self.0.raw();
        names_from(
            generation,
            catalogue,
            |request| unsafe { crustacean_config_client_classes(client, request) },
            |request| unsafe { crustacean_config_client_knobs(client, request) },
        )
    }
}

impl Node for FlowConfigNode {
    fn open(&self) -> Operation<Generation> {
        asked(unsafe { crustacean_config_client_open(self.0.raw()) })
    }

    fn commit(&self, proposal: &Proposal) -> Operation<()> {
        let client = self.0.raw();
        finished(sent(proposal, |proposal| unsafe {
            crustacean_config_client_commit(client, proposal)
        }))
    }
}

struct FlowConfigNodes(*mut RawConfigNodes);

impl Drop for FlowConfigNodes {
    fn drop(&mut self) {
        unsafe { crustacean_config_nodes_drop(self.0) };
    }
}

impl Nodes for FlowConfigNodes {
    type Readers = FlowConfigReaders;

    fn count(&self) -> usize {
        unsafe { crustacean_config_nodes_count(self.0) }
    }

    fn residence(&self) -> Residence {
        flagged(
            unsafe { crustacean_config_nodes_have_moved(self.0) },
            Residence::Abandoned,
            Residence::Current,
        )
    }

    fn open(&self, node: usize, seen: Option<Version>) -> Operation<Generation> {
        asked(sent(&seen.map(|seen| seen.0), |seen| unsafe {
            crustacean_config_nodes_open(self.0, node, seen)
        }))
    }

    fn commit(&self, node: usize, proposal: &Proposal) -> Operation<()> {
        finished(sent(proposal, |proposal| unsafe {
            crustacean_config_nodes_commit(self.0, node, proposal)
        }))
    }

    fn gather(&self, readers: &[usize], errand: Errand) -> Operation<FlowConfigReaders> {
        let selected = unsafe { crustacean_config_nodes_select(self.0, Items::from(readers)) };
        let readers = FlowConfigReaders(selected);
        let connected = finished(unsafe { crustacean_config_readers_connect(readers.0, errand) });
        Box::pin(connected.map_ok(move |()| {
            unsafe { crustacean_config_readers_assemble(readers.0) };
            readers
        }))
    }
}

struct FlowConfigReaders(*mut RawConfigReaders);

impl Drop for FlowConfigReaders {
    fn drop(&mut self) {
        unsafe { crustacean_config_readers_drop(self.0) };
    }
}

impl Readers for FlowConfigReaders {
    fn value(&self, generation: Generation, key: &ConfigKey) -> Operation<Option<Setting>> {
        let lookup = encoded_lookup(generation, key);
        let lookup = Items::from(lookup.as_slice());
        asked(unsafe { crustacean_config_readers_value(self.0, lookup) })
    }

    fn names(&self, generation: Generation, catalogue: &Catalogue) -> Operation<Vec<Bytes>> {
        names_from(
            generation,
            catalogue,
            |request| unsafe { crustacean_config_readers_classes(self.0, request) },
            |request| unsafe { crustacean_config_readers_knobs(self.0, request) },
        )
    }
}

struct FlowRelocation(*mut RawRelocation);

impl Drop for FlowRelocation {
    fn drop(&mut self) {
        unsafe { crustacean_relocation_drop(self.0) };
    }
}

impl Address for FlowRelocation {
    fn connection(&self) -> Bytes {
        Text::received(unsafe { crustacean_relocation_connection(self.0) })
            .to_vec()
            .into()
    }

    fn leader_changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_relocation_leader_changed(self.0) })
    }
}

pub struct Configuring(Rc<dyn ConfigTransaction>);

fn boxed(transaction: Rc<dyn ConfigTransaction>) -> *mut Configuring {
    Box::into_raw(Box::new(Configuring(transaction)))
}

fn number(version: Option<Version>) -> i64 {
    version.map_or(NO_VERSION, |version| version.0)
}

#[exported]
pub extern "C-unwind" fn crustacean_config_transaction_quorum(
    client: NonNull<RawConfigClient>,
) -> *mut Configuring {
    boxed(QuorumTransaction::new(FlowConfigClient(client)))
}

#[exported]
pub extern "C-unwind" fn crustacean_config_transaction_single(
    dictionary: NonNull<RawConfigClient>,
    node: NonNull<RawConfigClient>,
) -> *mut Configuring {
    let node = FlowConfigNode(FlowConfigClient(node));
    boxed(SingleTransaction::new(FlowConfigClient(dictionary), node))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_config_transaction_drop(transaction: *mut Configuring) {
    drop(unsafe { Box::from_raw(transaction) });
}

#[exported]
pub extern "C-unwind" fn crustacean_config_transaction_read_version(
    transaction: &Configuring,
    completion: RawCompletion,
) -> u64 {
    let reading = transaction.0.clone().read_version();
    completion.run(reading.map_ok(|version| version.0))
}

#[exported]
pub extern "C-unwind" fn crustacean_config_transaction_cached_version(
    transaction: &Configuring,
    version: &mut i64,
) -> i32 {
    let cached = transaction.0.cached_read_version();
    *version = number(cached);
    i32::from(cached.is_some())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_config_transaction_value(
    transaction: &Configuring,
    name: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let reading = transaction.0.clone().value(unsafe { name.to_bytes() });
    completion.run(reading.map_ok(|value| Bytes::from(value.encoded())))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_config_transaction_names(
    transaction: &Configuring,
    begin: Items<u8>,
    end: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let (begin, end) = unsafe { (begin.to_bytes(), end.to_bytes()) };
    let listing = transaction.0.clone().names(begin, end);
    completion.run(listing.map_ok(|names| Bytes::from(names.encoded())))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_config_transaction_set(
    transaction: &Configuring,
    name: Items<u8>,
    value: Items<u8>,
) -> Outcome {
    let (name, value) = unsafe { (name.to_bytes(), value.to_bytes()) };
    transaction.0.set(&name, &value).into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_config_transaction_clear(
    transaction: &Configuring,
    name: Items<u8>,
) -> Outcome {
    transaction.0.clear(&unsafe { name.to_bytes() }).into()
}

#[exported]
pub extern "C-unwind" fn crustacean_config_transaction_commit(
    transaction: &Configuring,
    completion: RawCompletion,
) -> u64 {
    completion.run(transaction.0.clone().commit())
}

#[exported]
pub extern "C-unwind" fn crustacean_config_transaction_committed(transaction: &Configuring) -> i64 {
    number(transaction.0.committed_version())
}

#[exported]
pub extern "C-unwind" fn crustacean_config_transaction_size(transaction: &Configuring) -> i64 {
    transaction.0.size()
}

#[exported]
pub extern "C-unwind" fn crustacean_config_transaction_recover(
    transaction: &Configuring,
    code: i32,
    is_injected: i32,
    completion: RawCompletion,
) -> u64 {
    let fault = Fault {
        code: ErrorCode(code),
        origin: flagged(is_injected, Origin::Injected, Origin::Genuine),
    };
    completion.run(transaction.0.clone().recover(fault))
}

#[exported]
pub extern "C-unwind" fn crustacean_config_transaction_reset(transaction: &Configuring) {
    transaction.0.reset();
}

#[exported]
pub extern "C-unwind" fn crustacean_config_transaction_start_over(transaction: &Configuring) {
    transaction.0.start_over();
}

#[exported]
pub extern "C-unwind" fn crustacean_config_transaction_identify(
    transaction: &Configuring,
    identity: RawIdentity,
) {
    transaction.0.identify(identity.into());
}

#[exported]
pub extern "C-unwind" fn crustacean_relocation_watch(
    relocation: *mut RawRelocation,
    completion: RawCompletion,
) -> u64 {
    completion.run(relocated(FlowRelocation(relocation)))
}
