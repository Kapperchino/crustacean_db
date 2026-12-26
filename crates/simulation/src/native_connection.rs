use bytes::Bytes;
use crustacean_coordination::{
    identity::Identity,
    leader::{Leader, Route},
    poll::Poll,
};
use crustacean_core::error::ErrorCode;
use crustacean_exported::exported;
use crustacean_native_client::{
    connection::{ClusterKey, Connection},
    multi_version::{
        BuiltIn, Initialization, Library, Origin, Protocol, Route as NetworkRoute, Shortcut,
        Transition, Verdict, option_values, transport_id,
    },
};

use crate::memory::{Collector, Items, flagged};

type Receiver = Collector<Items<u8>>;

impl Receiver {
    fn receive_key(&self, key: &ClusterKey) {
        self.extend([&key.text, &key.description].map(|part| Items::from(part.as_ref())));
    }
}

fn code_of(outcome: Result<(), ErrorCode>) -> i32 {
    outcome.map_or_else(|code| code.0, |()| ErrorCode::SUCCESS.0)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_cluster_key_read(
    text: Items<u8>,
    receiver: Receiver,
) -> i32 {
    let key = ClusterKey::try_from(unsafe { text.as_slice() });
    code_of(key.map(|key| receiver.receive_key(&key)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_connection_read(
    text: Items<u8>,
    receiver: Receiver,
) -> i32 {
    let connection = Connection::try_from(unsafe { text.as_slice() });
    code_of(connection.map(|Connection { key, coordinators }| {
        receiver.receive_key(&key);
        receiver.extend(coordinators.iter().map(|part| Items::from(part.as_ref())));
    }))
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct RawNominee {
    present: i32,
    elsewhere: i32,
    first: u64,
    second: u64,
}

#[repr(C)]
pub struct RawPoll {
    kind: i32,
    nominee: i32,
}

fn nominee(index: usize, raw: &RawNominee) -> Option<Leader> {
    (raw.present != 0).then(|| Leader {
        change: Identity {
            first: raw.first,
            second: raw.second,
        },
        information: Bytes::copy_from_slice(&(index as i32).to_le_bytes()),
        route: flagged(raw.elsewhere, Route::Elsewhere, Route::Here),
    })
}

fn position(leader: &Leader) -> i32 {
    let position = leader.information.as_ref().try_into();
    position.map_or(0, i32::from_le_bytes)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_nominees_poll(nominees: Items<RawNominee>) -> RawPoll {
    let nominees: Vec<Option<Leader>> = unsafe { nominees.as_slice() }
        .iter()
        .enumerate()
        .map(|(index, raw)| nominee(index, raw))
        .collect();
    let (kind, nominee) = match Poll::of(&nominees) {
        Poll::Nobody => (0, 0),
        Poll::Favourite(leader) => (1, position(&leader)),
        Poll::Elected(leader) => (2, position(&leader)),
        Poll::Forwarded(leader) => (3, position(&leader)),
    };
    RawPoll { kind, nominee }
}

#[repr(C)]
pub struct RawLibrary {
    protocol: u64,
    loaded: i32,
}

impl From<&RawLibrary> for Library {
    fn from(raw: &RawLibrary) -> Self {
        Self {
            protocol: Protocol(raw.protocol),
            origin: flagged(raw.loaded, Origin::Loaded, Origin::BuiltIn),
        }
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_library_replaces(
    candidate: &RawLibrary,
    held: &RawLibrary,
) -> i32 {
    i32::from(Library::from(candidate).replaces(&held.into()))
}

#[exported]
pub extern "C-unwind" fn crustacean_protocol_switches(known: i32, current: u64, next: u64) -> i32 {
    let current = (known != 0).then_some(Protocol(current));
    i32::from(Transition::between(current, Protocol(next)) == Transition::Switch)
}

#[exported]
pub extern "C-unwind" fn crustacean_network_route(
    libraries: usize,
    is_disabled: i32,
    is_forbidden: i32,
    route: &mut NetworkRoute,
) -> i32 {
    let built_in = flagged(is_disabled, BuiltIn::Disabled, BuiltIn::Enabled);
    let shortcut = flagged(is_forbidden, Shortcut::Forbidden, Shortcut::Allowed);
    code_of(NetworkRoute::choose(libraries, built_in, shortcut).map(|chosen| *route = chosen))
}

#[exported]
pub extern "C-unwind" fn crustacean_transport_id(high: u32, low: u32) -> u64 {
    transport_id(high, low)
}

#[exported]
pub extern "C-unwind" fn crustacean_failed_query(
    initialization: Initialization,
    code: i32,
) -> Verdict {
    Verdict::on_failed_query(initialization, ErrorCode(code))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_option_values(
    text: Items<u8>,
    separator: u8,
    receiver: Receiver,
) -> i32 {
    let values = option_values(unsafe { text.as_slice() }, separator);
    code_of(values.map(|values| {
        receiver.extend(values.iter().map(|value| Items::from(value.as_ref())));
    }))
}
