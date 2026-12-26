use std::{ffi::c_void, ptr::NonNull, rc::Rc};

use bytes::Bytes;
use crustacean_backup::uid::Uid;
use crustacean_core::address::{Address, Contact};
use crustacean_exported::exported;
use crustacean_management::{
    exclusion::Exclusion,
    office::{Limits, Office},
    quorum::{
        self, Choice, Connection, Council, Outcome as Conclusion, Portrait, Recognition, Reform,
        Reliability, Tolerance,
    },
    staff::Staff,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use crustacean_special_keys::session::Clerk;
use futures::{FutureExt, TryFutureExt};

use crate::{
    database::{FlowTransaction, RawDatabase, RawTransaction},
    flow::{Delivery, Outcome, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
    management::{FlowOffice, FlowWorker, OFFICE, RawWorker, Text, database},
    memory::{Collector, Items, amount, collected, decoded, flagged},
    warden::RawAddress,
};

pub type RawConnection = c_void;
type RawReform = c_void;
type RawResult = c_void;

#[repr(C)]
struct RawTolerance {
    retries: u32,
    pause: f64,
    acceptable: f64,
}

unsafe extern "C-unwind" {
    fn crustacean_council_tolerance() -> RawTolerance;
    fn crustacean_connection_parse(text: Items<u8>) -> Outcome;
    fn crustacean_connection_at(places: Items<RawAddress>, name: Items<u8>) -> *mut RawConnection;
    fn crustacean_connection_renamed(
        connection: *mut RawConnection,
        name: Items<u8>,
    ) -> *mut RawConnection;
    fn crustacean_connection_copy(connection: *mut RawConnection) -> *mut RawConnection;
    fn crustacean_connection_drop(connection: *mut RawConnection);
    fn crustacean_connection_text(connection: *mut RawConnection, text: Collector<Items<u8>>);
    fn crustacean_connection_name(connection: *mut RawConnection, name: Collector<Items<u8>>);
    fn crustacean_connection_size(connection: *mut RawConnection) -> usize;
    fn crustacean_connection_same_places(
        left: *mut RawConnection,
        right: *mut RawConnection,
    ) -> i32;
    fn crustacean_connection_sort(connection: *mut RawConnection);
    fn crustacean_connection_assign(target: *mut RawConnection, source: *mut RawConnection);
    fn crustacean_connection_resolve(connection: *mut RawConnection) -> *mut RawOperation;
    fn crustacean_connection_nowhere() -> *mut RawConnection;
    fn crustacean_connection_enlist(connection: *mut RawConnection, place: Items<u8>) -> Outcome;
    fn crustacean_connection_members(connection: *mut RawConnection, members: Collector<Items<u8>>);
    fn crustacean_council_residence(
        listing: Items<u8>,
        attribute: Items<u8>,
        found: Collector<Items<u8>>,
    ) -> i32;
    fn crustacean_council_take_addresses(found: *mut RawResult, addresses: Collector<RawAddress>);
    fn crustacean_council_take_leaders(found: *mut RawResult, leaders: Collector<i32>);
    fn crustacean_council_take_choice(
        found: *mut RawResult,
        addresses: Collector<RawAddress>,
    ) -> i32;
    fn crustacean_council_recorded_name(
        transaction: *mut RawTransaction,
        name: Collector<Items<u8>>,
    ) -> i32;
    fn crustacean_council_portrait(worker: *mut RawWorker, texts: Collector<Items<u8>>);
    fn crustacean_council_is_reliable(address: RawAddress) -> i32;
    fn crustacean_council_poll(connection: *mut RawConnection) -> *mut RawOperation;
    fn crustacean_council_is_mutable(connection: *mut RawConnection) -> *mut RawOperation;
    fn crustacean_council_is_untried(stored: Items<u8>) -> i32;
    fn crustacean_council_remember(connection: *mut RawConnection);
    fn crustacean_council_forget();
    fn crustacean_council_protect(coordinators: Items<RawAddress>) -> Outcome;
    fn crustacean_council_protect_reliable(coordinators: Items<RawAddress>) -> i32;
    fn crustacean_council_confirm(
        transaction: *mut RawTransaction,
        disabled: i32,
    ) -> *mut RawOperation;
    fn crustacean_reform_retain(reform: *mut RawReform);
    fn crustacean_reform_release(reform: *mut RawReform);
    fn crustacean_reform_name(reform: *mut RawReform, name: Collector<Items<u8>>);
    fn crustacean_reform_desired(
        reform: *mut RawReform,
        transaction: *mut RawTransaction,
        current: Items<RawAddress>,
        connection: *mut RawConnection,
    ) -> *mut RawOperation;
    fn crustacean_council_keep_choice(
        result: i32,
        coordinators: Items<RawAddress>,
    ) -> *mut RawResult;
}

pub fn text(read: impl FnOnce(Collector<Items<u8>>)) -> Bytes {
    let texts: Vec<Text> = collected(read);
    texts
        .into_iter()
        .map(|Text(text)| text)
        .next()
        .unwrap_or_default()
}

fn raw_addresses(addresses: &[Address]) -> Vec<RawAddress> {
    addresses.iter().copied().map(RawAddress::from).collect()
}

pub struct FlowConnection(NonNull<RawConnection>);

impl FlowConnection {
    pub fn received(connection: *mut RawConnection) -> Self {
        Self(NonNull::new(connection).expect("a connection is given"))
    }

    fn raw(&self) -> *mut RawConnection {
        self.0.as_ptr()
    }

    fn into_raw(self) -> *mut RawConnection {
        std::mem::ManuallyDrop::new(self).raw()
    }
}

impl Clone for FlowConnection {
    fn clone(&self) -> Self {
        Self::received(unsafe { crustacean_connection_copy(self.raw()) })
    }
}

impl Drop for FlowConnection {
    fn drop(&mut self) {
        unsafe { crustacean_connection_drop(self.raw()) };
    }
}

impl Connection for FlowConnection {
    fn text(&self) -> Bytes {
        text(|contents| unsafe { crustacean_connection_text(self.raw(), contents) })
    }
    fn name(&self) -> Bytes {
        text(|name| unsafe { crustacean_connection_name(self.raw(), name) })
    }
    fn size(&self) -> usize {
        unsafe { crustacean_connection_size(self.raw()) }
    }
    fn has_same_places(&self, other: &Self) -> bool {
        unsafe { crustacean_connection_same_places(self.raw(), other.raw()) != 0 }
    }
    fn sorted(self) -> Self {
        unsafe { crustacean_connection_sort(self.raw()) };
        self
    }
    fn resolve(&self) -> Operation<Vec<Address>> {
        started(unsafe { crustacean_connection_resolve(self.raw()) })
            .map_ok(|found| {
                collected(|addresses| unsafe {
                    crustacean_council_take_addresses(found as *mut RawResult, addresses);
                })
            })
            .boxed_local()
    }
}

#[derive(Clone)]
pub struct FlowCouncil {
    office: FlowOffice,
    configuration_disabled: i32,
}

pub const COUNCIL: FlowCouncil = FlowCouncil {
    office: OFFICE,
    configuration_disabled: 0,
};

impl Hosted for FlowCouncil {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        self.office.host()
    }
}

impl Office for FlowCouncil {
    type Transaction = FlowTransaction;

    fn limits(&self) -> Limits {
        self.office.limits()
    }
    fn unique_id(&self) -> Uid {
        self.office.unique_id()
    }
    fn follow(&self, transaction: &FlowTransaction, id: Uid) {
        self.office.follow(transaction, id);
    }
    fn announce(&self, message: &str) {
        Office::announce(&self.office, message);
    }
    fn forget_feed(&self, id: &[u8]) {
        self.office.forget_feed(id);
    }
    fn contact(&self, listing: &[u8]) -> Result<Contact, Fault> {
        self.office.contact(listing)
    }
    fn logs(&self, listing: &[u8]) -> Result<Vec<Address>, Fault> {
        self.office.logs(listing)
    }
}

impl Staff for FlowCouncil {
    type Worker = FlowWorker;

    fn worker(&self, listing: &[u8]) -> Result<FlowWorker, Fault> {
        self.office.worker(listing)
    }
}

impl Clerk for FlowCouncil {
    fn without_configuration(&self) -> Self {
        Self {
            configuration_disabled: 1,
            ..self.clone()
        }
    }
    fn nowhere(&self) -> FlowConnection {
        FlowConnection::received(unsafe { crustacean_connection_nowhere() })
    }
    fn residence(&self, listing: &[u8], attribute: &[u8]) -> Result<Option<Bytes>, Fault> {
        let read = |found| unsafe {
            crustacean_council_residence(listing.into(), attribute.into(), found)
        };
        let found: Vec<Text> = decoded(read).map_err(Fault::genuine)?;
        Ok(found.into_iter().map(|Text(value)| value).next())
    }
    fn enlist(
        &self,
        connection: FlowConnection,
        place: &[u8],
    ) -> Result<Option<FlowConnection>, Fault> {
        let enlisted =
            unsafe { crustacean_connection_enlist(connection.raw(), place.into()) }.result()?;
        Ok((enlisted != 0).then_some(connection))
    }
    fn members(&self, connection: &FlowConnection) -> Vec<String> {
        let members: Vec<Text> = collected(|members| unsafe {
            crustacean_connection_members(connection.raw(), members);
        });
        members
            .into_iter()
            .map(|Text(member)| String::from_utf8_lossy(&member).into_owned())
            .collect()
    }
}

impl Council for FlowCouncil {
    type Connection = FlowConnection;

    fn tolerance(&self) -> Tolerance {
        let tolerance = unsafe { crustacean_council_tolerance() };
        Tolerance {
            retries: tolerance.retries,
            pause: tolerance.pause,
            acceptable: tolerance.acceptable,
        }
    }
    fn connection(&self, text: &[u8]) -> Result<FlowConnection, Fault> {
        let parsed = unsafe { crustacean_connection_parse(text.into()) }.result()?;
        Ok(FlowConnection::received(parsed as *mut RawConnection))
    }
    fn at(&self, places: &[Address], name: &[u8]) -> FlowConnection {
        let places = raw_addresses(places);
        FlowConnection::received(unsafe {
            crustacean_connection_at(Items::from(&places[..]), name.into())
        })
    }
    fn renamed(&self, connection: &FlowConnection, name: &[u8]) -> FlowConnection {
        FlowConnection::received(unsafe {
            crustacean_connection_renamed(connection.raw(), name.into())
        })
    }
    fn recorded_name(&self, transaction: &FlowTransaction) -> Option<Bytes> {
        let names: Vec<Text> = collected(|name| {
            unsafe { crustacean_council_recorded_name(transaction.raw(), name) };
        });
        names.into_iter().map(|Text(name)| name).next()
    }
    fn portrait(&self, worker: &FlowWorker) -> Portrait {
        let texts: Vec<Text> =
            collected(|texts| unsafe { crustacean_council_portrait(worker.raw(), texts) });
        let mut texts = texts.into_iter().map(|Text(text)| text);
        Portrait {
            class: texts.next().unwrap_or_default(),
            locality: texts.next().unwrap_or_default(),
        }
    }
    fn reliability(&self, address: &Address) -> Reliability {
        flagged(
            unsafe { crustacean_council_is_reliable((*address).into()) },
            Reliability::Reliable,
            Reliability::Unreliable,
        )
    }
    fn poll(&self, connection: &FlowConnection) -> Operation<Vec<Recognition>> {
        started(unsafe { crustacean_council_poll(connection.raw()) })
            .map_ok(|found| {
                let leaders: Vec<i32> = collected(|leaders| unsafe {
                    crustacean_council_take_leaders(found as *mut RawResult, leaders);
                });
                leaders
                    .into_iter()
                    .map(|leader| flagged(leader, Recognition::Known, Recognition::Unknown))
                    .collect()
            })
            .boxed_local()
    }
    fn is_mutable(&self, connection: &FlowConnection) -> Operation<bool> {
        started(unsafe { crustacean_council_is_mutable(connection.raw()) })
            .map_ok(|mutable| mutable != 0)
            .boxed_local()
    }
    fn demand_untried(&self, stored: &[u8]) -> Result<(), Fault> {
        let untried = unsafe { crustacean_council_is_untried(stored.into()) };
        (untried != 0)
            .then_some(())
            .ok_or_else(|| Fault::violated("a replaced connection string never returns"))
    }
    fn remember(&self, connection: &FlowConnection) {
        unsafe { crustacean_council_remember(connection.raw()) };
    }
    fn forget(&self) {
        unsafe { crustacean_council_forget() };
    }
    fn protect(&self, coordinators: &[Address]) -> Result<(), Fault> {
        let coordinators = raw_addresses(coordinators);
        unsafe { crustacean_council_protect(Items::from(&coordinators[..])) }.finished()
    }
    fn protect_reliable(&self, coordinators: &[Address]) -> Option<usize> {
        let coordinators = raw_addresses(coordinators);
        let reliable =
            unsafe { crustacean_council_protect_reliable(Items::from(&coordinators[..])) };
        usize::try_from(reliable).ok()
    }
    fn confirm_configuration(&self, transaction: &FlowTransaction) -> Operation<()> {
        finished(unsafe {
            crustacean_council_confirm(transaction.raw(), self.configuration_disabled)
        })
    }
}

struct Retained(NonNull<RawReform>);

impl Drop for Retained {
    fn drop(&mut self) {
        unsafe { crustacean_reform_release(self.0.as_ptr()) };
    }
}

#[derive(Clone)]
struct FlowReform(Rc<Retained>);

impl FlowReform {
    unsafe fn retained(reform: *mut RawReform) -> Self {
        let reform = NonNull::new(reform).expect("a reform is given");
        unsafe { crustacean_reform_retain(reform.as_ptr()) };
        Self(Rc::new(Retained(reform)))
    }

    fn raw(&self) -> *mut RawReform {
        self.0.0.as_ptr()
    }
}

fn choice(found: u64) -> Result<Choice, Fault> {
    let mut result = 0;
    let coordinators = collected(|addresses| {
        result = unsafe { crustacean_council_take_choice(found as *mut RawResult, addresses) };
    });
    match result {
        1 => Ok(Choice::Kept),
        6 => Ok(Choice::TooFew),
        7 => Ok(Choice::Chosen(coordinators)),
        _ => Err(Fault::violated("a reform names coordinators")),
    }
}

impl Reform<FlowCouncil> for FlowReform {
    fn name(&self) -> Bytes {
        text(|name| unsafe { crustacean_reform_name(self.raw(), name) })
    }
    fn desired(
        &self,
        transaction: &FlowTransaction,
        current: &[Address],
        connection: &FlowConnection,
    ) -> Operation<Choice> {
        let current = raw_addresses(current);
        started(unsafe {
            crustacean_reform_desired(
                self.raw(),
                transaction.raw(),
                Items::from(&current[..]),
                connection.raw(),
            )
        })
        .map(|found| found.and_then(choice))
        .boxed_local()
    }
}

struct Chosen(Choice);

impl Delivery for Chosen {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        let (result, coordinators) = match self.0 {
            Choice::Kept => (Conclusion::SameAddresses, Vec::new()),
            Choice::TooFew => (Conclusion::NotEnoughMachines, Vec::new()),
            Choice::Chosen(coordinators) => (Conclusion::Success, raw_addresses(&coordinators)),
        };
        let coordinators = Items::from(&coordinators[..]);
        unsafe { crustacean_council_keep_choice(result as i32, coordinators) as u64 }
    }
}

struct Read(Option<FlowConnection>);

impl Delivery for Read {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        self.0.map_or(0, |connection| connection.into_raw() as u64)
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_council_choose(
    transaction: *mut RawTransaction,
    desired: i32,
    current: Items<RawAddress>,
    connection: *mut RawConnection,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    let connection = FlowConnection::received(connection);
    let current = unsafe { current.to_vec() };
    let current = current.into_iter().map(Address::from).collect::<Vec<_>>();
    let desired = usize::try_from(desired).ok();
    completion.run(async move {
        quorum::choose(&COUNCIL, &transaction, desired, &current, &connection)
            .await
            .map(Chosen)
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_council_spread(
    workers: Items<*mut RawWorker>,
    desired: i32,
    excluded: Items<RawAddress>,
    chosen: Collector<RawAddress>,
) {
    let workers = unsafe { workers.as_slice() }
        .iter()
        .map(|worker| unsafe { FlowWorker::copied(*worker) })
        .collect();
    let excluded = unsafe { excluded.to_vec() }
        .into_iter()
        .map(|server| Exclusion::of(&Address::from(server)))
        .collect();
    let places = quorum::chosen(&COUNCIL, workers, amount(desired), &excluded);
    chosen.extend(raw_addresses(&places));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_council_change(
    raw: *mut RawDatabase,
    reform: *mut RawReform,
    completion: RawCompletion,
) -> u64 {
    let (database, reform) = unsafe { (database(raw), FlowReform::retained(reform)) };
    let changed = quorum::change(COUNCIL, database, reform);
    completion.run(async move { changed.await.map(|outcome| outcome as u64) })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_council_reinstate(
    raw: *mut RawDatabase,
    transaction: *mut RawTransaction,
    proposed: *mut RawConnection,
    name: Items<u8>,
    configuration_disabled: i32,
    completion: RawCompletion,
) -> u64 {
    let database = unsafe { database(raw) };
    let transaction = FlowTransaction::received(transaction);
    let connection = FlowConnection::received(unsafe { crustacean_connection_copy(proposed) });
    let name = unsafe { name.to_bytes() };
    let council = FlowCouncil {
        configuration_disabled,
        ..COUNCIL
    };
    completion.run(async move {
        let (connection, outcome) =
            quorum::reinstate(&council, &database, &transaction, connection, name).await?;
        unsafe { crustacean_connection_assign(proposed, connection.raw()) };
        Ok(outcome.map_or(u64::MAX, |outcome| outcome as u64))
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_council_connection(
    raw: *mut RawDatabase,
    completion: RawCompletion,
) -> u64 {
    let read = quorum::read_connection(COUNCIL, unsafe { database(raw) });
    completion.run(async move { read.await.map(Read) })
}
