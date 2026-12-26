use std::{ffi::c_void, ptr::NonNull};

use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_shard_teams::{
    fitness::{Ban, Calling},
    guarding::{Aptitude, Arrival, Listing, Neighbour, Prospects, Stores, Ward, guard},
    roster::ServerId,
    stores::{Clerk, Depot, Entries, Outdated, clear_outdated},
    tracker::Answer,
    vitals::{Change, Health, Recorded, Vacancy, Vitals},
    wiggle::Migration,
};
use futures::TryFutureExt;

use crate::{
    database::{FlowDatabase, FlowTransaction, RawDatabase, RawTransaction},
    flow::{Outcome, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
    memory::{Collector, Copied, Items, collected, written},
    wiggle::RawFound,
};

type Context = *mut c_void;

#[repr(C)]
pub struct RawListing {
    address: Items<u8>,
    ban: Ban,
}

impl From<RawListing> for Listing {
    fn from(raw: RawListing) -> Self {
        Self {
            ban: raw.ban,
            address: String::from_utf8_lossy(unsafe { raw.address.as_slice() }).into_owned(),
        }
    }
}

#[repr(C)]
pub struct RawOutdated {
    server: ServerId,
    store: Items<u8>,
}

impl From<RawOutdated> for Outdated {
    fn from(raw: RawOutdated) -> Self {
        Self {
            server: raw.server,
            store: String::from_utf8_lossy(unsafe { raw.store.as_slice() }).into_owned(),
        }
    }
}

#[repr(C)]
pub struct RawVitals {
    context: Context,
    distributor: [u64; 2],
    database: NonNull<RawDatabase>,
    server: ServerId,
    calling: Calling,
    release: extern "C-unwind" fn(Context),
    address: extern "C-unwind" fn(Context, Collector<Items<u8>>),
    zone: extern "C-unwind" fn(Context, Collector<Items<u8>>),
    sheltered_zone: extern "C-unwind" fn(Context, Collector<Items<u8>>),
    shelter_changed: extern "C-unwind" fn(Context) -> *mut RawOperation,
    is_shelter_settled: extern "C-unwind" fn(Context) -> Answer,
    end_shelter: extern "C-unwind" fn(Context),
    forget_shelter: extern "C-unwind" fn(Context),
    recorded: extern "C-unwind" fn(Context) -> Recorded,
    record: extern "C-unwind" fn(Context, Health),
    count_unhealthy: extern "C-unwind" fn(Context, Change),
    recruit_again: extern "C-unwind" fn(Context),
    want_teams: extern "C-unwind" fn(Context),
    revived: extern "C-unwind" fn(Context) -> *mut RawOperation,
    lost: extern "C-unwind" fn(Context) -> *mut RawOperation,
    is_available: extern "C-unwind" fn(Context) -> Answer,
    vacancy: extern "C-unwind" fn(Context) -> Vacancy,
    is_vacant: extern "C-unwind" fn(Context, *mut RawTransaction) -> *mut RawOperation,
    shards: extern "C-unwind" fn(Context) -> i32,
}

impl Drop for RawVitals {
    fn drop(&mut self) {
        (self.release)(self.context);
    }
}

struct FlowVitals {
    host: FlowHost,
    raw: RawVitals,
}

impl From<RawVitals> for FlowVitals {
    fn from(raw: RawVitals) -> Self {
        Self {
            host: FlowHost {
                id: raw.distributor,
            },
            raw,
        }
    }
}

impl Vitals for FlowVitals {
    type Host = FlowHost;
    type Database = FlowDatabase;

    fn database(&self) -> FlowDatabase {
        unsafe { FlowDatabase::retained(self.raw.database) }
    }

    fn server(&self) -> ServerId {
        self.raw.server
    }

    fn calling(&self) -> Calling {
        self.raw.calling
    }

    fn is_vacant(&self, transaction: &FlowTransaction) -> Operation<Answer> {
        let vacant = started((self.raw.is_vacant)(self.raw.context, transaction.raw()));
        Box::pin(vacant.map_ok(|vacant| match vacant {
            0 => Answer::No,
            _ => Answer::Yes,
        }))
    }

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn address(&self) -> String {
        written(|text| (self.raw.address)(self.raw.context, text))
    }

    fn zone(&self) -> Option<Bytes> {
        collected::<_, Copied>(|text| (self.raw.zone)(self.raw.context, text))
            .into_iter()
            .next()
            .map(|text| text.0)
    }

    fn sheltered_zone(&self) -> Option<Bytes> {
        collected::<_, Copied>(|text| (self.raw.sheltered_zone)(self.raw.context, text))
            .into_iter()
            .next()
            .map(|text| text.0)
    }

    fn shelter_changed(&self) -> Operation<()> {
        finished((self.raw.shelter_changed)(self.raw.context))
    }

    fn is_shelter_settled(&self) -> Answer {
        (self.raw.is_shelter_settled)(self.raw.context)
    }

    fn end_shelter(&self) {
        (self.raw.end_shelter)(self.raw.context);
    }

    fn forget_shelter(&self) {
        (self.raw.forget_shelter)(self.raw.context);
    }

    fn recorded(&self) -> Recorded {
        (self.raw.recorded)(self.raw.context)
    }

    fn record(&self, health: Health) {
        (self.raw.record)(self.raw.context, health);
    }

    fn count_unhealthy(&self, change: Change) {
        (self.raw.count_unhealthy)(self.raw.context, change);
    }

    fn recruit_again(&self) {
        (self.raw.recruit_again)(self.raw.context);
    }

    fn want_teams(&self) {
        (self.raw.want_teams)(self.raw.context);
    }

    fn revived(&self) -> Operation<()> {
        finished((self.raw.revived)(self.raw.context))
    }

    fn lost(&self) -> Operation<()> {
        finished((self.raw.lost)(self.raw.context))
    }

    fn is_available(&self) -> Answer {
        (self.raw.is_available)(self.raw.context)
    }

    fn vacancy(&self) -> Vacancy {
        (self.raw.vacancy)(self.raw.context)
    }

    fn shards(&self) -> i32 {
        (self.raw.shards)(self.raw.context)
    }
}

#[repr(C)]
pub struct RawClerk {
    context: Context,
    distributor: [u64; 2],
    database: NonNull<RawDatabase>,
    server: ServerId,
    calling: Calling,
    release: extern "C-unwind" fn(Context),
    identify: extern "C-unwind" fn(Context) -> *mut RawOperation,
    is_unsupported: extern "C-unwind" fn(Context) -> Answer,
    draft: extern "C-unwind" fn(Context),
    entries: extern "C-unwind" fn(Context, Collector<Items<u8>>),
    keep_age: extern "C-unwind" fn(Context, Items<u8>) -> Outcome,
    drafted: extern "C-unwind" fn(Context, Collector<Items<u8>>),
    token: extern "C-unwind" fn(Context, Collector<Items<u8>>),
    is_wanted: extern "C-unwind" fn(Context) -> Answer,
    is_retiring: extern "C-unwind" fn(Context) -> Answer,
    retire: extern "C-unwind" fn(Context),
    enqueue: extern "C-unwind" fn(Context),
}

impl Drop for RawClerk {
    fn drop(&mut self) {
        (self.release)(self.context);
    }
}

struct FlowClerk {
    host: FlowHost,
    raw: RawClerk,
}

impl From<RawClerk> for FlowClerk {
    fn from(raw: RawClerk) -> Self {
        Self {
            host: FlowHost {
                id: raw.distributor,
            },
            raw,
        }
    }
}

impl Clerk for FlowClerk {
    type Host = FlowHost;
    type Database = FlowDatabase;

    fn database(&self) -> FlowDatabase {
        unsafe { FlowDatabase::retained(self.raw.database) }
    }

    fn server(&self) -> ServerId {
        self.raw.server
    }

    fn calling(&self) -> Calling {
        self.raw.calling
    }

    fn entries(&self) -> Entries {
        let mut entries = collected::<Items<u8>, Copied>(|entries| {
            (self.raw.entries)(self.raw.context, entries);
        })
        .into_iter()
        .map(|entry| entry.0.to_vec());
        Entries {
            listing: entries.next().unwrap_or_default(),
            metadata: entries.next().unwrap_or_default(),
        }
    }

    fn keep_age(&self, stored: &[u8]) -> Result<(), Fault> {
        (self.raw.keep_age)(self.raw.context, stored.into()).finished()
    }

    fn drafted(&self) -> Vec<u8> {
        collected::<Items<u8>, Copied>(|text| (self.raw.drafted)(self.raw.context, text))
            .iter()
            .flat_map(|text| text.0.to_vec())
            .collect()
    }

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn identify(&self) -> Operation<()> {
        finished((self.raw.identify)(self.raw.context))
    }

    fn is_unsupported(&self) -> Answer {
        (self.raw.is_unsupported)(self.raw.context)
    }

    fn draft(&self) {
        (self.raw.draft)(self.raw.context);
    }

    fn token(&self) -> String {
        written(|text| (self.raw.token)(self.raw.context, text))
    }

    fn is_wanted(&self) -> Answer {
        (self.raw.is_wanted)(self.raw.context)
    }

    fn is_retiring(&self) -> Answer {
        (self.raw.is_retiring)(self.raw.context)
    }

    fn retire(&self) {
        (self.raw.retire)(self.raw.context);
    }

    fn enqueue(&self) {
        (self.raw.enqueue)(self.raw.context);
    }
}

#[repr(C)]
pub struct RawDepot {
    context: Context,
    distributor: [u64; 2],
    first_delay: f64,
    release: extern "C-unwind" fn(Context),
    servers: extern "C-unwind" fn(Context) -> usize,
    calm: extern "C-unwind" fn(Context) -> *mut RawOperation,
    migration: extern "C-unwind" fn(Context) -> Migration,
    configured: extern "C-unwind" fn(Context, Collector<Items<u8>>),
    outdated: extern "C-unwind" fn(Context, Collector<RawOutdated>),
    condemn: extern "C-unwind" fn(Context, ServerId),
}

impl Drop for RawDepot {
    fn drop(&mut self) {
        (self.release)(self.context);
    }
}

struct FlowDepot {
    host: FlowHost,
    raw: RawDepot,
}

impl From<RawDepot> for FlowDepot {
    fn from(raw: RawDepot) -> Self {
        Self {
            host: FlowHost {
                id: raw.distributor,
            },
            raw,
        }
    }
}

impl Depot for FlowDepot {
    type Host = FlowHost;

    fn first_delay(&self) -> f64 {
        self.raw.first_delay
    }

    fn outdated(&self) -> Vec<Outdated> {
        collected::<RawOutdated, Outdated>(|outdated| {
            (self.raw.outdated)(self.raw.context, outdated);
        })
    }

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn servers(&self) -> usize {
        (self.raw.servers)(self.raw.context)
    }

    fn calm(&self) -> Operation<()> {
        finished((self.raw.calm)(self.raw.context))
    }

    fn migration(&self) -> Migration {
        (self.raw.migration)(self.raw.context)
    }

    fn configured(&self) -> String {
        written(|text| (self.raw.configured)(self.raw.context, text))
    }

    fn condemn(&self, server: ServerId) {
        (self.raw.condemn)(self.raw.context, server);
    }
}

#[repr(C)]
pub struct RawWard {
    context: Context,
    distributor: [u64; 2],
    server: ServerId,
    calling: Calling,
    primary: Answer,
    release: extern "C-unwind" fn(Context),
    vitals: extern "C-unwind" fn(Context) -> RawVitals,
    clerk: extern "C-unwind" fn(Context) -> RawClerk,
    measured: extern "C-unwind" fn(Context) -> *mut RawOperation,
    desired_teams: extern "C-unwind" fn(Context) -> usize,
    is_lagging: extern "C-unwind" fn(Context) -> Answer,
    is_local: extern "C-unwind" fn(Context) -> Answer,
    is_well_placed: extern "C-unwind" fn(Context) -> Answer,
    is_store_due: extern "C-unwind" fn(Context) -> Answer,
    address: extern "C-unwind" fn(Context, Collector<Items<u8>>),
    process: extern "C-unwind" fn(Context, Collector<Items<u8>>),
    shards: extern "C-unwind" fn(Context) -> usize,
    neighbours: extern "C-unwind" fn(Context, Collector<Neighbour>),
    rouse: extern "C-unwind" fn(Context, Items<ServerId>),
    aptitude: extern "C-unwind" fn(Context) -> Aptitude,
    listings: extern "C-unwind" fn(Context, Collector<RawListing>),
    wiggling: extern "C-unwind" fn(Context) -> RawFound,
    expect_nothing: extern "C-unwind" fn(Context),
    expect_neighbour: extern "C-unwind" fn(Context, ServerId),
    expect_optimal_teams: extern "C-unwind" fn(Context),
    expect_listings: extern "C-unwind" fn(Context),
    expected: extern "C-unwind" fn(Context) -> *mut RawOperation,
    is_enabled: extern "C-unwind" fn(Context) -> Answer,
    expel: extern "C-unwind" fn(Context),
    recruit_again: extern "C-unwind" fn(Context),
    want_teams: extern "C-unwind" fn(Context),
    build_again: extern "C-unwind" fn(Context),
    prospects: extern "C-unwind" fn(Context) -> Prospects,
    released: extern "C-unwind" fn(Context) -> *mut RawOperation,
    finish_update: extern "C-unwind" fn(Context),
    remove: extern "C-unwind" fn(Context) -> *mut RawOperation,
    depart: extern "C-unwind" fn(Context),
    moved: extern "C-unwind" fn(Context) -> *mut RawOperation,
    arrival: extern "C-unwind" fn(Context) -> Arrival,
    adopt: extern "C-unwind" fn(Context),
    residents: extern "C-unwind" fn(Context) -> usize,
    raze_machine: extern "C-unwind" fn(Context),
    leave_machine: extern "C-unwind" fn(Context),
    find_machine: extern "C-unwind" fn(Context),
    rehouse: extern "C-unwind" fn(Context, Answer) -> Answer,
    is_discarding: extern "C-unwind" fn(Context) -> Answer,
    discard: extern "C-unwind" fn(Context),
    follow_moves: extern "C-unwind" fn(Context),
    store_condemned: extern "C-unwind" fn(Context) -> *mut RawOperation,
    stores: extern "C-unwind" fn(Context, Collector<Items<u8>>),
    roused: extern "C-unwind" fn(Context) -> *mut RawOperation,
    rest: extern "C-unwind" fn(Context),
    lag_changed: extern "C-unwind" fn(Context) -> *mut RawOperation,
    lag_policy_changed: extern "C-unwind" fn(Context) -> *mut RawOperation,
    queue_changed: extern "C-unwind" fn(Context) -> *mut RawOperation,
    queue: extern "C-unwind" fn(Context) -> i64,
    queue_threshold: extern "C-unwind" fn(Context) -> i64,
    rebalance: extern "C-unwind" fn(Context),
    trace_teams: extern "C-unwind" fn(Context),
    hears_faults: extern "C-unwind" fn(Context) -> Answer,
    complain: extern "C-unwind" fn(Context, i32),
}

impl Drop for RawWard {
    fn drop(&mut self) {
        (self.release)(self.context);
    }
}

struct FlowWard {
    host: FlowHost,
    raw: RawWard,
}

impl From<RawWard> for FlowWard {
    fn from(raw: RawWard) -> Self {
        Self {
            host: FlowHost {
                id: raw.distributor,
            },
            raw,
        }
    }
}

impl Ward for FlowWard {
    type Host = FlowHost;

    fn server(&self) -> ServerId {
        self.raw.server
    }

    fn calling(&self) -> Calling {
        self.raw.calling
    }
    type Vitals = FlowVitals;
    type Clerk = FlowClerk;

    fn vitals(&self) -> FlowVitals {
        (self.raw.vitals)(self.raw.context).into()
    }

    fn clerk(&self) -> FlowClerk {
        (self.raw.clerk)(self.raw.context).into()
    }

    fn primary(&self) -> Answer {
        self.raw.primary
    }

    fn neighbours(&self) -> Vec<Neighbour> {
        collected(|neighbours| (self.raw.neighbours)(self.raw.context, neighbours))
    }

    fn rouse(&self, servers: &[ServerId]) {
        (self.raw.rouse)(self.raw.context, servers.into());
    }

    fn listings(&self) -> Vec<Listing> {
        collected::<RawListing, Listing>(|listings| {
            (self.raw.listings)(self.raw.context, listings);
        })
    }

    fn wiggling(&self) -> Option<ServerId> {
        (self.raw.wiggling)(self.raw.context).into()
    }

    fn stores(&self) -> Stores {
        let mut stores = collected::<Items<u8>, Copied>(|stores| {
            (self.raw.stores)(self.raw.context, stores);
        })
        .into_iter()
        .map(|store| String::from_utf8_lossy(&store.0).into_owned());
        Stores {
            held: stores.next().unwrap_or_default(),
            configured: stores.next().unwrap_or_default(),
        }
    }

    fn complain(&self, fault: Fault) {
        (self.raw.complain)(self.raw.context, fault.code.0);
    }

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn measured(&self) -> Operation<()> {
        finished((self.raw.measured)(self.raw.context))
    }

    fn desired_teams(&self) -> usize {
        (self.raw.desired_teams)(self.raw.context)
    }

    fn is_lagging(&self) -> Answer {
        (self.raw.is_lagging)(self.raw.context)
    }

    fn is_local(&self) -> Answer {
        (self.raw.is_local)(self.raw.context)
    }

    fn is_well_placed(&self) -> Answer {
        (self.raw.is_well_placed)(self.raw.context)
    }

    fn is_store_due(&self) -> Answer {
        (self.raw.is_store_due)(self.raw.context)
    }

    fn address(&self) -> String {
        written(|text| (self.raw.address)(self.raw.context, text))
    }

    fn process(&self) -> String {
        written(|text| (self.raw.process)(self.raw.context, text))
    }

    fn shards(&self) -> usize {
        (self.raw.shards)(self.raw.context)
    }

    fn aptitude(&self) -> Aptitude {
        (self.raw.aptitude)(self.raw.context)
    }

    fn expect_nothing(&self) {
        (self.raw.expect_nothing)(self.raw.context);
    }

    fn expect_neighbour(&self, server: ServerId) {
        (self.raw.expect_neighbour)(self.raw.context, server);
    }

    fn expect_optimal_teams(&self) {
        (self.raw.expect_optimal_teams)(self.raw.context);
    }

    fn expect_listings(&self) {
        (self.raw.expect_listings)(self.raw.context);
    }

    fn expected(&self) -> Operation<()> {
        finished((self.raw.expected)(self.raw.context))
    }

    fn is_enabled(&self) -> Answer {
        (self.raw.is_enabled)(self.raw.context)
    }

    fn expel(&self) {
        (self.raw.expel)(self.raw.context);
    }

    fn recruit_again(&self) {
        (self.raw.recruit_again)(self.raw.context);
    }

    fn want_teams(&self) {
        (self.raw.want_teams)(self.raw.context);
    }

    fn build_again(&self) {
        (self.raw.build_again)(self.raw.context);
    }

    fn prospects(&self) -> Prospects {
        (self.raw.prospects)(self.raw.context)
    }

    fn released(&self) -> Operation<()> {
        finished((self.raw.released)(self.raw.context))
    }

    fn finish_update(&self) {
        (self.raw.finish_update)(self.raw.context);
    }

    fn remove(&self) -> Operation<()> {
        finished((self.raw.remove)(self.raw.context))
    }

    fn depart(&self) {
        (self.raw.depart)(self.raw.context);
    }

    fn moved(&self) -> Operation<()> {
        finished((self.raw.moved)(self.raw.context))
    }

    fn arrival(&self) -> Arrival {
        (self.raw.arrival)(self.raw.context)
    }

    fn adopt(&self) {
        (self.raw.adopt)(self.raw.context);
    }

    fn residents(&self) -> usize {
        (self.raw.residents)(self.raw.context)
    }

    fn raze_machine(&self) {
        (self.raw.raze_machine)(self.raw.context);
    }

    fn leave_machine(&self) {
        (self.raw.leave_machine)(self.raw.context);
    }

    fn find_machine(&self) {
        (self.raw.find_machine)(self.raw.context);
    }

    fn rehouse(&self, zone_changed: Answer) -> Answer {
        (self.raw.rehouse)(self.raw.context, zone_changed)
    }

    fn is_discarding(&self) -> Answer {
        (self.raw.is_discarding)(self.raw.context)
    }

    fn discard(&self) {
        (self.raw.discard)(self.raw.context);
    }

    fn follow_moves(&self) {
        (self.raw.follow_moves)(self.raw.context);
    }

    fn store_condemned(&self) -> Operation<()> {
        finished((self.raw.store_condemned)(self.raw.context))
    }

    fn roused(&self) -> Operation<()> {
        finished((self.raw.roused)(self.raw.context))
    }

    fn rest(&self) {
        (self.raw.rest)(self.raw.context);
    }

    fn lag_changed(&self) -> Operation<()> {
        finished((self.raw.lag_changed)(self.raw.context))
    }

    fn lag_policy_changed(&self) -> Operation<()> {
        finished((self.raw.lag_policy_changed)(self.raw.context))
    }

    fn queue_changed(&self) -> Operation<()> {
        finished((self.raw.queue_changed)(self.raw.context))
    }

    fn queue(&self) -> i64 {
        (self.raw.queue)(self.raw.context)
    }

    fn queue_threshold(&self) -> i64 {
        (self.raw.queue_threshold)(self.raw.context)
    }

    fn rebalance(&self) {
        (self.raw.rebalance)(self.raw.context);
    }

    fn trace_teams(&self) {
        (self.raw.trace_teams)(self.raw.context);
    }

    fn hears_faults(&self) -> Answer {
        (self.raw.hears_faults)(self.raw.context)
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_guard_run(
    ward: RawWard,
    added: i64,
    completion: RawCompletion,
) -> u64 {
    completion.run(guard(FlowWard::from(ward), Version(added)))
}

#[exported]
pub extern "C-unwind" fn crustacean_guard_clear_outdated(
    depot: RawDepot,
    completion: RawCompletion,
) -> u64 {
    completion.run(clear_outdated(FlowDepot::from(depot)))
}
