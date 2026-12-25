use crustacean_exported::exported;
use std::{ffi::c_void, mem::MaybeUninit, ptr::NonNull, rc::Rc};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use crustacean_shard_movement::{
    booking::{Booking, Rivals},
    forfeit::{Forfeit, forfeit},
    founding::{Founder, Founding},
    identity::Id,
    lease::{Intent, Lease},
    membership::{Dismissal, Recruit, Vacancy, dismiss, enroll, vacancy},
    mover::{MoveRules, Mover, Readiness, Shipment, Stage},
    placement::Naming,
    protocol,
    records::{Checkpoint, MoveRecord, Phase, Retired},
    region_map::Boundary,
    salvage::{Janitor, Salvage, clean_up},
    tuning::Switch,
};
use futures::{FutureExt, TryFutureExt, future::LocalBoxFuture};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
    memory::{Items, Span},
    move_database::{FlowDatabase, FlowTransaction, RawDatabase, RawTransaction, text},
};

#[repr(C)]
pub struct RawMover {
    opaque: [u8; 0],
}

#[repr(C)]
pub struct RawServer {
    opaque: [u8; 0],
}

#[repr(C)]
struct RawRecord {
    id: Id,
    version: i64,
    ranges: Items<Span>,
    sources: Items<Id>,
    destinations: Items<Id>,
    checkpoints: Items<Id>,
    priority: i32,
    phase: i32,
    mode: i32,
}

#[repr(C)]
struct RawCheckpoint {
    id: Id,
    mover: Id,
    keys: Span,
    sources: Items<Id>,
}

#[repr(C)]
struct RawRetired {
    id: Id,
    value: *mut c_void,
    description: *mut c_void,
}

#[repr(C)]
struct RawEntry {
    key: *mut c_void,
    value: *mut c_void,
}

unsafe extern "C-unwind" {
    fn crustacean_random_id() -> Id;
    fn crustacean_random_bits() -> u64;
    fn crustacean_interval_id() -> Id;
    fn crustacean_mover_close(mover: *mut RawMover);
    fn crustacean_mover_id(mover: *mut RawMover) -> Id;
    fn crustacean_mover_rules() -> MoveRules;
    fn crustacean_mover_database(mover: *mut RawMover) -> NonNull<RawDatabase>;
    fn crustacean_mover_enabled(mover: *mut RawMover) -> i32;
    fn crustacean_mover_take(mover: *mut RawMover, stage: Stage) -> *mut RawOperation;
    fn crustacean_mover_release(mover: *mut RawMover, stage: Stage);
    fn crustacean_mover_load_twins(
        mover: *mut RawMover,
        transaction: *mut RawTransaction,
    ) -> *mut RawOperation;
    fn crustacean_mover_twin(mover: *mut RawMover, server: Id) -> *mut RawServer;
    fn crustacean_mover_announce(mover: *mut RawMover);
    fn crustacean_mover_halt(mover: *mut RawMover) -> *mut RawOperation;
    fn crustacean_mover_enlist(mover: *mut RawMover, work: *mut c_void);
    fn crustacean_server_open(listing: Items<u8>) -> Outcome;
    fn crustacean_server_close(server: *mut RawServer);
    fn crustacean_server_id(server: *mut RawServer) -> Id;
    fn crustacean_server_shard_version(
        server: *mut RawServer,
        keys: Span,
        readiness: Readiness,
    ) -> *mut RawOperation;
    fn crustacean_server_probe(server: *mut RawServer, keys: Span) -> *mut RawOperation;
    fn crustacean_record_encode(record: *const RawRecord) -> *mut c_void;
    fn crustacean_record_decode(
        value: Items<u8>,
        context: *mut c_void,
        visit: extern "C-unwind" fn(*mut c_void, &RawRecord),
    ) -> Outcome;
    fn crustacean_checkpoint_encode(checkpoint: *const RawCheckpoint) -> *mut c_void;
    fn crustacean_checkpoint_retire(
        value: Items<u8>,
        retired: *mut MaybeUninit<RawRetired>,
    ) -> Outcome;
    fn crustacean_twin_entry(server: Id, twin: Id) -> RawEntry;
    fn crustacean_metadata_entry(server: Id) -> RawEntry;
    fn crustacean_metadata_key(server: Id) -> *mut c_void;
    fn crustacean_hashed_order(
        servers: Items<Id>,
        context: *mut c_void,
        visit: extern "C-unwind" fn(*mut c_void, Id),
    );
}

struct Moving {
    raw: *mut RawMover,
    host: FlowHost,
    rules: MoveRules,
    database: FlowDatabase,
}

impl Drop for Moving {
    fn drop(&mut self) {
        unsafe { crustacean_mover_close(self.raw) };
    }
}

#[derive(Clone)]
pub struct FlowMover(Rc<Moving>);

impl FlowMover {
    pub unsafe fn received(raw: *mut RawMover) -> Self {
        let id = unsafe { crustacean_mover_id(raw) };
        Self(Rc::new(Moving {
            raw,
            host: FlowHost { id: id.0 },
            rules: unsafe { crustacean_mover_rules() },
            database: unsafe { FlowDatabase::retained(crustacean_mover_database(raw)) },
        }))
    }

    fn raw(&self) -> *mut RawMover {
        self.0.raw
    }
}

impl Hosted for FlowMover {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

struct Interface(*mut RawServer);

impl Drop for Interface {
    fn drop(&mut self) {
        unsafe { crustacean_server_close(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowServer(Rc<Interface>);

impl FlowServer {
    pub fn raw(&self) -> *mut RawServer {
        self.0.0
    }
}

pub struct Permit {
    mover: FlowMover,
    stage: Stage,
}

impl Drop for Permit {
    fn drop(&mut self) {
        unsafe { crustacean_mover_release(self.mover.raw(), self.stage) };
    }
}

impl From<&RawRecord> for MoveRecord {
    fn from(raw: &RawRecord) -> Self {
        let ids = |ids: &Items<Id>| unsafe { ids.as_slice() }.iter().copied().collect();
        Self {
            id: raw.id,
            version: Version(raw.version),
            ranges: unsafe { raw.ranges.as_slice() }
                .iter()
                .map(|range| unsafe { range.to_range() })
                .collect(),
            priority: raw.priority,
            sources: ids(&raw.sources),
            destinations: ids(&raw.destinations),
            checkpoints: ids(&raw.checkpoints),
            phase: Phase::from(raw.phase),
            mode: raw.mode,
        }
    }
}

extern "C-unwind" fn keep_record(context: *mut c_void, record: &RawRecord) {
    let kept = unsafe { &mut *context.cast::<Option<MoveRecord>>() };
    *kept = Some(MoveRecord::from(record));
}

extern "C-unwind" fn keep_id(context: *mut c_void, id: Id) {
    unsafe { &mut *context.cast::<Vec<Id>>() }.push(id);
}

fn entry(raw: RawEntry) -> Boundary {
    Boundary {
        key: text(raw.key),
        value: text(raw.value),
    }
}

impl Mover for FlowMover {
    type Database = FlowDatabase;
    type Server = FlowServer;
    type Permit = Permit;

    fn database(&self) -> &FlowDatabase {
        &self.0.database
    }

    fn rules(&self) -> &MoveRules {
        &self.0.rules
    }

    fn trace(&self) -> Id {
        Id(self.0.host.id)
    }

    fn is_enabled(&self) -> bool {
        unsafe { crustacean_mover_enabled(self.raw()) != 0 }
    }

    fn random_id(&self) -> Id {
        unsafe { crustacean_random_id() }
    }

    fn interval_id(&self) -> Id {
        unsafe { crustacean_interval_id() }
    }

    fn random_bits(&self) -> u64 {
        unsafe { crustacean_random_bits() }
    }

    fn permit(&self, stage: Stage) -> Operation<Permit> {
        let mover = self.clone();
        finished(unsafe { crustacean_mover_take(self.raw(), stage) })
            .map_ok(move |()| Permit { mover, stage })
            .boxed_local()
    }

    fn server(&self, listing: &Bytes) -> Result<FlowServer, Fault> {
        let opened = unsafe { crustacean_server_open(Items::from(listing.as_ref())) };
        let raw = opened.result()? as *mut RawServer;
        Ok(FlowServer(Rc::new(Interface(raw))))
    }

    fn server_id(&self, server: &FlowServer) -> Id {
        unsafe { crustacean_server_id(server.raw()) }
    }

    fn load_twins(&self, transaction: &FlowTransaction) -> Operation<()> {
        finished(unsafe { crustacean_mover_load_twins(self.raw(), transaction.raw()) })
    }

    fn twin(&self, server: Id) -> Option<FlowServer> {
        let raw = unsafe { crustacean_mover_twin(self.raw(), server) };
        (!raw.is_null()).then(|| FlowServer(Rc::new(Interface(raw))))
    }

    fn shard_version(
        &self,
        server: &FlowServer,
        keys: &KeyRange,
        readiness: Readiness,
    ) -> Operation<Version> {
        let keys = Span::from(keys);
        started(unsafe { crustacean_server_shard_version(server.raw(), keys, readiness) })
            .map_ok(|version| Version(version as i64))
            .boxed_local()
    }

    fn probe(&self, server: &FlowServer, keys: &KeyRange) -> Operation<Option<Version>> {
        started(unsafe { crustacean_server_probe(server.raw(), Span::from(keys)) })
            .map_ok(|version| Some(Version(version as i64)).filter(|version| version.0 >= 0))
            .boxed_local()
    }

    fn announce(&self) {
        unsafe { crustacean_mover_announce(self.raw()) };
    }

    fn encode_move(&self, record: &MoveRecord) -> Bytes {
        let ranges: Vec<Span> = record.ranges.iter().map(Span::from).collect();
        let [sources, destinations, checkpoints] =
            [&record.sources, &record.destinations, &record.checkpoints]
                .map(|ids| ids.iter().copied().collect::<Vec<Id>>());
        let raw = RawRecord {
            id: record.id,
            version: record.version.0,
            ranges: Items::from(ranges.as_slice()),
            sources: Items::from(sources.as_slice()),
            destinations: Items::from(destinations.as_slice()),
            checkpoints: Items::from(checkpoints.as_slice()),
            priority: record.priority,
            phase: i32::from(record.phase),
            mode: record.mode,
        };
        text(unsafe { crustacean_record_encode(&raw) })
    }

    fn decode_move(&self, value: &Bytes) -> Result<MoveRecord, Fault> {
        let mut record: Option<MoveRecord> = None;
        let context = (&raw mut record).cast();
        let value = Items::from(value.as_ref());
        unsafe { crustacean_record_decode(value, context, keep_record) }.result()?;
        Ok(record.expect("the visitor receives the record"))
    }

    fn encode_checkpoint(&self, checkpoint: &Checkpoint) -> Bytes {
        let raw = RawCheckpoint {
            id: checkpoint.id,
            mover: checkpoint.mover,
            keys: Span::from(&checkpoint.keys),
            sources: Items::from(checkpoint.sources.as_slice()),
        };
        text(unsafe { crustacean_checkpoint_encode(&raw) })
    }

    fn retire_checkpoint(&self, value: &Bytes) -> Result<Retired, Fault> {
        let mut retired = MaybeUninit::uninit();
        let value = Items::from(value.as_ref());
        unsafe { crustacean_checkpoint_retire(value, &raw mut retired) }.result()?;
        let raw = unsafe { retired.assume_init() };
        Ok(Retired {
            id: raw.id,
            value: text(raw.value),
            description: String::from_utf8_lossy(&text(raw.description)).into_owned(),
        })
    }

    fn halt_distribution(&self) -> Operation<()> {
        finished(unsafe { crustacean_mover_halt(self.raw()) })
    }

    fn twin_entry(&self, server: Id, twin: Id) -> Boundary {
        entry(unsafe { crustacean_twin_entry(server, twin) })
    }

    fn metadata_entry(&self, server: Id) -> Boundary {
        entry(unsafe { crustacean_metadata_entry(server) })
    }

    fn metadata_key(&self, server: Id) -> Bytes {
        text(unsafe { crustacean_metadata_key(server) })
    }

    fn hashed_order(&self, servers: &[Id]) -> Vec<Id> {
        let mut ordered: Vec<Id> = Vec::with_capacity(servers.len());
        let context = (&raw mut ordered).cast();
        unsafe { crustacean_hashed_order(Items::from(servers), context, keep_id) };
        ordered
    }
}

pub struct Work(LocalBoxFuture<'static, Result<(), Fault>>);

impl Work {
    pub fn boxed(work: LocalBoxFuture<'static, Result<(), Fault>>) -> *mut c_void {
        Box::into_raw(Box::new(Self(work))).cast()
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_move_work_start(
    work: *mut Work,
    completion: RawCompletion,
) -> u64 {
    let Work(work) = *unsafe { Box::from_raw(work) };
    completion.run(work)
}

struct FlowJanitor(FlowMover);

impl Janitor for FlowJanitor {
    fn enlist(&self, work: LocalBoxFuture<'static, Result<(), Fault>>) {
        unsafe { crustacean_mover_enlist(self.0.raw(), Work::boxed(work)) };
    }
}

#[repr(C)]
pub struct RawBooking {
    id: Id,
    keys: Span,
    team: Items<Id>,
    healthy: Items<Id>,
    lease: Lease,
    remote: Switch,
    rivals: Rivals,
}

impl RawBooking {
    unsafe fn to_booking(&self) -> Booking {
        let ids = |ids: &Items<Id>| Rc::from(unsafe { ids.as_slice() });
        Booking {
            id: self.id,
            shipment: Shipment {
                keys: unsafe { self.keys.to_range() },
                team: ids(&self.team),
                healthy: ids(&self.healthy),
                lease: self.lease,
                remote: self.remote,
            },
            rivals: self.rivals,
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_move_start(
    mover: *mut RawMover,
    booking: &RawBooking,
    completion: RawCompletion,
) -> u64 {
    let (mover, booking) = unsafe { (FlowMover::received(mover), booking.to_booking()) };
    completion.run(protocol::start(mover, booking))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_move_finish(
    mover: *mut RawMover,
    booking: &RawBooking,
    completion: RawCompletion,
) -> u64 {
    let (mover, booking) = unsafe { (FlowMover::received(mover), booking.to_booking()) };
    completion.run(protocol::finish(mover, booking))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_move_transfer(
    mover: *mut RawMover,
    booking: &RawBooking,
    completion: RawCompletion,
) -> u64 {
    let (mover, booking) = unsafe { (FlowMover::received(mover), booking.to_booking()) };
    completion.run(protocol::transfer(mover, booking))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_move_clean_up(
    mover: *mut RawMover,
    id: Id,
    keys: Span,
    lease: Lease,
    helpers: Switch,
    completion: RawCompletion,
) -> u64 {
    let mover = unsafe { FlowMover::received(mover) };
    let order = Salvage {
        id,
        keys: unsafe { keys.to_range() },
        lease,
        stage: Stage::Clearing,
    };
    let janitor: Option<Rc<dyn Janitor>> = match helpers {
        Switch::Off => None,
        Switch::On => Some(Rc::new(FlowJanitor(mover.clone()))),
    };
    completion.run(clean_up(mover, order, janitor))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_lease_read(
    mover: *mut RawMover,
    found: *mut Lease,
    completion: RawCompletion,
) -> u64 {
    let mover = unsafe { FlowMover::received(mover) };
    completion.run(Lease::read(mover).map_ok(move |lease| unsafe { found.write(lease) }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_lease_take(
    mover: *mut RawMover,
    taken: *mut Lease,
    completion: RawCompletion,
) -> u64 {
    let mover = unsafe { FlowMover::received(mover) };
    completion.run(Lease::take(mover).map_ok(move |lease| unsafe { taken.write(lease) }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_lease_check(
    mover: *mut RawMover,
    transaction: *mut RawTransaction,
    lease: Lease,
    completion: RawCompletion,
) -> u64 {
    let mover = unsafe { FlowMover::received(mover) };
    let transaction = FlowTransaction::received(transaction);
    completion.run(async move { lease.hold(&mover, &transaction, Intent::Observe).await })
}

#[repr(C)]
pub struct RawRecruit {
    id: Id,
    pair: Id,
    datacenter: Items<u8>,
    bans: Items<Items<u8>>,
    bans_by_place: Items<Items<u8>>,
    listing: Items<u8>,
}

#[repr(C)]
pub struct RawEnrolled {
    version: i64,
    locality: i32,
    tag: i32,
}

fn present(id: Id) -> Option<Id> {
    Some(id).filter(|id| !id.is_none())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_server_enroll(
    mover: *mut RawMover,
    recruit: &RawRecruit,
    enrolled: *mut RawEnrolled,
    completion: RawCompletion,
) -> u64 {
    let mover = unsafe { FlowMover::received(mover) };
    let keys = |keys: &Items<Items<u8>>| {
        unsafe { keys.as_slice() }
            .iter()
            .map(|key| unsafe { key.to_bytes() })
            .collect()
    };
    let recruit = Recruit {
        id: recruit.id,
        pair: present(recruit.pair),
        datacenter: unsafe { recruit.datacenter.to_bytes() },
        bans: keys(&recruit.bans),
        bans_by_place: keys(&recruit.bans_by_place),
        listing: unsafe { recruit.listing.to_bytes() },
    };
    completion.run(enroll(mover, recruit).map_ok(move |found| {
        let raw = RawEnrolled {
            version: found.version.0,
            locality: i32::from(found.tag.locality.0),
            tag: i32::from(found.tag.id),
        };
        unsafe { enrolled.write(raw) };
    }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_server_dismiss(
    mover: *mut RawMover,
    server: Id,
    pair: Id,
    lease: Lease,
    completion: RawCompletion,
) -> u64 {
    let mover = unsafe { FlowMover::received(mover) };
    let order = Dismissal {
        server,
        pair: present(pair),
        lease,
    };
    completion.run(dismiss(mover, order))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_server_forfeit(
    mover: *mut RawMover,
    server: Id,
    heirs: Items<Id>,
    lease: Lease,
    completion: RawCompletion,
) -> u64 {
    let mover = unsafe { FlowMover::received(mover) };
    let order = Forfeit {
        server,
        heirs: Rc::from(unsafe { heirs.as_slice() }),
        lease,
    };
    completion.run(forfeit(mover, order))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_server_vacancy(
    transaction: *mut RawTransaction,
    server: Id,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    let host = FlowHost { id: server.0 };
    completion.run(async move {
        let found = vacancy(&host, &transaction, server).await?;
        Ok(match found {
            Vacancy::Occupied => 0_u64,
            Vacancy::Vacant => 1,
        })
    })
}

#[repr(C)]
pub struct RawFounder {
    id: Id,
    datacenter: Items<u8>,
    listing: Items<u8>,
    entries: Items<RawPair>,
}

#[repr(C)]
pub struct RawPair {
    key: Items<u8>,
    value: Items<u8>,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_founding_writes(
    founders: Items<RawFounder>,
    naming: Naming,
    change: Id,
    shard: Id,
    context: *mut c_void,
    visit: extern "C-unwind" fn(*mut c_void, RawPair),
) {
    let founders = unsafe { founders.as_slice() }.iter().map(|raw| Founder {
        id: raw.id,
        datacenter: unsafe { raw.datacenter.to_bytes() },
        listing: unsafe { raw.listing.to_bytes() },
        entries: unsafe { raw.entries.as_slice() }
            .iter()
            .map(|entry| Boundary {
                key: unsafe { entry.key.to_bytes() },
                value: unsafe { entry.value.to_bytes() },
            })
            .collect(),
    });
    let founding = Founding {
        naming,
        founders: founders.collect(),
        change,
        shard: present(shard),
    };
    founding.writes().iter().for_each(|write| {
        let pair = RawPair {
            key: Items::from(write.key.as_ref()),
            value: Items::from(write.value.as_ref()),
        };
        visit(context, pair);
    });
}
