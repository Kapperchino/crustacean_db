use std::{
    cell::RefCell,
    convert::Infallible,
    ptr::NonNull,
    rc::{Rc, Weak},
};

use crustacean_backup::uid::Uid;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_exported::exported;
use crustacean_runtime::{eventual::Eventual, fault::Fault, host::Operation};
use crustacean_storage_server::{
    acquisition::{Budget, Mishap, Reach, Server, Shard, Source, acquire},
    arriving::{Arriving, publish, split},
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawOperation, finished, started},
    host::FlowHost,
    memory::{Items, Span},
    storage_range_reading::warn_about,
    storage_surveyor::{FlowSurveyor, RawServer},
};

#[repr(C)]
pub struct RawFetch {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {

    fn crustacean_storage_server_redeliver(server: *mut RawServer, update: *const RawUpdate);
    fn crustacean_update_new(version: i64) -> *mut RawUpdate;
    fn crustacean_update_drop(update: *mut RawUpdate);
    fn crustacean_unique_id() -> Uid;
    fn crustacean_storage_acquisition_new(
        server: *mut RawServer,
        id: Uid,
        range: Span,
    ) -> *mut RawFetch;
    fn crustacean_storage_acquisition_narrow(fetch: *mut RawFetch, range: Span);
    fn crustacean_storage_acquisition_boundary(fetch: *mut RawFetch) -> Items<u8>;
    fn crustacean_storage_acquisition_note_split(fetch: *mut RawFetch, withheld: usize);
    fn crustacean_storage_acquisition_trust_locality(fetch: *mut RawFetch);
    fn crustacean_storage_acquisition_report_copied(fetch: *mut RawFetch);
    fn crustacean_storage_acquisition_inject(
        fetch: *mut RawFetch,
        version: i64,
        updates: Items<*const RawUpdate>,
    );
    fn crustacean_storage_acquisition_report_success(fetch: *mut RawFetch);
    fn crustacean_storage_acquisition_drop(fetch: *mut RawFetch);
    fn crustacean_storage_acquisition_server(fetch: *mut RawFetch) -> u32;
    fn crustacean_storage_acquisition_version(fetch: *mut RawFetch) -> i64;
    fn crustacean_storage_acquisition_durable(fetch: *mut RawFetch) -> i64;
    fn crustacean_storage_acquisition_reached(
        fetch: *mut RawFetch,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_storage_acquisition_made_durable(
        fetch: *mut RawFetch,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_storage_acquisition_server_started(fetch: *mut RawFetch) -> *mut RawOperation;
    fn crustacean_storage_acquisition_forget_feed_removals(fetch: *mut RawFetch);
    fn crustacean_storage_acquisition_announce(fetch: *mut RawFetch);
    fn crustacean_storage_acquisition_last_available(fetch: *mut RawFetch) -> i64;
    fn crustacean_storage_acquisition_take_slot(fetch: *mut RawFetch) -> *mut RawOperation;
    fn crustacean_storage_acquisition_hold_slot(fetch: *mut RawFetch);
    fn crustacean_storage_acquisition_release_slot(fetch: *mut RawFetch);
    fn crustacean_storage_acquisition_source(fetch: *mut RawFetch) -> *mut RawOperation;
    fn crustacean_storage_acquisition_feeds_listed(fetch: *mut RawFetch) -> *mut RawOperation;
    fn crustacean_storage_acquisition_lock(fetch: *mut RawFetch) -> *mut RawOperation;
    fn crustacean_storage_acquisition_unlock(fetch: *mut RawFetch);
    fn crustacean_storage_acquisition_forget_locations(fetch: *mut RawFetch);
    fn crustacean_storage_acquisition_open_read(fetch: *mut RawFetch);
    fn crustacean_storage_acquisition_suffers(fetch: *mut RawFetch, mishap: Mishap) -> u32;
    fn crustacean_storage_acquisition_newest_committed(fetch: *mut RawFetch) -> *mut RawOperation;
    fn crustacean_storage_acquisition_report_lost_version(fetch: *mut RawFetch, outcome: Outcome);
    fn crustacean_storage_acquisition_read_at(fetch: *mut RawFetch, version: i64);
    fn crustacean_storage_acquisition_restored_source(fetch: *mut RawFetch) -> *mut RawOperation;
    fn crustacean_storage_acquisition_restored_version(
        fetch: *mut RawFetch,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_storage_acquisition_read_servers(fetch: *mut RawFetch);
    fn crustacean_storage_acquisition_read_backup(fetch: *mut RawFetch, version: i64);
    fn crustacean_storage_acquisition_expect_blocks(fetch: *mut RawFetch);
    fn crustacean_storage_acquisition_budget(fetch: *mut RawFetch) -> u32;
    fn crustacean_storage_acquisition_budget_changed(fetch: *mut RawFetch) -> *mut RawOperation;
    fn crustacean_storage_acquisition_next_block(fetch: *mut RawFetch) -> *mut RawOperation;
    fn crustacean_storage_acquisition_store_block(
        fetch: *mut RawFetch,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_storage_acquisition_sample_block(fetch: *mut RawFetch);
    fn crustacean_storage_acquisition_reach(fetch: *mut RawFetch) -> u32;
    fn crustacean_storage_acquisition_report_failed_block(fetch: *mut RawFetch, outcome: Outcome);
    fn crustacean_storage_acquisition_ignore_locality(fetch: *mut RawFetch);
    fn crustacean_storage_acquisition_report_attempts(
        fetch: *mut RawFetch,
        attempts: u32,
        version: i64,
    );
    fn crustacean_storage_acquisition_retry_delay(fetch: *mut RawFetch) -> f64;
    fn crustacean_storage_acquisition_fetch_feeds(fetch: *mut RawFetch, until: i64);
    fn crustacean_storage_acquisition_expect_data(fetch: *mut RawFetch, version: i64);
    fn crustacean_storage_acquisition_data_arrived(fetch: *mut RawFetch) -> *mut RawOperation;
    fn crustacean_storage_acquisition_feeds_fetched(fetch: *mut RawFetch) -> *mut RawOperation;
    fn crustacean_storage_acquisition_turn_in_update(fetch: *mut RawFetch) -> *mut RawOperation;
    fn crustacean_storage_acquisition_transfer(fetch: *mut RawFetch, version: i64);
    fn crustacean_storage_acquisition_fetch_new_feeds(fetch: *mut RawFetch, after: i64, until: i64);
    fn crustacean_storage_acquisition_new_feeds_fetched(fetch: *mut RawFetch) -> *mut RawOperation;
    fn crustacean_storage_acquisition_make_available(fetch: *mut RawFetch, version: i64);
    fn crustacean_storage_acquisition_report_end(fetch: *mut RawFetch, outcome: Outcome);
    fn crustacean_storage_acquisition_discard_stored(fetch: *mut RawFetch);
    fn crustacean_storage_acquisition_discard_applied(fetch: *mut RawFetch);
    fn crustacean_storage_acquisition_fail(fetch: *mut RawFetch, outcome: Outcome);
}

fn failed(fault: &Fault) -> Outcome {
    Outcome::from(Err::<u64, _>(*fault))
}

fn source(raw: u64) -> Source {
    match raw {
        0 => Source::Servers,
        _ => Source::Backup,
    }
}

#[repr(C)]
pub struct RawUpdate {
    _opaque: [u8; 0],
}

pub struct FlowUpdate(NonNull<RawUpdate>);

impl From<NonNull<RawUpdate>> for FlowUpdate {
    fn from(update: NonNull<RawUpdate>) -> Self {
        Self(update)
    }
}

impl FlowUpdate {
    pub fn open(version: Version) -> Self {
        let update = unsafe { crustacean_update_new(version.0) };
        Self(NonNull::new(update).expect("a new update exists"))
    }

    pub fn as_ptr(&self) -> *mut RawUpdate {
        self.0.as_ptr()
    }
}

impl Drop for FlowUpdate {
    fn drop(&mut self) {
        unsafe { crustacean_update_drop(self.as_ptr()) };
    }
}

pub type FlowArriving = Arriving<FlowUpdate>;

struct FlowFetch {
    fetch: NonNull<RawFetch>,
    surveyor: FlowSurveyor,
    landing: RefCell<Weak<FlowArriving>>,
    warning: RefCell<Eventual<Infallible>>,
    host: FlowHost,
}

impl FlowFetch {
    fn new(surveyor: FlowSurveyor, landing: &Weak<FlowArriving>, range: &KeyRange) -> Self {
        let fetch_id = unsafe { crustacean_unique_id() };
        let warning = warn_about(landing.clone());
        let fetch = unsafe {
            crustacean_storage_acquisition_new(surveyor.as_ptr(), fetch_id, range.into())
        };
        Self {
            fetch: NonNull::new(fetch).expect("a new fetch exists"),
            surveyor,
            landing: RefCell::new(landing.clone()),
            warning: RefCell::new(warning),
            host: surveyor.host(),
        }
    }

    fn raw(&self) -> *mut RawFetch {
        self.fetch.as_ptr()
    }
}

impl Drop for FlowFetch {
    fn drop(&mut self) {
        unsafe { crustacean_storage_acquisition_drop(self.raw()) };
    }
}

pub fn arrive(surveyor: FlowSurveyor, range: KeyRange) -> Rc<FlowArriving> {
    Arriving::begin(range.clone(), |landing| {
        Eventual::launch(acquire(FlowFetch::new(surveyor, &landing, &range)))
    })
}

impl Shard for FlowFetch {
    type Host = FlowHost;
    type Contents = FlowUpdate;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn landing(&self) -> Result<Rc<FlowArriving>, Fault> {
        let landing = self.landing.borrow().upgrade();
        landing.ok_or_else(|| Fault::violated("a shard outlives its fetch"))
    }

    fn server(&self) -> Server {
        match unsafe { crustacean_storage_acquisition_server(self.raw()) } {
            0 => Server::Running,
            _ => Server::ShuttingDown,
        }
    }

    fn version(&self) -> Version {
        Version(unsafe { crustacean_storage_acquisition_version(self.raw()) })
    }

    fn durable(&self) -> Version {
        Version(unsafe { crustacean_storage_acquisition_durable(self.raw()) })
    }

    fn reached(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_storage_acquisition_reached(self.raw(), version.0) })
    }

    fn made_durable(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_storage_acquisition_made_durable(self.raw(), version.0) })
    }

    fn server_started(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_acquisition_server_started(self.raw()) })
    }

    fn forget_feed_removals(&self) {
        unsafe { crustacean_storage_acquisition_forget_feed_removals(self.raw()) };
    }

    fn announce(&self) {
        unsafe { crustacean_storage_acquisition_announce(self.raw()) };
    }

    fn last_available(&self) -> Option<Version> {
        Some(Version(unsafe {
            crustacean_storage_acquisition_last_available(self.raw())
        }))
        .filter(|&version| version != Version::NONE)
    }

    fn take_slot(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_acquisition_take_slot(self.raw()) })
    }

    fn hold_slot(&self) {
        unsafe { crustacean_storage_acquisition_hold_slot(self.raw()) };
    }

    fn release_slot(&self) {
        unsafe { crustacean_storage_acquisition_release_slot(self.raw()) };
    }

    fn source(&self) -> Operation<Source> {
        started(unsafe { crustacean_storage_acquisition_source(self.raw()) })
            .map_ok(source)
            .boxed_local()
    }

    fn feeds_listed(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_acquisition_feeds_listed(self.raw()) })
    }

    fn lock(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_acquisition_lock(self.raw()) })
    }

    fn unlock(&self) {
        unsafe { crustacean_storage_acquisition_unlock(self.raw()) };
    }

    fn forget_locations(&self) {
        unsafe { crustacean_storage_acquisition_forget_locations(self.raw()) };
    }

    fn open_read(&self) {
        unsafe { crustacean_storage_acquisition_open_read(self.raw()) };
    }

    fn suffers(&self, mishap: Mishap) -> bool {
        unsafe { crustacean_storage_acquisition_suffers(self.raw(), mishap) != 0 }
    }

    fn newest_committed(&self) -> Operation<Version> {
        started(unsafe { crustacean_storage_acquisition_newest_committed(self.raw()) })
            .map_ok(|version| Version(version as i64))
            .boxed_local()
    }

    fn report_lost_version(&self, fault: &Fault) {
        unsafe { crustacean_storage_acquisition_report_lost_version(self.raw(), failed(fault)) };
    }

    fn read_at(&self, version: Version) {
        unsafe { crustacean_storage_acquisition_read_at(self.raw(), version.0) };
    }

    fn restored_source(&self) -> Operation<Source> {
        started(unsafe { crustacean_storage_acquisition_restored_source(self.raw()) })
            .map_ok(source)
            .boxed_local()
    }

    fn restored_version(&self, version: Version) -> Operation<Version> {
        started(unsafe { crustacean_storage_acquisition_restored_version(self.raw(), version.0) })
            .map_ok(|version| Version(version as i64))
            .boxed_local()
    }

    fn read_servers(&self) {
        unsafe { crustacean_storage_acquisition_read_servers(self.raw()) };
    }

    fn read_backup(&self, version: Version) {
        unsafe { crustacean_storage_acquisition_read_backup(self.raw(), version.0) };
    }

    fn expect_blocks(&self) {
        unsafe { crustacean_storage_acquisition_expect_blocks(self.raw()) };
    }

    fn budget(&self) -> Budget {
        match unsafe { crustacean_storage_acquisition_budget(self.raw()) } {
            0 => Budget::Left,
            _ => Budget::Used,
        }
    }

    fn budget_changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_acquisition_budget_changed(self.raw()) })
    }

    fn next_block(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_acquisition_next_block(self.raw()) })
    }

    fn store_block(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_storage_acquisition_store_block(self.raw(), version.0) })
    }

    fn sample_block(&self) {
        unsafe { crustacean_storage_acquisition_sample_block(self.raw()) };
    }

    fn reach(&self) -> Reach {
        match unsafe { crustacean_storage_acquisition_reach(self.raw()) } {
            0 => Reach::Nothing,
            1 => Reach::Part,
            _ => Reach::Everything,
        }
    }

    fn report_failed_block(&self, fault: &Fault) {
        unsafe { crustacean_storage_acquisition_report_failed_block(self.raw(), failed(fault)) };
    }

    fn ignore_locality(&self) {
        unsafe { crustacean_storage_acquisition_ignore_locality(self.raw()) };
    }

    fn report_attempts(&self, attempts: u32, version: Version) {
        unsafe { crustacean_storage_acquisition_report_attempts(self.raw(), attempts, version.0) };
    }

    fn retry_delay(&self) -> f64 {
        unsafe { crustacean_storage_acquisition_retry_delay(self.raw()) }
    }

    fn split(&self) -> Result<(), Fault> {
        let landing = self.landing()?;
        let withheld = landing.take_withheld();
        let boundary = unsafe { crustacean_storage_acquisition_boundary(self.raw()).to_bytes() };
        let earlier = split(self.surveyor.estate(), &self.surveyor, landing, &boundary)?;
        self.landing.replace(Rc::downgrade(&earlier));
        let warning = warn_about(Rc::downgrade(&earlier));
        drop(self.warning.replace(warning));
        unsafe { crustacean_storage_acquisition_narrow(self.raw(), earlier.range().into()) };
        for update in withheld {
            let update = update.contents.as_ptr();
            unsafe { crustacean_storage_server_redeliver(self.surveyor.as_ptr(), update) };
        }
        unsafe { crustacean_storage_acquisition_note_split(self.raw(), earlier.withholds()) };
        Ok(())
    }

    fn trust_locality(&self) {
        unsafe { crustacean_storage_acquisition_trust_locality(self.raw()) };
    }

    fn report_copied(&self) {
        unsafe { crustacean_storage_acquisition_report_copied(self.raw()) };
    }

    fn fetch_feeds(&self, until: Version) {
        unsafe { crustacean_storage_acquisition_fetch_feeds(self.raw(), until.0) };
    }

    fn expect_data(&self, version: Version) {
        unsafe { crustacean_storage_acquisition_expect_data(self.raw(), version.0) };
    }

    fn data_arrived(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_acquisition_data_arrived(self.raw()) })
    }

    fn feeds_fetched(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_acquisition_feeds_fetched(self.raw()) })
    }

    fn turn_in_update(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_acquisition_turn_in_update(self.raw()) })
    }

    fn transfer(&self, version: Version) {
        unsafe { crustacean_storage_acquisition_transfer(self.raw(), version.0) };
    }

    fn fetch_new_feeds(&self, after: Version, until: Version) {
        unsafe { crustacean_storage_acquisition_fetch_new_feeds(self.raw(), after.0, until.0) };
    }

    fn inject(&self, version: Version, updates: Vec<FlowUpdate>) {
        let updates: Vec<*const RawUpdate> = updates
            .iter()
            .map(|update| update.as_ptr().cast_const())
            .collect();
        unsafe {
            crustacean_storage_acquisition_inject(self.raw(), version.0, Items::from(&updates[..]))
        };
    }

    fn new_feeds_fetched(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_acquisition_new_feeds_fetched(self.raw()) })
    }

    fn make_available(&self, version: Version) {
        unsafe { crustacean_storage_acquisition_make_available(self.raw(), version.0) };
    }

    fn publish(&self) -> Result<(), Fault> {
        publish(self.surveyor.estate(), &self.surveyor, self.landing()?)
    }

    fn report_success(&self) {
        unsafe { crustacean_storage_acquisition_report_success(self.raw()) };
    }

    fn report_end(&self, fault: &Fault) {
        unsafe { crustacean_storage_acquisition_report_end(self.raw(), failed(fault)) };
    }

    fn discard_stored(&self) {
        unsafe { crustacean_storage_acquisition_discard_stored(self.raw()) };
    }

    fn discard_applied(&self) {
        unsafe { crustacean_storage_acquisition_discard_applied(self.raw()) };
    }

    fn fail(&self, fault: &Fault) {
        unsafe { crustacean_storage_acquisition_fail(self.raw(), failed(fault)) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_arrival_begin(
    surveyor: FlowSurveyor,
    span: Span,
) -> *const FlowArriving {
    Rc::into_raw(arrive(surveyor, unsafe { span.to_range() }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_arrival_withhold(
    arriving: &FlowArriving,
    version: i64,
) -> Outcome {
    let version = Version(version);
    arriving
        .withhold(version, || FlowUpdate::open(version), FlowUpdate::as_ptr)
        .map(|update| update as u64)
        .into()
}
