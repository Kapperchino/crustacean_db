use std::{cell::Cell, ffi::c_void, ptr::NonNull, rc::Rc};

use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_exported::exported;
use crustacean_log::{
    facility::{Facility, Pace},
    founding::{Founding, Notes},
    generation::{Generation, Inheritance, Marks, Settings, SpillType},
    identity::LogId,
    pop::{Admission, Gatekeeper, Pop, Replay},
    queue_commit::Committing,
    replay::EmptyCheck,
    shared::{Balance, Shared, Tuning},
    station::{Meter, Milestone, Redirection, Station},
    upkeep::Upkeep,
};
use crustacean_runtime::host::Operation;
use crustacean_storage::table::Row;

use crate::{
    flow::{Delivery, RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::Items,
    queue::{Queue, shared},
    rows::FlowRows,
    signals::{Mark, Signal},
};

pub type Log = Shared<FlowHost>;
pub type Era = Generation<FlowHost>;
type Work = Operation<()>;

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawTag {
    locality: i32,
    id: u32,
}

impl From<RawTag> for Tag {
    fn from(raw: RawTag) -> Self {
        Self {
            locality: Locality(raw.locality as i8),
            id: raw.id as u16,
        }
    }
}

impl From<Tag> for RawTag {
    fn from(tag: Tag) -> Self {
        Self {
            locality: i32::from(tag.locality.0),
            id: u32::from(tag.id),
        }
    }
}

unsafe extern "C-unwind" {
    fn crustacean_station_destroy(station: *mut c_void);
    fn crustacean_station_count(station: *mut c_void, meter: Meter, amount: i64);
    fn crustacean_station_reach(station: *mut c_void, milestone: Milestone, version: i64);
    fn crustacean_station_measure_blocking(station: *mut c_void, tag: RawTag, seconds: f64);
    fn crustacean_station_adopt(station: *mut c_void, work: *mut c_void);
    fn crustacean_station_pop_routers(station: *mut c_void, version: i64, known_committed: i64);
    fn crustacean_station_is_removed(station: *mut c_void) -> i32;
    fn crustacean_station_end(station: *mut c_void);
    fn crustacean_station_redirect(
        station: *mut c_void,
        tag: RawTag,
        to: i64,
        redirected: *mut i64,
    ) -> i32;
    fn crustacean_facility_commit_queue(facility: *mut c_void) -> *mut RawOperation;
    fn crustacean_facility_adopt(facility: *mut c_void, work: *mut c_void);
    fn crustacean_facility_pace(facility: *mut c_void) -> Pace;
}

struct FlowFacility(*mut c_void);

impl Facility for FlowFacility {
    fn commit_queue(&self) -> Operation<()> {
        finished(unsafe { crustacean_facility_commit_queue(self.0) })
    }

    fn adopt(&self, work: Operation<()>) {
        let work: *mut Work = Box::into_raw(Box::new(work));
        unsafe { crustacean_facility_adopt(self.0, work.cast()) };
    }

    fn pace(&self) -> Pace {
        unsafe { crustacean_facility_pace(self.0) }
    }
}

struct FlowStation(NonNull<c_void>);

impl Drop for FlowStation {
    fn drop(&mut self) {
        unsafe { crustacean_station_destroy(self.0.as_ptr()) };
    }
}

impl Station for FlowStation {
    fn count(&self, meter: Meter, amount: i64) {
        unsafe { crustacean_station_count(self.0.as_ptr(), meter, amount) };
    }

    fn reach(&self, milestone: Milestone, version: Version) {
        unsafe { crustacean_station_reach(self.0.as_ptr(), milestone, version.0) };
    }

    fn measure_blocking(&self, tag: Tag, seconds: f64) {
        unsafe {
            crustacean_station_measure_blocking(self.0.as_ptr(), RawTag::from(tag), seconds);
        };
    }

    fn adopt(&self, work: Operation<()>) {
        let work: *mut Work = Box::into_raw(Box::new(work));
        unsafe { crustacean_station_adopt(self.0.as_ptr(), work.cast()) };
    }

    fn pop_routers(&self, version: Version, known_committed: Version) {
        unsafe {
            crustacean_station_pop_routers(self.0.as_ptr(), version.0, known_committed.0);
        };
    }

    fn is_removed(&self) -> bool {
        unsafe { crustacean_station_is_removed(self.0.as_ptr()) != 0 }
    }

    fn end(&self) {
        unsafe { crustacean_station_end(self.0.as_ptr()) };
    }

    fn redirect(&self, tag: Tag, to: Version) -> Redirection {
        let mut redirected = 0;
        let found = unsafe {
            crustacean_station_redirect(self.0.as_ptr(), RawTag::from(tag), to.0, &mut redirected)
        };
        match found {
            0 => Redirection::Unavailable,
            1 => Redirection::Unmapped,
            _ => Redirection::To(Version(redirected)),
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_work_start(
    work: *mut Work,
    completion: RawCompletion,
) -> u64 {
    completion.run(*unsafe { Box::from_raw(work) })
}

#[repr(C)]
pub struct LogOptions {
    id: [u64; 2],
    store: *mut c_void,
    queue: *const Queue,
    facility: *mut c_void,
    tuning: Tuning,
}

impl LogOptions {
    pub unsafe fn open(self) -> Log {
        Shared::new(
            FlowHost { id: self.id },
            self.tuning,
            Rc::new(FlowRows::new(self.store)),
            unsafe { shared::<Queue>(self.queue) },
            Rc::new(FlowFacility(self.facility)),
        )
    }
}

#[repr(C)]
pub struct GenerationOptions {
    id: [u64; 2],
    router_tags: i32,
    state_tags: i32,
    tags: Items<RawTag>,
    spill_by_reference: i32,
    protocol: u64,
}

impl GenerationOptions {
    unsafe fn settings(&self) -> Settings {
        Settings {
            id: LogId(self.id),
            router_tags: self.router_tags,
            state_tags: self.state_tags,
            tags: unsafe { self.tags.as_slice() }
                .iter()
                .copied()
                .map(Tag::from)
                .collect(),
            spill_type: match self.spill_by_reference {
                0 => SpillType::Value,
                _ => SpillType::Reference,
            },
            protocol: self.protocol,
        }
    }
}

#[repr(C)]
pub struct Legacy {
    start: i64,
    recover_at: i64,
    tags: Items<RawTag>,
    older_generations: Items<i64>,
}

impl Legacy {
    unsafe fn inheritance(&self) -> Inheritance {
        let (tags, older_generations) =
            unsafe { (self.tags.as_slice(), self.older_generations.as_slice()) };
        Inheritance {
            start: Version(self.start),
            recover_at: Version(self.recover_at),
            tags: tags.iter().copied().map(Tag::from).collect(),
            older_generations: older_generations.iter().copied().map(Version).collect(),
        }
    }
}

pub unsafe fn text(bytes: Items<u8>) -> String {
    String::from_utf8_lossy(unsafe { bytes.as_slice() }).into_owned()
}

impl Delivery for Version {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        self.0 as u64
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_log_open(options: LogOptions) -> *const Log {
    Rc::into_raw(Rc::new(unsafe { options.open() }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_log_close(log: *const Log) {
    let log = unsafe { Rc::from_raw(log) };
    log.registry.clear();
}

#[exported]
pub extern "C-unwind" fn crustacean_log_terminate(log: &Log) {
    log.terminated.set(true);
}

#[exported]
pub extern "C-unwind" fn crustacean_log_bytes(log: &Log) -> &Balance {
    &log.bytes
}

#[exported]
pub extern "C-unwind" fn crustacean_log_overhead(log: &Log) -> &Balance {
    &log.overhead
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_log_enroll(log: &Log, era: *const Era) {
    log.registry.enroll(unsafe { shared(era) });
}

#[exported]
pub extern "C-unwind" fn crustacean_log_remove(log: &Log, era: &Era) -> usize {
    log.remove(era)
}

#[exported]
pub extern "C-unwind" fn crustacean_log_append_to_pop(log: &Log, era: &Era) {
    log.registry.append_to_pop(era.settings.id);
}

#[exported]
pub extern "C-unwind" fn crustacean_log_append_to_spill(log: &Log, era: &Era) {
    log.registry.append_to_spill(era.settings.id);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_log_maintain(
    log: *const Log,
    completion: RawCompletion,
) -> u64 {
    completion.run(Upkeep(unsafe { shared(log) }).run())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_log_check_empty(
    log: *const Log,
    completion: RawCompletion,
) -> u64 {
    completion.run(EmptyCheck(unsafe { shared(log) }).run())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_log_found(
    log: *const Log,
    completion: RawCompletion,
) -> u64 {
    completion.run(Notes(unsafe { shared(log) }).found())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_log_write(
    log: *const Log,
    key: Items<u8>,
    value: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let (key, value) = unsafe { (key.to_bytes(), value.to_bytes()) };
    completion.run(Notes(unsafe { shared(log) }).write(Row { key, value }))
}

#[exported]
pub extern "C-unwind" fn crustacean_log_volatile_bytes(log: &Log) -> &Cell<i64> {
    &log.volatile_bytes
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_generation_found(
    era: *const Era,
    completion: RawCompletion,
) -> u64 {
    completion.run(Founding(unsafe { shared(era) }).run())
}

#[exported]
pub extern "C-unwind" fn crustacean_log_announce(log: &Log) {
    log.enrolled.fire();
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_log_commit_queue(
    log: *const Log,
    completion: RawCompletion,
) -> u64 {
    completion.run(Committing::new(unsafe { shared(log) }).run())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_generation_close_pops(
    era: &Era,
    owner: Items<u8>,
) -> Admission {
    Gatekeeper(era).close(unsafe { text(owner) })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_generation_open_pops(
    era: &Era,
    owner: Items<u8>,
) -> Admission {
    Gatekeeper(era).open(unsafe { text(owner) })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_generation_open(
    log: *const Log,
    station: NonNull<c_void>,
    options: GenerationOptions,
) -> *const Era {
    Rc::into_raw(Rc::new(Generation::new(
        FlowHost { id: options.id },
        unsafe { shared(log) },
        Box::new(FlowStation(station)),
        unsafe { options.settings() },
    )))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_generation_retain(era: *const Era) {
    unsafe { Rc::increment_strong_count(era) };
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_generation_release(era: *const Era) {
    unsafe { Rc::decrement_strong_count(era) };
}

#[exported]
pub extern "C-unwind" fn crustacean_generation_marks(era: &Era) -> &Marks {
    &era.marks
}

#[exported]
pub extern "C-unwind" fn crustacean_generation_version(era: &Era) -> *const Mark {
    Rc::into_raw(era.version.clone())
}

#[exported]
pub extern "C-unwind" fn crustacean_generation_queue_committed(era: &Era) -> *const Mark {
    Rc::into_raw(era.queue_committed.clone())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_generation_lock(
    era: *const Era,
    completion: RawCompletion,
) -> u64 {
    completion.run(unsafe { shared(era) }.lock())
}

#[exported]
pub extern "C-unwind" fn crustacean_log_peek_streams(log: &Log) -> &Cell<i64> {
    &log.peek_streams
}

#[exported]
pub extern "C-unwind" fn crustacean_generation_retire(era: &Era) {
    era.retire();
}

#[exported]
pub extern "C-unwind" fn crustacean_generation_depart(era: &Era) {
    era.depart();
}

#[exported]
pub extern "C-unwind" fn crustacean_generation_stopped(era: &Era) -> &Signal {
    &era.stopped
}

#[exported]
pub extern "C-unwind" fn crustacean_generation_recovered(era: &Era) -> &Signal {
    &era.recovery.complete
}

#[exported]
pub extern "C-unwind" fn crustacean_generation_least_popped_tag(era: &Era) -> RawTag {
    RawTag::from(era.least_popped_tag.get())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_generation_inherit(era: &Era, legacy: Legacy) {
    era.inherit(unsafe { legacy.inheritance() });
}

#[exported]
pub extern "C-unwind" fn crustacean_generation_catch_up(era: &Era, to: i64) {
    era.catch_up(Version(to));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_generation_await_progress(
    era: *const Era,
    known: i64,
    completion: RawCompletion,
) -> u64 {
    completion.run(unsafe { shared(era) }.await_progress(Version(known)))
}

#[exported]
pub extern "C-unwind" fn crustacean_generation_interrupt_commits(era: &Era) {
    era.interruptions.interrupt();
}

#[exported]
pub extern "C-unwind" fn crustacean_generation_committing(era: &Era) -> &Signal {
    &era.committing
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_generation_pop(
    era: *const Era,
    tag: RawTag,
    to: i64,
    completion: RawCompletion,
) -> u64 {
    let pop = Pop {
        generation: unsafe { shared(era) },
        tag: Tag::from(tag),
        to: Version(to),
    };
    completion.run(pop.request())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_generation_replay_pops(
    era: *const Era,
    completion: RawCompletion,
) -> u64 {
    completion.run(Replay(unsafe { shared(era) }).run())
}

#[exported]
pub extern "C-unwind" fn crustacean_log_recover(log: &Log, version: i64) {
    log.recovery_version.set(Some(Version(version)));
}

#[exported]
pub extern "C-unwind" fn crustacean_log_peek_memory(log: &Log) -> i64 {
    log.peek_memory.active()
}

#[exported]
pub extern "C-unwind" fn crustacean_log_stalled_peeks(log: &Log) -> i64 {
    log.peek_memory.waiting() as i64
}

#[exported]
pub extern "C-unwind" fn crustacean_generation_expire_sessions(
    era: &Era,
    completion: RawCompletion,
) -> u64 {
    completion.run(era.sessions.clone().keep_expiring(era.host.clone()))
}

#[exported]
pub extern "C-unwind" fn crustacean_generation_log_sessions(
    era: &Era,
    completion: RawCompletion,
) -> u64 {
    completion.run(era.sessions.clone().keep_logging(era.host.clone()))
}
