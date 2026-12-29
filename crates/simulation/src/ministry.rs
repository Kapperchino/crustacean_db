use std::{ffi::c_void, ptr::NonNull, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    database::Row,
    progress::{Epoch, Span},
    uid::Uid,
};
use crustacean_cluster_controller::{
    amendment::{Amendment, Constitution, watch_configuration},
    announcement::Announcement,
    disturbance::{Lookout, Recovery, relay_disturbances},
    garrison::{Garrison, Posting, recruit_backup_workers},
    incumbents::Stage,
    publication::{Edition, Gazette, publish_logs},
    records::{Connection, Records},
    reign::Tenure,
    relocation::{Chancery, Petitioner, relocate_coordinators},
};
use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_log_cursor::network::LogNetwork;
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{
    backup::{RawEpoch, RawTag},
    database::{FlowDatabase, RawDatabase, RawRow},
    flow::{Outcome, RawCompletion, RawOperation, Text, finished},
    host::FlowHost,
    memory::{Collector, Items, collected, flagged},
};

#[repr(C)]
pub struct RawMinistry {
    opaque: [u8; 0],
}

#[repr(C)]
pub struct RawRecruit {
    opaque: [u8; 0],
}

#[repr(C)]
pub struct RawCharter {
    ministry: *mut RawMinistry,
    id: [u64; 2],
    database: Option<NonNull<RawDatabase>>,
    row_limit: i32,
    preparation: f64,
    protocol: u64,
}

#[repr(C)]
struct RawPosting<'a> {
    id: Uid,
    epoch: u64,
    backup_epoch: u64,
    tag: RawTag,
    total_tags: i32,
    start: i64,
    end: Option<&'a i64>,
}

unsafe extern "C-unwind" {
    fn crustacean_ministry_close(ministry: *mut RawMinistry);
    fn crustacean_ministry_disturbance(ministry: *mut RawMinistry) -> *mut RawOperation;
    fn crustacean_ministry_recovered(ministry: *mut RawMinistry) -> i32;
    fn crustacean_ministry_register(ministry: *mut RawMinistry);
    fn crustacean_ministry_resigning(ministry: *mut RawMinistry) -> i32;
    fn crustacean_ministry_resign(ministry: *mut RawMinistry);
    fn crustacean_ministry_petition(ministry: *mut RawMinistry) -> *mut RawOperation;
    fn crustacean_ministry_admit(ministry: *mut RawMinistry) -> i32;
    fn crustacean_ministry_unfinished_write(ministry: *mut RawMinistry) -> *mut RawOperation;
    fn crustacean_ministry_write_final(ministry: *mut RawMinistry) -> *mut RawOperation;
    fn crustacean_ministry_relocate(ministry: *mut RawMinistry) -> *mut RawOperation;
    fn crustacean_ministry_refuse(ministry: *mut RawMinistry, fault: Outcome);
    fn crustacean_ministry_propose(
        ministry: *mut RawMinistry,
        rows: *const RawRow,
        count: usize,
    ) -> Outcome;
    fn crustacean_ministry_stage(ministry: *mut RawMinistry) -> i32;
    fn crustacean_ministry_amend(ministry: *mut RawMinistry);
    fn crustacean_ministry_workers(ministry: *mut RawMinistry) -> usize;
    fn crustacean_ministry_epoch(ministry: *mut RawMinistry) -> u64;
    fn crustacean_ministry_old_epochs(ministry: *mut RawMinistry, collector: Collector<RawEpoch>);
    fn crustacean_ministry_router_tags(ministry: *mut RawMinistry) -> i32;
    fn crustacean_ministry_backup_start(ministry: *mut RawMinistry) -> Outcome;
    fn crustacean_ministry_post(
        ministry: *mut RawMinistry,
        worker: usize,
        posting: &RawPosting<'_>,
    ) -> *mut RawRecruit;
    fn crustacean_ministry_dismiss(recruit: *mut RawRecruit);
    fn crustacean_ministry_enlist(
        ministry: *mut RawMinistry,
        recruits: *const FlowRecruit,
        count: usize,
    ) -> *mut RawOperation;
    fn crustacean_ministry_edition(ministry: *mut RawMinistry, published: Items<u8>) -> Outcome;
    fn crustacean_ministry_logs(ministry: *mut RawMinistry) -> *mut c_void;
}

#[repr(transparent)]
pub struct FlowRecruit(*mut RawRecruit);

impl Drop for FlowRecruit {
    fn drop(&mut self) {
        unsafe { crustacean_ministry_dismiss(self.0) };
    }
}

struct Premises(*mut RawMinistry);

impl Drop for Premises {
    fn drop(&mut self) {
        unsafe { crustacean_ministry_close(self.0) };
    }
}

#[derive(Clone)]
struct FlowMinistry {
    host: FlowHost,
    premises: Rc<Premises>,
}

impl FlowMinistry {
    fn opened(ministry: *mut RawMinistry, id: [u64; 2]) -> Self {
        Self {
            host: FlowHost { id },
            premises: Rc::new(Premises(ministry)),
        }
    }

    fn raw(&self) -> *mut RawMinistry {
        self.premises.0
    }

    fn progress(&self) -> Recovery {
        let recovered = unsafe { crustacean_ministry_recovered(self.raw()) };
        flagged(recovered, Recovery::Complete, Recovery::Underway)
    }

    fn sign_in(&self) {
        unsafe { crustacean_ministry_register(self.raw()) };
    }

    fn step_down(&self) {
        unsafe { crustacean_ministry_resign(self.raw()) };
    }
}

impl Lookout for FlowMinistry {
    fn disturbance(&self) -> Operation<()> {
        finished(unsafe { crustacean_ministry_disturbance(self.raw()) })
    }

    fn recovery(&self) -> Recovery {
        self.progress()
    }

    fn register(&self) {
        self.sign_in();
    }
}

impl Chancery for FlowMinistry {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn petition(&self) -> Operation<()> {
        finished(unsafe { crustacean_ministry_petition(self.raw()) })
    }

    fn admit(&self) -> Petitioner {
        let subject = unsafe { crustacean_ministry_admit(self.raw()) };
        flagged(subject, Petitioner::Subject, Petitioner::Stranger)
    }

    fn tenure(&self) -> Tenure {
        let resigning = unsafe { crustacean_ministry_resigning(self.raw()) };
        flagged(resigning, Tenure::Resigning, Tenure::Continuing)
    }

    fn resign(&self) {
        self.step_down();
    }

    fn unfinished_write(&self) -> Option<Operation<()>> {
        let write = unsafe { crustacean_ministry_unfinished_write(self.raw()) };
        (!write.is_null()).then(|| finished(write))
    }

    fn recovery(&self) -> Recovery {
        self.progress()
    }

    fn write_final_generation(&self) -> Operation<()> {
        finished(unsafe { crustacean_ministry_write_final(self.raw()) })
    }

    fn relocate(&self) -> Operation<()> {
        finished(unsafe { crustacean_ministry_relocate(self.raw()) })
    }

    fn refuse(&self, fault: Fault) {
        unsafe { crustacean_ministry_refuse(self.raw(), fault.into()) };
    }
}

impl Gazette for FlowMinistry {
    fn edition(&self, published: &Bytes) -> Result<Edition, Fault> {
        let published = Items::from(published.as_ref());
        unsafe { crustacean_ministry_edition(self.raw(), published) }
            .result()
            .map(|known| match known {
                0 => Edition::Foreign,
                _ => Edition::Known,
            })
    }

    fn logs(&self) -> Bytes {
        let logs = Text::received(unsafe { crustacean_ministry_logs(self.raw()) });
        Bytes::from(logs.to_vec())
    }
}

#[derive(Clone)]
struct FlowCouncil {
    ministry: FlowMinistry,
    database: FlowDatabase,
    row_limit: usize,
    preparation: f64,
    protocol: u64,
}

impl FlowCouncil {
    unsafe fn convened(charter: &RawCharter) -> Self {
        let database = charter.database.expect("the council has a database");
        Self {
            ministry: FlowMinistry::opened(charter.ministry, charter.id),
            database: unsafe { FlowDatabase::retained(database) },
            row_limit: charter.row_limit as usize,
            preparation: charter.preparation,
            protocol: charter.protocol,
        }
    }

    fn raw(&self) -> *mut RawMinistry {
        self.ministry.raw()
    }
}

impl Records for FlowCouncil {
    type Host = FlowHost;
    type Database = FlowDatabase;

    fn host(&self) -> &FlowHost {
        &self.ministry.host
    }

    fn database(&self, _connection: Connection) -> FlowDatabase {
        self.database.clone()
    }

    fn unique_id(&self) -> Uid {
        Uid(self.ministry.host.random_identity().0)
    }

    fn protocol(&self) -> u64 {
        self.protocol
    }

    fn row_limit(&self) -> usize {
        self.row_limit
    }
}

impl Constitution for FlowCouncil {
    fn propose(&self, rows: &[Row]) -> Result<Amendment, Fault> {
        let rows: Vec<RawRow> = rows.iter().map(RawRow::from).collect();
        unsafe { crustacean_ministry_propose(self.raw(), rows.as_ptr(), rows.len()) }
            .result()
            .map(|differs| match differs {
                0 => Amendment::Unneeded,
                _ => Amendment::Needed,
            })
    }

    fn stage(&self) -> Stage {
        Stage::from(unsafe { crustacean_ministry_stage(self.raw()) })
    }

    fn resign(&self) {
        self.ministry.step_down();
    }

    fn amend(&self) {
        unsafe { crustacean_ministry_amend(self.raw()) };
    }
}

impl Garrison for FlowCouncil {
    type Recruit = FlowRecruit;

    fn workers(&self) -> usize {
        unsafe { crustacean_ministry_workers(self.raw()) }
    }

    fn preparation(&self) -> f64 {
        self.preparation
    }

    fn epoch(&self) -> Epoch {
        Epoch(unsafe { crustacean_ministry_epoch(self.raw()) })
    }

    fn old_epochs(&self) -> Vec<(Epoch, Span)> {
        collected(|collector| unsafe { crustacean_ministry_old_epochs(self.raw(), collector) })
    }

    fn router_tags(&self) -> i32 {
        unsafe { crustacean_ministry_router_tags(self.raw()) }
    }

    fn start(&self) -> Result<Version, Fault> {
        unsafe { crustacean_ministry_backup_start(self.raw()) }
            .result()
            .map(|version| Version(version as i64))
    }

    fn post(&self, worker: usize, posting: &Posting) -> FlowRecruit {
        let end = posting.end.map(|end| end.0);
        let raw = RawPosting {
            id: posting.id,
            epoch: posting.epoch.0,
            backup_epoch: posting.backup_epoch.0,
            tag: posting.tag.into(),
            total_tags: posting.total_tags,
            start: posting.start.0,
            end: end.as_ref(),
        };
        FlowRecruit(unsafe { crustacean_ministry_post(self.raw(), worker, &raw) })
    }

    fn enlist(&self, recruits: &[FlowRecruit]) -> Operation<()> {
        let (first, count) = (recruits.as_ptr(), recruits.len());
        finished(unsafe { crustacean_ministry_enlist(self.raw(), first, count) })
    }

    fn register(&self) {
        self.ministry.sign_in();
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_relay_disturbances(
    ministry: *mut RawMinistry,
    completion: RawCompletion,
) -> u64 {
    completion.run(relay_disturbances(FlowMinistry::opened(ministry, [0; 2])))
}

#[exported]
pub extern "C-unwind" fn crustacean_relocate_coordinators(
    charter: RawCharter,
    completion: RawCompletion,
) -> u64 {
    let ministry = FlowMinistry::opened(charter.ministry, charter.id);
    completion.run(relocate_coordinators(ministry))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_watch_configuration(
    charter: RawCharter,
    completion: RawCompletion,
) -> u64 {
    completion.run(watch_configuration(unsafe {
        FlowCouncil::convened(&charter)
    }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_recruit_backup_workers(
    charter: RawCharter,
    completion: RawCompletion,
) -> u64 {
    completion.run(recruit_backup_workers(unsafe {
        FlowCouncil::convened(&charter)
    }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_publish_logs(
    charter: RawCharter,
    completion: RawCompletion,
) -> u64 {
    let FlowCouncil {
        ministry, database, ..
    } = unsafe { FlowCouncil::convened(&charter) };
    completion.run(publish_logs(ministry, database))
}

#[exported]
pub extern "C-unwind" fn crustacean_recovery_announcement(code: i32) -> Items<u8> {
    let announcement = Announcement::try_from(code).expect("the kind of announcement is known");
    Items::from(announcement.name().as_bytes())
}
