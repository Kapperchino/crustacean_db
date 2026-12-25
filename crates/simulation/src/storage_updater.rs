use std::ptr::NonNull;

use crustacean_core::{key::KeyRange, version::Version};
use crustacean_exported::exported;
use crustacean_runtime::fault::Fault;
use crustacean_storage_server::{
    feed_change::{FeedKeeper, FeedOrder, Known, Standing, Status},
    feed_copy::Custody,
    updater::{
        Assignment, Contents, Epochs, Keeper, Kind, Method, Mutation, Role, TagOwner, Updater,
    },
};

use crate::{
    flow::Outcome,
    memory::{Items, Span},
};

const SET: u32 = 0;
const CLEAR: u32 = 1;

#[repr(C)]
pub struct RawMutation {
    kind: u32,
    key: Items<u8>,
    value: Items<u8>,
}

impl RawMutation {
    unsafe fn mutation(&self) -> Mutation<'_> {
        Mutation {
            kind: match self.kind {
                SET => Kind::Set,
                CLEAR => Kind::Clear,
                _ => Kind::Other,
            },
            key: unsafe { self.key.as_slice() },
            value: unsafe { self.value.as_slice() },
        }
    }
}

#[repr(C)]
#[derive(Default)]
struct RawAssignment {
    movement: [u64; 2],
    assigned: u32,
    empty: u32,
    physical: u32,
}

impl From<RawAssignment> for Assignment {
    fn from(raw: RawAssignment) -> Self {
        Self {
            custody: match raw.assigned {
                0 => Custody::Leaving,
                _ => Custody::Kept,
            },
            contents: match raw.empty {
                0 => Contents::Fetched,
                _ => Contents::Empty,
            },
            method: match raw.physical {
                0 => Method::Logical,
                _ => Method::Physical,
            },
            movement: raw.movement,
        }
    }
}

impl From<Assignment> for RawAssignment {
    fn from(assignment: Assignment) -> Self {
        Self {
            movement: assignment.movement,
            assigned: u32::from(assignment.custody == Custody::Kept),
            empty: u32::from(assignment.contents == Contents::Empty),
            physical: u32::from(assignment.method == Method::Physical),
        }
    }
}

#[repr(C)]
#[derive(Default)]
struct RawFeedOrder {
    popped: i64,
    status: u32,
}

impl From<RawFeedOrder> for FeedOrder {
    fn from(raw: RawFeedOrder) -> Self {
        Self {
            popped: Some(Version(raw.popped)).filter(|&popped| popped != Version::NONE),
            status: match raw.status {
                0 => Status::Created,
                1 => Status::Stopped,
                _ => Status::Destroyed,
            },
        }
    }
}

#[repr(C)]
struct RawKnown {
    emptied: i64,
    stored: i64,
    stopped: i64,
    removing: u32,
    destroyed: u32,
    present: u32,
}

impl From<RawKnown> for Option<Known> {
    fn from(raw: RawKnown) -> Self {
        (raw.present != 0).then_some(Known {
            emptied: Version(raw.emptied),
            stored: Some(Version(raw.stored)).filter(|&stored| stored != Version::NONE),
            stopped: Version(raw.stopped),
            standing: match (raw.destroyed, raw.removing) {
                (0, 0) => Standing::Present,
                (0, _) => Standing::Removing,
                _ => Standing::Destroyed,
            },
        })
    }
}

#[repr(C)]
struct RawEpochs {
    from: i64,
    to: i64,
    at: i64,
    restored: i64,
}

impl From<Epochs> for RawEpochs {
    fn from(epochs: Epochs) -> Self {
        Self {
            from: epochs.from.0,
            to: epochs.to.0,
            at: epochs.at.0,
            restored: epochs.restored.0,
        }
    }
}

#[repr(C)]
pub struct RawChange {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_updater_feed_order(
        change: *mut RawChange,
        version: i64,
        answer: *mut RawFeedOrder,
    ) -> Outcome;
    fn crustacean_storage_updater_feed(change: *mut RawChange) -> RawKnown;
    fn crustacean_storage_updater_create_feed(change: *mut RawChange, emptied: i64, version: i64);
    fn crustacean_storage_updater_revive_feed(change: *mut RawChange, version: i64);
    fn crustacean_storage_updater_date_feed(change: *mut RawChange, version: i64);
    fn crustacean_storage_updater_pop_feed(change: *mut RawChange, popped: i64);
    fn crustacean_storage_updater_forget_stored_feed(change: *mut RawChange);
    fn crustacean_storage_updater_report_created_feed(change: *mut RawChange, version: i64);
    fn crustacean_storage_updater_stop_feed(change: *mut RawChange, version: i64);
    fn crustacean_storage_updater_destroy_feed(change: *mut RawChange, version: i64);
    fn crustacean_storage_updater_announce_destroyed_feed(change: *mut RawChange);
    fn crustacean_storage_updater_record_feed(change: *mut RawChange, cleared: i64);
    fn crustacean_storage_updater_role(change: *mut RawChange) -> u32;
    fn crustacean_storage_updater_boundaries(change: *mut RawChange) -> Items<u8>;
    fn crustacean_storage_updater_start_version(change: *mut RawChange, version: i64);
    fn crustacean_storage_updater_apply(change: *mut RawChange, version: i64) -> Outcome;
    fn crustacean_storage_updater_report(change: *mut RawChange, version: i64);
    fn crustacean_storage_updater_cache(change: *mut RawChange, range: Span);
    fn crustacean_storage_updater_change_checkpoint(
        change: *mut RawChange,
        version: i64,
    ) -> Outcome;
    fn crustacean_storage_updater_assignment(
        change: *mut RawChange,
        answer: *mut RawAssignment,
    ) -> Outcome;
    fn crustacean_storage_updater_assign(
        change: *mut RawChange,
        range: Span,
        assignment: RawAssignment,
        version: i64,
    ) -> Outcome;
    fn crustacean_storage_updater_report_rollback(
        change: *mut RawChange,
        epochs: RawEpochs,
    ) -> Outcome;
    fn crustacean_storage_updater_report_skipped_rollback(
        change: *mut RawChange,
        epochs: RawEpochs,
    );
    fn crustacean_storage_updater_end_epoch(change: *mut RawChange, epochs: RawEpochs);
    fn crustacean_storage_updater_report_kill(change: *mut RawChange);
    fn crustacean_storage_updater_tag_owner(change: *mut RawChange) -> u32;
    fn crustacean_storage_updater_report_lost_tag(change: *mut RawChange);
    fn crustacean_storage_updater_reboot_after(change: *mut RawChange, version: i64);
    fn crustacean_storage_updater_change_locality(change: *mut RawChange);
    fn crustacean_storage_updater_insert_tenant(change: *mut RawChange, version: i64) -> Outcome;
    fn crustacean_storage_updater_clear_tenants(change: *mut RawChange, version: i64) -> Outcome;
    fn crustacean_storage_updater_expect_itself(change: *mut RawChange) -> Outcome;
    fn crustacean_storage_updater_join_partner(change: *mut RawChange) -> Outcome;
    fn crustacean_storage_updater_leave_partner(change: *mut RawChange);
    fn crustacean_storage_updater_start_quarantine(change: *mut RawChange);
    fn crustacean_storage_updater_report_quarantine_end(change: *mut RawChange);
    fn crustacean_storage_updater_construct_data(change: *mut RawChange) -> Outcome;
}

struct FlowKeeper {
    change: NonNull<RawChange>,
}

impl FlowKeeper {
    fn raw(&self) -> *mut RawChange {
        self.change.as_ptr()
    }
}

impl FeedKeeper for FlowKeeper {
    fn feed_order(&self, version: Version) -> Result<FeedOrder, Fault> {
        let mut raw = RawFeedOrder::default();
        unsafe { crustacean_storage_updater_feed_order(self.raw(), version.0, &mut raw) }
            .finished()
            .map(|()| raw.into())
    }

    fn feed(&self) -> Option<Known> {
        unsafe { crustacean_storage_updater_feed(self.raw()) }.into()
    }

    fn create_feed(&self, emptied: Version, version: Version) {
        unsafe { crustacean_storage_updater_create_feed(self.raw(), emptied.0, version.0) };
    }

    fn revive_feed(&self, version: Version) {
        unsafe { crustacean_storage_updater_revive_feed(self.raw(), version.0) };
    }

    fn date_feed(&self, version: Version) {
        unsafe { crustacean_storage_updater_date_feed(self.raw(), version.0) };
    }

    fn pop_feed(&self, popped: Version) {
        unsafe { crustacean_storage_updater_pop_feed(self.raw(), popped.0) };
    }

    fn forget_stored_feed(&self) {
        unsafe { crustacean_storage_updater_forget_stored_feed(self.raw()) };
    }

    fn report_created_feed(&self, version: Version) {
        unsafe { crustacean_storage_updater_report_created_feed(self.raw(), version.0) };
    }

    fn stop_feed(&self, version: Version) {
        unsafe { crustacean_storage_updater_stop_feed(self.raw(), version.0) };
    }

    fn destroy_feed(&self, version: Version) {
        unsafe { crustacean_storage_updater_destroy_feed(self.raw(), version.0) };
    }

    fn announce_destroyed_feed(&self) {
        unsafe { crustacean_storage_updater_announce_destroyed_feed(self.raw()) };
    }

    fn record_feed(&self, cleared: Option<Version>) {
        unsafe {
            crustacean_storage_updater_record_feed(self.raw(), cleared.unwrap_or(Version::NONE).0)
        };
    }
}

impl Keeper for FlowKeeper {
    fn role(&self) -> Role {
        match unsafe { crustacean_storage_updater_role(self.raw()) } {
            0 => Role::Serving,
            1 => Role::Testing,
            _ => Role::Quarantined,
        }
    }

    fn boundaries(&self) -> &[u8] {
        unsafe { crustacean_storage_updater_boundaries(self.raw()).detached() }
    }

    fn start_version(&self, version: Version) {
        unsafe { crustacean_storage_updater_start_version(self.raw(), version.0) };
    }

    fn apply(&self, version: Version) -> Result<(), Fault> {
        unsafe { crustacean_storage_updater_apply(self.raw(), version.0) }.finished()
    }

    fn report(&self, version: Version) {
        unsafe { crustacean_storage_updater_report(self.raw(), version.0) };
    }

    fn cache(&self, range: &KeyRange) {
        unsafe { crustacean_storage_updater_cache(self.raw(), range.into()) };
    }

    fn change_checkpoint(&self, version: Version) -> Result<(), Fault> {
        unsafe { crustacean_storage_updater_change_checkpoint(self.raw(), version.0) }.finished()
    }

    fn assignment(&self) -> Result<Assignment, Fault> {
        let mut raw = RawAssignment::default();
        unsafe { crustacean_storage_updater_assignment(self.raw(), &mut raw) }
            .finished()
            .map(|()| raw.into())
    }

    fn assign(
        &self,
        range: &KeyRange,
        assignment: &Assignment,
        version: Version,
    ) -> Result<(), Fault> {
        unsafe {
            crustacean_storage_updater_assign(
                self.raw(),
                range.into(),
                (*assignment).into(),
                version.0,
            )
        }
        .finished()
    }

    fn report_rollback(&self, epochs: &Epochs) -> Result<(), Fault> {
        unsafe { crustacean_storage_updater_report_rollback(self.raw(), (*epochs).into()) }
            .finished()
    }

    fn report_skipped_rollback(&self, epochs: &Epochs) {
        unsafe { crustacean_storage_updater_report_skipped_rollback(self.raw(), (*epochs).into()) };
    }

    fn end_epoch(&self, epochs: &Epochs) {
        unsafe { crustacean_storage_updater_end_epoch(self.raw(), (*epochs).into()) };
    }

    fn report_kill(&self) {
        unsafe { crustacean_storage_updater_report_kill(self.raw()) };
    }

    fn tag_owner(&self) -> TagOwner {
        match unsafe { crustacean_storage_updater_tag_owner(self.raw()) } {
            0 => TagOwner::Itself,
            1 => TagOwner::Partner,
            _ => TagOwner::Stranger,
        }
    }

    fn report_lost_tag(&self) {
        unsafe { crustacean_storage_updater_report_lost_tag(self.raw()) };
    }

    fn reboot_after(&self, version: Version) {
        unsafe { crustacean_storage_updater_reboot_after(self.raw(), version.0) };
    }

    fn change_locality(&self) {
        unsafe { crustacean_storage_updater_change_locality(self.raw()) };
    }

    fn insert_tenant(&self, version: Version) -> Result<(), Fault> {
        unsafe { crustacean_storage_updater_insert_tenant(self.raw(), version.0) }.finished()
    }

    fn clear_tenants(&self, version: Version) -> Result<(), Fault> {
        unsafe { crustacean_storage_updater_clear_tenants(self.raw(), version.0) }.finished()
    }

    fn expect_itself(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_updater_expect_itself(self.raw()) }.finished()
    }

    fn join_partner(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_updater_join_partner(self.raw()) }.finished()
    }

    fn leave_partner(&self) {
        unsafe { crustacean_storage_updater_leave_partner(self.raw()) };
    }

    fn start_quarantine(&self) {
        unsafe { crustacean_storage_updater_start_quarantine(self.raw()) };
    }

    fn report_quarantine_end(&self) {
        unsafe { crustacean_storage_updater_report_quarantine_end(self.raw()) };
    }

    fn construct_data(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_updater_construct_data(self.raw()) }.finished()
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_storage_updater_open(from: i64, restored: i64) -> *mut Updater {
    Box::into_raw(Box::new(Updater::new(Version(from), Version(restored))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_updater_close(updater: *mut Updater) {
    drop(unsafe { Box::from_raw(updater) });
}

#[exported]
pub extern "C-unwind" fn crustacean_storage_updater_version(updater: &Updater) -> i64 {
    updater.version().0
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_updater_change(
    updater: &mut Updater,
    change: NonNull<RawChange>,
    mutation: RawMutation,
    version: i64,
) -> Outcome {
    let mutation = unsafe { mutation.mutation() };
    updater
        .apply(&FlowKeeper { change }, &mutation, Version(version))
        .into()
}
