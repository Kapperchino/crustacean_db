use std::{ffi::c_void, ptr::NonNull};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_exported::exported;
use crustacean_runtime::fault::Fault;
use crustacean_storage_server::{
    feed_copy::Custody,
    shard_assignment::{
        Agreement, Availability, Cause, Complaint, Difference, Fetching, Holding, Parcel,
        PhysicalShards, Reassignment, Shards, Stretch, Territory, reassign, reassign_physical,
    },
};

use crate::{flow::Outcome, memory::Span};

fn holding(raw: u32) -> Holding {
    match raw {
        0 => Holding::Unassigned,
        1 => Holding::Arriving,
        2 => Holding::MovingIn,
        _ => Holding::Readable,
    }
}

fn range(span: &Span) -> Result<KeyRange, Fault> {
    let (begin, end) = unsafe { span.as_slices() };
    KeyRange::new(Bytes::copy_from_slice(begin), Bytes::copy_from_slice(end))
        .map_err(Fault::genuine)
}

#[repr(C)]
pub struct RawReassignment {
    assigned: u32,
    cause: u32,
    version: i64,
    founded: i64,
}

impl From<RawReassignment> for Reassignment {
    fn from(raw: RawReassignment) -> Self {
        Self {
            custody: match raw.assigned {
                0 => Custody::Leaving,
                _ => Custody::Kept,
            },
            cause: match raw.cause {
                0 => Cause::Update,
                1 => Cause::Restore,
                2 => Cause::Empty,
                _ => Cause::FallBack,
            },
            version: Version(raw.version),
            founded: Version(raw.founded),
        }
    }
}

#[repr(C)]
struct RawStretch {
    range: Span,
    newest: i64,
}

impl TryFrom<RawStretch> for Stretch {
    type Error = Fault;

    fn try_from(raw: RawStretch) -> Result<Self, Fault> {
        Ok(Self {
            range: range(&raw.range)?,
            newest: Version(raw.newest),
        })
    }
}

#[repr(C)]
struct RawParcel {
    range: Span,
    holding: u32,
}

impl TryFrom<RawParcel> for Parcel {
    type Error = Fault;

    fn try_from(raw: RawParcel) -> Result<Self, Fault> {
        Ok(Self {
            range: range(&raw.range)?,
            holding: holding(raw.holding),
        })
    }
}

unsafe extern "C-unwind" fn receive_stretch(context: *mut c_void, raw: RawStretch) {
    let found = unsafe { &mut *context.cast::<Vec<Result<Stretch, Fault>>>() };
    found.push(raw.try_into());
}

unsafe extern "C-unwind" fn receive_parcel(context: *mut c_void, raw: RawParcel) {
    let found = unsafe { &mut *context.cast::<Vec<Result<Parcel, Fault>>>() };
    found.push(raw.try_into());
}

#[repr(C)]
pub struct RawTerritory {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_territory_validate(territory: *mut RawTerritory) -> Outcome;
    fn crustacean_storage_territory_count(territory: *mut RawTerritory);
    fn crustacean_storage_territory_pieces(territory: *mut RawTerritory) -> usize;
    fn crustacean_storage_territory_piece(territory: *mut RawTerritory, index: usize) -> u32;
    fn crustacean_storage_territory_check_removal(
        territory: *mut RawTerritory,
        range: Span,
    ) -> Outcome;
    fn crustacean_storage_territory_offer(territory: *mut RawTerritory, range: Span, newest: i64);
    fn crustacean_storage_territory_deny_metrics(territory: *mut RawTerritory);
    fn crustacean_storage_territory_merge(territory: *mut RawTerritory) -> Outcome;
    fn crustacean_storage_territory_release(territory: *mut RawTerritory);
    fn crustacean_storage_territory_remove(territory: *mut RawTerritory, range: Span) -> Outcome;
    fn crustacean_storage_territory_mark(
        territory: *mut RawTerritory,
        range: Span,
        availability: u32,
    ) -> Outcome;
    fn crustacean_storage_territory_clear(territory: *mut RawTerritory, range: Span) -> Outcome;
    fn crustacean_storage_territory_feeds(territory: *mut RawTerritory) -> usize;
    fn crustacean_storage_territory_feed_custody(territory: *mut RawTerritory, feed: usize) -> u32;
    fn crustacean_storage_territory_remove_feed(territory: *mut RawTerritory, feed: usize);
    fn crustacean_storage_territory_move_feed(territory: *mut RawTerritory, feed: usize);
    fn crustacean_storage_territory_tracked_from(territory: *mut RawTerritory) -> i64;
    fn crustacean_storage_territory_remember(territory: *mut RawTerritory);
    fn crustacean_storage_territory_forget_history(territory: *mut RawTerritory);
    fn crustacean_storage_territory_difference(territory: *mut RawTerritory) -> u32;
    fn crustacean_storage_territory_check_piece(
        territory: *mut RawTerritory,
        index: usize,
    ) -> Outcome;
    fn crustacean_storage_territory_split(
        territory: *mut RawTerritory,
        index: usize,
        holding: u32,
    ) -> Outcome;
    fn crustacean_storage_territory_stretches(
        territory: *mut RawTerritory,
        context: *mut c_void,
        receive: unsafe extern "C-unwind" fn(*mut c_void, RawStretch),
    ) -> Outcome;
    fn crustacean_storage_territory_place(
        territory: *mut RawTerritory,
        range: Span,
        holding: u32,
    ) -> Outcome;
    fn crustacean_storage_territory_fetching(territory: *mut RawTerritory, range: Span) -> u32;
    fn crustacean_storage_territory_trigger_watches(territory: *mut RawTerritory, range: Span);
    fn crustacean_storage_territory_report_empty(territory: *mut RawTerritory, range: Span);
    fn crustacean_storage_territory_report_founding(territory: *mut RawTerritory, range: Span);
    fn crustacean_storage_territory_report_change(territory: *mut RawTerritory);
    fn crustacean_storage_territory_check_version(territory: *mut RawTerritory) -> Outcome;
    fn crustacean_storage_territory_report_piece(territory: *mut RawTerritory, index: usize);
    fn crustacean_storage_territory_piece_extent(territory: *mut RawTerritory, index: usize)
    -> u32;
    fn crustacean_storage_territory_complain(
        territory: *mut RawTerritory,
        index: usize,
        complaint: u32,
    );
    fn crustacean_storage_territory_cancel_piece(territory: *mut RawTerritory, index: usize);
    fn crustacean_storage_territory_resize(
        territory: *mut RawTerritory,
        index: usize,
        holding: u32,
    ) -> Outcome;
    fn crustacean_storage_territory_parcels(
        territory: *mut RawTerritory,
        context: *mut c_void,
        receive: unsafe extern "C-unwind" fn(*mut c_void, RawParcel),
    ) -> Outcome;
    fn crustacean_storage_territory_report_parcel(
        territory: *mut RawTerritory,
        range: Span,
    ) -> Outcome;
    fn crustacean_storage_territory_empty(territory: *mut RawTerritory, range: Span);
    fn crustacean_storage_territory_cancel_move(territory: *mut RawTerritory, range: Span);
    fn crustacean_storage_territory_unassign(territory: *mut RawTerritory, range: Span);
    fn crustacean_storage_territory_found(territory: *mut RawTerritory, range: Span) -> Outcome;
    fn crustacean_storage_territory_acquire(territory: *mut RawTerritory, range: Span) -> Outcome;
    fn crustacean_storage_territory_agreement(territory: *mut RawTerritory, range: Span) -> u32;
    fn crustacean_storage_territory_conflict(territory: *mut RawTerritory, range: Span) -> Outcome;
    fn crustacean_storage_territory_report_agreement(territory: *mut RawTerritory, range: Span);
    fn crustacean_storage_territory_fall_back(territory: *mut RawTerritory, range: Span);
    fn crustacean_storage_territory_keep(territory: *mut RawTerritory, range: Span);
    fn crustacean_storage_territory_place_all(territory: *mut RawTerritory) -> Outcome;
}

struct FlowTerritory {
    territory: NonNull<RawTerritory>,
}

impl FlowTerritory {
    fn raw(&self) -> *mut RawTerritory {
        self.territory.as_ptr()
    }
}

impl Territory for FlowTerritory {
    fn validate(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_territory_validate(self.raw()) }.finished()
    }

    fn count(&self) {
        unsafe { crustacean_storage_territory_count(self.raw()) };
    }

    fn pieces(&self) -> usize {
        unsafe { crustacean_storage_territory_pieces(self.raw()) }
    }

    fn piece(&self, index: usize) -> Option<Holding> {
        unsafe { crustacean_storage_territory_piece(self.raw(), index) }
            .checked_sub(1)
            .map(holding)
    }

    fn check_removal(&self, range: &KeyRange) -> Result<(), Fault> {
        unsafe { crustacean_storage_territory_check_removal(self.raw(), range.into()) }.finished()
    }

    fn offer(&self, range: &KeyRange, newest: Version) {
        unsafe { crustacean_storage_territory_offer(self.raw(), range.into(), newest.0) };
    }

    fn deny_metrics(&self) {
        unsafe { crustacean_storage_territory_deny_metrics(self.raw()) };
    }

    fn merge(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_territory_merge(self.raw()) }.finished()
    }

    fn release(&self) {
        unsafe { crustacean_storage_territory_release(self.raw()) };
    }

    fn remove(&self, range: &KeyRange) -> Result<(), Fault> {
        unsafe { crustacean_storage_territory_remove(self.raw(), range.into()) }.finished()
    }

    fn mark(&self, range: &KeyRange, availability: Availability) -> Result<(), Fault> {
        unsafe {
            crustacean_storage_territory_mark(
                self.raw(),
                range.into(),
                u32::from(availability == Availability::Present),
            )
        }
        .finished()
    }

    fn clear(&self, range: &KeyRange) -> Result<(), Fault> {
        unsafe { crustacean_storage_territory_clear(self.raw(), range.into()) }.finished()
    }

    fn feeds(&self) -> usize {
        unsafe { crustacean_storage_territory_feeds(self.raw()) }
    }

    fn feed_custody(&self, feed: usize) -> Custody {
        match unsafe { crustacean_storage_territory_feed_custody(self.raw(), feed) } {
            0 => Custody::Kept,
            _ => Custody::Leaving,
        }
    }

    fn remove_feed(&self, feed: usize) {
        unsafe { crustacean_storage_territory_remove_feed(self.raw(), feed) };
    }

    fn move_feed(&self, feed: usize) {
        unsafe { crustacean_storage_territory_move_feed(self.raw(), feed) };
    }

    fn tracked_from(&self) -> Option<Version> {
        Some(Version(unsafe {
            crustacean_storage_territory_tracked_from(self.raw())
        }))
        .filter(|&version| version != Version::NONE)
    }

    fn remember(&self) {
        unsafe { crustacean_storage_territory_remember(self.raw()) };
    }

    fn forget_history(&self) {
        unsafe { crustacean_storage_territory_forget_history(self.raw()) };
    }
}

impl Shards for FlowTerritory {
    fn difference(&self) -> Difference {
        match unsafe { crustacean_storage_territory_difference(self.raw()) } {
            0 => Difference::Same,
            _ => Difference::Different,
        }
    }

    fn check_piece(&self, index: usize) -> Result<(), Fault> {
        unsafe { crustacean_storage_territory_check_piece(self.raw(), index) }.finished()
    }

    fn split(&self, index: usize, holding: Holding) -> Result<(), Fault> {
        unsafe { crustacean_storage_territory_split(self.raw(), index, holding as u32) }.finished()
    }

    fn stretches(&self) -> Result<Vec<Stretch>, Fault> {
        let mut found = Vec::new();
        unsafe {
            crustacean_storage_territory_stretches(
                self.raw(),
                (&raw mut found).cast(),
                receive_stretch,
            )
        }
        .finished()?;
        found.into_iter().collect()
    }

    fn place(&self, range: &KeyRange, holding: Holding) -> Result<(), Fault> {
        unsafe { crustacean_storage_territory_place(self.raw(), range.into(), holding as u32) }
            .finished()
    }

    fn fetching(&self, range: &KeyRange) -> Fetching {
        match unsafe { crustacean_storage_territory_fetching(self.raw(), range.into()) } {
            0 => Fetching::Underway,
            _ => Fetching::Missing,
        }
    }

    fn trigger_watches(&self, range: &KeyRange) {
        unsafe { crustacean_storage_territory_trigger_watches(self.raw(), range.into()) };
    }

    fn report_empty(&self, range: &KeyRange) {
        unsafe { crustacean_storage_territory_report_empty(self.raw(), range.into()) };
    }

    fn report_founding(&self, range: &KeyRange) {
        unsafe { crustacean_storage_territory_report_founding(self.raw(), range.into()) };
    }
}

impl PhysicalShards for FlowTerritory {
    fn report_change(&self) {
        unsafe { crustacean_storage_territory_report_change(self.raw()) };
    }

    fn check_version(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_territory_check_version(self.raw()) }.finished()
    }

    fn report_piece(&self, index: usize) {
        unsafe { crustacean_storage_territory_report_piece(self.raw(), index) };
    }

    fn piece_extent(&self, index: usize) -> Difference {
        match unsafe { crustacean_storage_territory_piece_extent(self.raw(), index) } {
            0 => Difference::Same,
            _ => Difference::Different,
        }
    }

    fn complain(&self, index: usize, complaint: Complaint) {
        unsafe { crustacean_storage_territory_complain(self.raw(), index, complaint as u32) };
    }

    fn cancel_piece(&self, index: usize) {
        unsafe { crustacean_storage_territory_cancel_piece(self.raw(), index) };
    }

    fn resize(&self, index: usize, holding: Holding) -> Result<(), Fault> {
        unsafe { crustacean_storage_territory_resize(self.raw(), index, holding as u32) }.finished()
    }

    fn parcels(&self) -> Result<Vec<Parcel>, Fault> {
        let mut found = Vec::new();
        unsafe {
            crustacean_storage_territory_parcels(
                self.raw(),
                (&raw mut found).cast(),
                receive_parcel,
            )
        }
        .finished()?;
        found.into_iter().collect()
    }

    fn report_parcel(&self, range: &KeyRange) -> Result<(), Fault> {
        unsafe { crustacean_storage_territory_report_parcel(self.raw(), range.into()) }.finished()
    }

    fn empty(&self, range: &KeyRange) {
        unsafe { crustacean_storage_territory_empty(self.raw(), range.into()) };
    }

    fn cancel_move(&self, range: &KeyRange) {
        unsafe { crustacean_storage_territory_cancel_move(self.raw(), range.into()) };
    }

    fn unassign(&self, range: &KeyRange) {
        unsafe { crustacean_storage_territory_unassign(self.raw(), range.into()) };
    }

    fn found(&self, range: &KeyRange) -> Result<(), Fault> {
        unsafe { crustacean_storage_territory_found(self.raw(), range.into()) }.finished()
    }

    fn acquire(&self, range: &KeyRange) -> Result<(), Fault> {
        unsafe { crustacean_storage_territory_acquire(self.raw(), range.into()) }.finished()
    }

    fn agreement(&self, range: &KeyRange) -> Agreement {
        match unsafe { crustacean_storage_territory_agreement(self.raw(), range.into()) } {
            0 => Agreement::SameTarget,
            _ => Agreement::Conflicting,
        }
    }

    fn conflict(&self, range: &KeyRange) -> Result<(), Fault> {
        unsafe { crustacean_storage_territory_conflict(self.raw(), range.into()) }.finished()
    }

    fn report_agreement(&self, range: &KeyRange) {
        unsafe { crustacean_storage_territory_report_agreement(self.raw(), range.into()) };
    }

    fn fall_back(&self, range: &KeyRange) {
        unsafe { crustacean_storage_territory_fall_back(self.raw(), range.into()) };
    }

    fn keep(&self, range: &KeyRange) {
        unsafe { crustacean_storage_territory_keep(self.raw(), range.into()) };
    }

    fn place_all(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_territory_place_all(self.raw()) }.finished()
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_territory_reassign(
    territory: NonNull<RawTerritory>,
    change: RawReassignment,
) -> Outcome {
    reassign(&FlowTerritory { territory }, &change.into()).into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_territory_reassign_physical(
    territory: NonNull<RawTerritory>,
    change: RawReassignment,
) -> Outcome {
    reassign_physical(&FlowTerritory { territory }, &change.into()).into()
}
