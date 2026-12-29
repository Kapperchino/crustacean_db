use std::{
    cell::RefCell,
    ffi::c_void,
    ptr::{NonNull, null},
    rc::Rc,
};

use crustacean_core::{chained::ChainedMap, key::KeyRange, version::Version};
use crustacean_exported::exported;
use crustacean_runtime::fault::Fault;
use crustacean_storage_server::{
    estate::{Deed, Kinship, Layout, Survey, Tenancy},
    feed_copy::Custody,
    moving_in::{MoveId, Registrar, cancel},
    shard_assignment::{
        Agreement, Availability, Cause, Complaint, Difference, Fetching, Holding, Parcel,
        PhysicalShards, Reassignment, Shards, Stretch, Territory, reassign, reassign_physical,
    },
};

use crate::{
    flow::Outcome,
    memory::{Span, flagged},
    storage_acquisition::arrive,
    storage_estate::{FlowArrival, FlowEstate, FlowShard, RawShard, layout, range},
    storage_moves::{FlowMover, obtain},
    storage_surveyor::FlowSurveyor,
};

#[repr(C)]
pub struct RawReassignment {
    assigned: u32,
    cause: u32,
    version: i64,
    founded: i64,
}

#[repr(C)]
pub struct RawTerrain {
    range: Span,
    movement: [u64; 2],
    is_physical: i32,
    moves: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Means {
    Fetching,
    Moving,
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

unsafe extern "C-unwind" fn receive_stretch(context: *mut c_void, raw: RawStretch) {
    let found = unsafe { &mut *context.cast::<Vec<Result<Stretch, Fault>>>() };
    found.push(raw.try_into());
}

#[repr(C)]
pub struct RawTerritory {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_territory_report_difference(territory: *mut RawTerritory, range: Span);
    fn crustacean_storage_territory_report_piece(territory: *mut RawTerritory, shard: RawShard);
    fn crustacean_storage_territory_complain_extent(territory: *mut RawTerritory, range: Span);
    fn crustacean_storage_territory_complain(
        territory: *mut RawTerritory,
        shard: RawShard,
        complaint: u32,
    );
    fn crustacean_storage_territory_resize(
        territory: *mut RawTerritory,
        shard: RawShard,
        range: Span,
        holding: u32,
    ) -> Outcome;
    fn crustacean_storage_territory_validate(territory: *mut RawTerritory) -> Outcome;
    fn crustacean_storage_territory_count(territory: *mut RawTerritory);
    fn crustacean_storage_territory_check_removal(
        territory: *mut RawTerritory,
        range: Span,
    ) -> Outcome;
    fn crustacean_storage_territory_offer(territory: *mut RawTerritory, range: Span, newest: i64);
    fn crustacean_storage_territory_deny_metrics(territory: *mut RawTerritory);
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
    fn crustacean_storage_territory_stretches(
        territory: *mut RawTerritory,
        context: *mut c_void,
        receive: unsafe extern "C-unwind" fn(*mut c_void, RawStretch),
    ) -> Outcome;
    fn crustacean_storage_territory_trigger_watches(territory: *mut RawTerritory, range: Span);
    fn crustacean_storage_territory_report_empty(territory: *mut RawTerritory, range: Span);
    fn crustacean_storage_territory_report_founding(territory: *mut RawTerritory, range: Span);
    fn crustacean_storage_territory_report_change(territory: *mut RawTerritory);
    fn crustacean_storage_territory_check_version(territory: *mut RawTerritory) -> Outcome;
    fn crustacean_storage_territory_report_parcel(
        territory: *mut RawTerritory,
        range: Span,
    ) -> Outcome;
    fn crustacean_storage_territory_empty(territory: *mut RawTerritory, range: Span);
    fn crustacean_storage_territory_unassign(territory: *mut RawTerritory, range: Span);
    fn crustacean_storage_territory_found(territory: *mut RawTerritory, range: Span) -> Outcome;
    fn crustacean_storage_territory_acquire(
        territory: *mut RawTerritory,
        range: Span,
        moved_by: *const [u64; 2],
    ) -> Outcome;
    fn crustacean_storage_territory_conflict(territory: *mut RawTerritory, range: Span) -> Outcome;
    fn crustacean_storage_territory_report_agreement(territory: *mut RawTerritory, range: Span);
    fn crustacean_storage_territory_fall_back(territory: *mut RawTerritory, range: Span);
    fn crustacean_storage_territory_keep(territory: *mut RawTerritory, range: Span);
    fn crustacean_storage_territory_place_all(territory: *mut RawTerritory) -> Outcome;
}

struct FlowTerritory {
    territory: NonNull<RawTerritory>,
    surveyor: FlowSurveyor,
    range: KeyRange,
    custody: Custody,
    layout: Layout,
    kinship: Kinship,
    movement: [u64; 2],
    change: Version,
    means: Means,
    moved: RefCell<ChainedMap<MoveId, FlowMover>>,
    survey: RefCell<Option<Survey<FlowArrival, FlowMover>>>,
}

impl FlowTerritory {
    fn new(
        territory: NonNull<RawTerritory>,
        surveyor: FlowSurveyor,
        terrain: &RawTerrain,
        change: &Reassignment,
        kinship: Kinship,
    ) -> Result<Self, Fault> {
        Ok(Self {
            territory,
            surveyor,
            range: range(&terrain.range)?,
            custody: change.custody,
            layout: layout(terrain.is_physical),
            kinship,
            movement: terrain.movement,
            change: change.version.next(),
            means: flagged(terrain.moves, Means::Moving, Means::Fetching),
            moved: RefCell::default(),
            survey: RefCell::default(),
        })
    }

    fn raw(&self) -> *mut RawTerritory {
        self.territory.as_ptr()
    }

    fn estate(&self) -> &FlowEstate {
        self.surveyor.estate()
    }

    fn note_moved(&self, mover: &FlowMover) {
        let mut moved = self.moved.borrow_mut();
        moved.insert(mover.moving().id(), mover.clone());
    }

    fn piece_range(&self, index: usize) -> Option<KeyRange> {
        let survey = self.survey.borrow();
        let piece = survey.as_ref()?.pieces.get(index)?;
        Some(piece.range.clone())
    }

    fn piece_shard(&self, index: usize) -> Option<Rc<FlowShard>> {
        let survey = self.survey.borrow();
        survey.as_ref()?.pieces.get(index)?.shard.clone()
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
        let survey = self.estate().survey(&self.range);
        let count = survey.pieces.len();
        self.survey.replace(Some(survey));
        count
    }

    fn piece(&self, index: usize) -> Option<Holding> {
        self.piece_shard(index).map(|shard| shard.holding())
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
        let survey = self.survey.borrow();
        let affected = survey.as_ref().and_then(Survey::extent);
        let affected = affected.ok_or_else(|| Fault::violated("a reassignment has pieces"))?;
        drop(survey);
        self.estate().merge(self.layout, self.kinship, &affected)
    }

    fn release(&self) {
        let survey = self.survey.take();
        drop(survey);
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
        let lots = self.estate().within(&self.range);
        let mut different = lots
            .iter()
            .filter(|lot| lot.shard.is_assigned() != (self.custody == Custody::Kept));
        match different.next() {
            None => Difference::Same,
            Some(lot) => {
                unsafe {
                    crustacean_storage_territory_report_difference(self.raw(), (&lot.range).into())
                };
                Difference::Different
            }
        }
    }

    fn check_piece(&self, index: usize) -> Result<(), Fault> {
        match self.piece_extent(index) {
            Difference::Same => Ok(()),
            Difference::Different => Err(Fault::violated("only the reassigned range is replaced")),
        }
    }

    fn split(&self, index: usize, holding: Holding) -> Result<(), Fault> {
        match holding {
            Holding::MovingIn => Err(Fault::violated("a shard moving in is not split")),
            _ => self
                .piece_range(index)
                .ok_or_else(|| Fault::violated("a split piece was surveyed"))
                .and_then(|range| self.place(&range, holding)),
        }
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
        let tenancy = match holding {
            Holding::Unassigned => Tenancy::Unassigned,
            Holding::Arriving => Tenancy::Arriving(arrive(self.surveyor, range.clone())),
            Holding::MovingIn | Holding::Readable => Tenancy::Readable,
        };
        self.estate()
            .place(self.layout, range.clone(), tenancy, Deed::default())
    }

    fn fetching(&self, range: &KeyRange) -> Fetching {
        let lot = self.estate().at(range.begin());
        match lot.is_some_and(|lot| lot.shard.is_assigned() && lot.shard.range == *range) {
            true => Fetching::Underway,
            false => Fetching::Missing,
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
        if let Some(shard) = self.piece_shard(index) {
            unsafe {
                crustacean_storage_territory_report_piece(
                    self.raw(),
                    RawShard::on(&shard.range, &shard),
                )
            };
        }
    }

    fn piece_extent(&self, index: usize) -> Difference {
        match self
            .piece_range(index)
            .is_some_and(|range| range == self.range)
        {
            true => Difference::Same,
            false => Difference::Different,
        }
    }

    fn complain(&self, index: usize, complaint: Complaint) {
        match (self.piece_shard(index), self.piece_range(index)) {
            (Some(shard), _) => unsafe {
                crustacean_storage_territory_complain(
                    self.raw(),
                    RawShard::on(&shard.range, &shard),
                    complaint as u32,
                )
            },
            (None, Some(range)) => unsafe {
                crustacean_storage_territory_complain_extent(self.raw(), (&range).into())
            },
            (None, None) => {}
        }
    }

    fn cancel_piece(&self, index: usize) {
        let piece = self.piece_shard(index);
        if let Some(Tenancy::MovingIn(mover)) = piece.as_ref().map(|shard| &shard.tenancy) {
            cancel(&self.surveyor, mover.moving());
            self.note_moved(mover);
        }
    }

    fn resize(&self, index: usize, holding: Holding) -> Result<(), Fault> {
        let piece = self.piece_shard(index).zip(self.piece_range(index));
        let (shard, range) = piece.ok_or_else(|| Fault::violated("a resized piece has a shard"))?;
        unsafe {
            crustacean_storage_territory_resize(
                self.raw(),
                RawShard::on(&shard.range, &shard),
                (&range).into(),
                holding as u32,
            )
        }
        .finished()
    }

    fn parcels(&self) -> Result<Vec<Parcel>, Fault> {
        let lots = self.estate().within(&self.range);
        let parcels = lots.iter().map(|lot| Parcel {
            range: self.range.since(lot.range.begin()).until(lot.range.end()),
            holding: lot.shard.holding(),
        });
        Ok(parcels.collect())
    }

    fn report_parcel(&self, range: &KeyRange) -> Result<(), Fault> {
        unsafe { crustacean_storage_territory_report_parcel(self.raw(), range.into()) }.finished()
    }

    fn empty(&self, range: &KeyRange) {
        unsafe { crustacean_storage_territory_empty(self.raw(), range.into()) };
    }

    fn cancel_move(&self, range: &KeyRange) {
        let lot = self.estate().at(range.begin());
        if let Some(Tenancy::MovingIn(mover)) = lot.as_ref().map(|lot| &lot.shard.tenancy) {
            cancel(&self.surveyor, mover.moving());
        }
    }

    fn unassign(&self, range: &KeyRange) {
        unsafe { crustacean_storage_territory_unassign(self.raw(), range.into()) };
    }

    fn found(&self, range: &KeyRange) -> Result<(), Fault> {
        unsafe { crustacean_storage_territory_found(self.raw(), range.into()) }.finished()
    }

    fn acquire(&self, range: &KeyRange) -> Result<(), Fault> {
        let mover = match self.means {
            Means::Fetching => None,
            Means::Moving => {
                let mover = obtain(self.surveyor, self.movement, self.change)?;
                mover.moving().admit(range)?;
                self.note_moved(&mover);
                Some(mover.moving().id().0)
            }
        };
        let moved_by = mover.as_ref().map_or(null(), |id| &raw const *id);
        unsafe { crustacean_storage_territory_acquire(self.raw(), range.into(), moved_by) }
            .finished()
    }

    fn agreement(&self, range: &KeyRange) -> Agreement {
        let lot = self.estate().at(range.begin());
        match lot.is_some_and(|lot| lot.shard.deed.desired == self.movement[0]) {
            true => Agreement::SameTarget,
            false => Agreement::Conflicting,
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
        unsafe { crustacean_storage_territory_place_all(self.raw()) }.finished()?;
        self.moved.borrow().iter().for_each(|(_, mover)| {
            let moving = mover.moving();
            self.surveyor.log_record(moving, moving.phase());
        });
        Ok(())
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_territory_reassign(
    territory: NonNull<RawTerritory>,
    surveyor: FlowSurveyor,
    terrain: RawTerrain,
    change: RawReassignment,
) -> Outcome {
    let change = Reassignment::from(change);
    FlowTerritory::new(territory, surveyor, &terrain, &change, Kinship::Tenure)
        .and_then(|territory| reassign(&territory, &change))
        .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_territory_reassign_physical(
    territory: NonNull<RawTerritory>,
    surveyor: FlowSurveyor,
    terrain: RawTerrain,
    change: RawReassignment,
) -> Outcome {
    let change = Reassignment::from(change);
    FlowTerritory::new(territory, surveyor, &terrain, &change, Kinship::Deed)
        .and_then(|territory| reassign_physical(&territory, &change))
        .into()
}
