use std::{cell::RefCell, ops::Range, ptr::NonNull, rc::Rc};

use crustacean_backup::uid::Uid;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_exported::exported;
use crustacean_runtime::{
    event::Severity,
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_storage_server::{
    moving_in::{MoveId, Mover, Moves, Moving, MovingIn, Record},
    moving_ranges::Touch,
    moving_updates::{Batch, Keeping, Loaded, Page, UpdateStore, Updates},
    shard_fetch::Phase,
};
use futures::FutureExt;

use crate::{
    flow::{Outcome, RawOperation, finished},
    host::FlowHost,
    memory::{Collector, Items, Span, collected},
    storage_acquisition::{FlowUpdate, RawUpdate},
    storage_surveyor::{FlowSurveyor, RawServer},
    storage_transfer::transfer,
};

#[repr(C)]
pub struct RawShelf {
    _opaque: [u8; 0],
}

#[repr(C)]
pub struct RawCheckpoint {
    _opaque: [u8; 0],
}

#[repr(C)]
struct RawPage {
    version: i64,
    payload: usize,
    mutations: usize,
    contents: NonNull<RawUpdate>,
}

#[repr(C)]
pub struct RawRecord {
    id: [u64; 2],
    movement: [u64; 2],
    ranges: Items<Span>,
    created: i64,
    watermark: i64,
    phase: u32,
    checkpoints: Items<NonNull<RawCheckpoint>>,
    started: f64,
}

#[repr(C)]
pub struct RawRecent {
    moving: *const FlowMoving,
    update: *const RawUpdate,
}

unsafe extern "C-unwind" {
    fn crustacean_unique_id() -> Uid;
    fn crustacean_checkpoint_drop(checkpoint: *mut RawCheckpoint);
    fn crustacean_storage_server_report_move(server: *mut RawServer, moving: *const FlowMoving);
    fn crustacean_update_shelf_new(server: *mut RawServer, id: Uid) -> *mut RawShelf;
    fn crustacean_update_shelf_drop(shelf: *mut RawShelf);
    fn crustacean_update_shelf_severity() -> i32;
    fn crustacean_update_shelf_keys(shelf: *mut RawShelf, begin: i64, end: i64) -> Span;
    fn crustacean_update_shelf_read(shelf: *mut RawShelf, keys: Span) -> *mut RawOperation;
    fn crustacean_update_shelf_loaded(shelf: *mut RawShelf, pages: Collector<RawPage>) -> Outcome;
}

#[repr(transparent)]
pub struct FlowCheckpoint(NonNull<RawCheckpoint>);

impl From<NonNull<RawCheckpoint>> for FlowCheckpoint {
    fn from(checkpoint: NonNull<RawCheckpoint>) -> Self {
        Self(checkpoint)
    }
}

impl Drop for FlowCheckpoint {
    fn drop(&mut self) {
        unsafe { crustacean_checkpoint_drop(self.0.as_ptr()) };
    }
}

type SharedUpdate = Rc<FlowUpdate>;

impl From<RawPage> for Page<SharedUpdate> {
    fn from(raw: RawPage) -> Self {
        Self {
            version: Version(raw.version),
            payload: raw.payload,
            mutations: raw.mutations,
            contents: Rc::new(raw.contents.into()),
        }
    }
}

pub struct FlowShelf {
    shelf: NonNull<RawShelf>,
    host: FlowHost,
    updates: RefCell<Updates<SharedUpdate>>,
}

impl FlowShelf {
    fn new(surveyor: FlowSurveyor, record: &Record<FlowCheckpoint>, keeping: Keeping) -> Self {
        let MoveId(id) = record.id;
        let shelf = unsafe { crustacean_update_shelf_new(surveyor.as_ptr(), Uid(id)) };
        Self {
            shelf: NonNull::new(shelf).expect("a new shelf exists"),
            host: FlowHost { id },
            updates: RefCell::new(Updates::since(record.watermark, keeping)),
        }
    }
}

impl Drop for FlowShelf {
    fn drop(&mut self) {
        unsafe { crustacean_update_shelf_drop(self.shelf.as_ptr()) };
    }
}

impl UpdateStore for FlowShelf {
    type Host = FlowHost;
    type Contents = SharedUpdate;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn updates(&self) -> &RefCell<Updates<SharedUpdate>> {
        &self.updates
    }

    fn severity(&self) -> Severity {
        Severity::from(unsafe { crustacean_update_shelf_severity() })
    }

    fn keys(&self, versions: &Range<Version>) -> KeyRange {
        let Range { start, end } = versions;
        let keys = unsafe { crustacean_update_shelf_keys(self.shelf.as_ptr(), start.0, end.0) };
        unsafe { keys.to_range() }
    }

    fn read(&self, keys: &KeyRange) -> Operation<Loaded<SharedUpdate>> {
        let shelf = self.shelf.as_ptr();
        let found = finished(unsafe { crustacean_update_shelf_read(shelf, Span::from(keys)) });
        async move {
            found.await?;
            let mut outcome = Outcome::NONE;
            let pages = collected(|pages| {
                outcome = unsafe { crustacean_update_shelf_loaded(shelf, pages) };
            });
            outcome.result().map(|is_last| Loaded {
                pages,
                batch: match is_last {
                    0 => Batch::Partial,
                    _ => Batch::Last,
                },
            })
        }
        .boxed_local()
    }
}

pub type FlowMoving = Moving<FlowCheckpoint, FlowShelf>;
pub type FlowMovingIn = MovingIn<FlowCheckpoint, FlowShelf>;
pub type FlowMover = Mover<FlowCheckpoint, FlowShelf>;
pub type FlowMoves = Moves<FlowCheckpoint, FlowShelf>;

fn begin(surveyor: FlowSurveyor, moving: FlowMoving) -> Result<FlowMover, Fault> {
    let mover = MovingIn::begin(moving, |moving| transfer(surveyor, moving));
    surveyor.moves().add(mover.clone())?;
    Ok(mover)
}

pub fn obtain(
    surveyor: FlowSurveyor,
    movement: [u64; 2],
    created: Version,
) -> Result<FlowMover, Fault> {
    match surveyor.moves().started_by(movement, created) {
        Some(mover) => Ok(mover),
        None => {
            let Uid(id) = unsafe { crustacean_unique_id() };
            let record = Record::new(MoveId(id), movement, created);
            let shelf = FlowShelf::new(surveyor, &record, Keeping::InMemory);
            let mover = begin(surveyor, Moving::new(record, shelf, surveyor.host().now()))?;
            let moving = Rc::as_ptr(mover.moving());
            unsafe { crustacean_storage_server_report_move(surveyor.as_ptr(), moving) };
            Ok(mover)
        }
    }
}

impl RawRecord {
    unsafe fn to_record(&self) -> Record<FlowCheckpoint> {
        let checkpoints = unsafe { self.checkpoints.as_slice() };
        let ranges = unsafe { self.ranges.as_slice() };
        Record {
            id: MoveId(self.id),
            movement: self.movement,
            ranges: ranges
                .iter()
                .map(|range| unsafe { range.to_range() })
                .collect(),
            created: Version(self.created),
            watermark: Version(self.watermark),
            phase: Phase::from(self.phase),
            checkpoints: checkpoints
                .iter()
                .map(|checkpoint| (*checkpoint).into())
                .collect(),
        }
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_moves_open() -> *mut FlowMoves {
    Box::into_raw(Box::default())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_moves_close(moves: *mut FlowMoves) {
    let moves = unsafe { Box::from_raw(moves) };
    moves.clear();
}

#[exported]
pub extern "C-unwind" fn crustacean_moves_clear(moves: &FlowMoves) {
    moves.clear();
}

#[exported]
pub extern "C-unwind" fn crustacean_moves_find(moves: &FlowMoves, id: Uid) -> *const FlowMovingIn {
    moves
        .get(MoveId(id.0))
        .map_or(std::ptr::null(), Rc::into_raw)
}

#[exported]
pub extern "C-unwind" fn crustacean_moves_recent(moves: &FlowMoves, found: Collector<RawRecent>) {
    for mover in moves.all() {
        let moving = mover.moving();
        let updates = moving.backlog().updates().borrow();
        found.extend(updates.recent().map(|update| RawRecent {
            moving: Rc::as_ptr(moving),
            update: update.as_ptr(),
        }));
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_moves_restore(
    surveyor: FlowSurveyor,
    raw: RawRecord,
) -> Outcome {
    let record = unsafe { raw.to_record() };
    let watermark = record.watermark;
    let shelf = FlowShelf::new(surveyor, &record, Keeping::Spilled);
    let moving = Moving::new(record, shelf, raw.started);
    let missing = watermark.next()..surveyor.horizon().latest.next();
    moving.backlog().load(missing);
    begin(surveyor, moving).map(drop).into()
}

#[exported]
pub extern "C-unwind" fn crustacean_move_state(mover: &FlowMovingIn) -> *const FlowMoving {
    Rc::as_ptr(mover.moving())
}

#[exported]
pub extern "C-unwind" fn crustacean_moving_describe(
    moving: &FlowMoving,
    found: Collector<RawRecord>,
) {
    let record = moving.record();
    let ranges: Vec<Span> = record.ranges.iter().map(Span::from).collect();
    let checkpoints: Vec<_> = record
        .checkpoints
        .iter()
        .map(|checkpoint| checkpoint.0)
        .collect();
    found.extend([RawRecord {
        id: record.id.0,
        movement: record.movement,
        ranges: Items::from(&ranges[..]),
        created: record.created.0,
        watermark: record.watermark.0,
        phase: record.phase as u32,
        checkpoints: Items::from(&checkpoints[..]),
        started: moving.started(),
    }]);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_moving_affected(
    moving: &FlowMoving,
    clears: u32,
    first: Items<u8>,
    second: Items<u8>,
    found: Collector<Span>,
) -> Outcome {
    let (begin, end) = unsafe { (first.as_slice(), second.as_slice()) };
    let touch = match clears {
        0 => Touch::Key(begin),
        _ => Touch::Clear { begin, end },
    };
    let affected = moving.affected(touch);
    affected
        .map(|range| found.extend(range.iter().map(Span::from)))
        .into()
}

#[exported]
pub extern "C-unwind" fn crustacean_moving_admit(
    moving: &FlowMoving,
    version: i64,
) -> *const RawUpdate {
    let version = Version(version);
    let mut updates = moving.backlog().updates().borrow_mut();
    updates
        .admit(version, || Rc::new(FlowUpdate::open(version)))
        .map_or(std::ptr::null(), |update| update.as_ptr())
}

#[exported]
pub extern "C-unwind" fn crustacean_moving_grow(moving: &FlowMoving, payload: usize) {
    moving.backlog().updates().borrow_mut().grow(payload);
}

#[exported]
pub extern "C-unwind" fn crustacean_moving_spill(moving: &FlowMoving, limit: usize, durable: i64) {
    moving.backlog().spill(limit, Version(durable));
}
