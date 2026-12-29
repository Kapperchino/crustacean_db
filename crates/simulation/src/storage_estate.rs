use std::{ptr::null, rc::Rc};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_exported::exported;
use crustacean_runtime::fault::Fault;
use crustacean_storage_server::{
    estate::{Deed, Estate, Kinship, Layout, Lot, Shard, Tenancy},
    shard_assignment::Holding,
};

use crate::{
    flow::Outcome,
    host::FlowHost,
    memory::{Collector, Items, Span},
    storage_acquisition::FlowArriving,
    storage_moves::{FlowMover, FlowMovingIn},
    storage_reads::RawSelector,
};

pub type FlowArrival = Rc<FlowArriving>;
pub type FlowEstate = Estate<FlowHost, FlowArrival, FlowMover>;
pub type FlowShard = Shard<FlowArrival, FlowMover>;

#[repr(C)]
pub struct RawShard {
    range: Span,
    keys: Span,
    holding: u32,
    changed: u64,
    shard: u64,
    desired: u64,
    version: i64,
    arrival: *const FlowArriving,
    phase: u32,
    fetched: i64,
    is_copied: u32,
    moving: *const FlowMovingIn,
    moved_by: [u64; 2],
}

impl RawShard {
    pub fn described(range: &KeyRange, holding: Holding, deed: Deed) -> Self {
        Self {
            range: range.into(),
            keys: range.into(),
            holding: holding as u32,
            changed: 0,
            shard: deed.shard,
            desired: deed.desired,
            version: deed.version.0,
            arrival: null(),
            phase: 0,
            fetched: Version::NONE.0,
            is_copied: 0,
            moving: null(),
            moved_by: [0; 2],
        }
    }

    pub fn on(range: &KeyRange, shard: &FlowShard) -> Self {
        let described = Self {
            keys: (&shard.range).into(),
            changed: shard.changed,
            ..Self::described(range, shard.holding(), shard.deed)
        };
        match &shard.tenancy {
            Tenancy::Arriving(arriving) => Self {
                arrival: Rc::as_ptr(arriving),
                phase: arriving.phase() as u32,
                fetched: arriving.fetched().0,
                is_copied: u32::from(arriving.is_copied()),
                ..described
            },
            Tenancy::MovingIn(mover) => Self {
                moving: Rc::as_ptr(mover),
                phase: mover.moving().phase() as u32,
                is_copied: u32::from(mover.moving().is_copied()),
                moved_by: mover.moving().id().0,
                ..described
            },
            Tenancy::Unassigned | Tenancy::Readable => described,
        }
    }
}

impl From<&Lot<FlowArrival, FlowMover>> for RawShard {
    fn from(lot: &Lot<FlowArrival, FlowMover>) -> Self {
        Self::on(&lot.range, &lot.shard)
    }
}

pub fn range(span: &Span) -> Result<KeyRange, Fault> {
    let (begin, end) = unsafe { span.as_slices() };
    KeyRange::new(Bytes::copy_from_slice(begin), Bytes::copy_from_slice(end))
        .map_err(Fault::genuine)
}

pub fn holding(raw: u32) -> Holding {
    match raw {
        0 => Holding::Unassigned,
        1 => Holding::Arriving,
        2 => Holding::MovingIn,
        _ => Holding::Readable,
    }
}

pub fn layout(is_physical: i32) -> Layout {
    match is_physical {
        0 => Layout::Logical,
        _ => Layout::Physical,
    }
}

impl TryFrom<&RawShard> for Tenancy<FlowArrival, FlowMover> {
    type Error = Fault;

    fn try_from(raw: &RawShard) -> Result<Self, Fault> {
        match holding(raw.holding) {
            Holding::Unassigned => Ok(Self::Unassigned),
            Holding::Arriving => match raw.arrival.is_null() {
                true => Err(Fault::violated("an arriving shard is fetched")),
                false => Ok(Self::Arriving(unsafe { Rc::from_raw(raw.arrival) })),
            },
            Holding::MovingIn => match raw.moving.is_null() {
                true => Err(Fault::violated("a shard moving in has a move")),
                false => Ok(Self::MovingIn(unsafe { Rc::from_raw(raw.moving) })),
            },
            Holding::Readable => Ok(Self::Readable),
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_estate_open(first: u64, second: u64) -> *mut FlowEstate {
    let host = FlowHost {
        id: [first, second],
    };
    Box::into_raw(Box::new(Estate::new(host)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_estate_close(estate: *mut FlowEstate) {
    drop(unsafe { Box::from_raw(estate) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_estate_changes(estate: &FlowEstate) -> u64 {
    estate.changes()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_estate_at(
    estate: &FlowEstate,
    key: Items<u8>,
    found: Collector<RawShard>,
) {
    let key = Bytes::copy_from_slice(unsafe { key.as_slice() });
    let lot = estate.at(&key);
    found.extend(lot.iter().map(RawShard::from));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_estate_within(
    estate: &FlowEstate,
    span: Span,
    found: Collector<RawShard>,
) -> Outcome {
    range(&span)
        .map(|range| {
            let lots = estate.within(&range);
            found.extend(lots.iter().map(RawShard::from));
        })
        .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_estate_all(
    estate: &FlowEstate,
    found: Collector<RawShard>,
) {
    let lots = estate.all();
    found.extend(lots.iter().map(RawShard::from));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_estate_is_readable(
    estate: &FlowEstate,
    span: Span,
) -> i32 {
    range(&span).is_ok_and(|range| estate.is_readable(&range)) as i32
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_estate_has_kept(
    estate: &FlowEstate,
    span: Span,
    since: u64,
) -> i32 {
    range(&span).is_ok_and(|range| estate.has_kept(&range, since)) as i32
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_estate_served_around(
    estate: &FlowEstate,
    start: RawSelector,
    found: Collector<Span>,
) -> Outcome {
    let served = estate.served_around(&unsafe { start.to_selector() });
    served
        .map(|range| found.extend([Span::from(&range)]))
        .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_estate_place(
    estate: &FlowEstate,
    is_physical: i32,
    shard: RawShard,
) -> Outcome {
    let deed = Deed {
        shard: shard.shard,
        desired: shard.desired,
        version: Version(shard.version),
    };
    let placed = Tenancy::try_from(&shard)
        .and_then(|tenancy| estate.place(layout(is_physical), range(&shard.keys)?, tenancy, deed));
    placed.into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_estate_merge(
    estate: &FlowEstate,
    is_physical: i32,
    by_deed: i32,
    span: Span,
) -> Outcome {
    let kinship = match by_deed {
        0 => Kinship::Tenure,
        _ => Kinship::Deed,
    };
    range(&span)
        .and_then(|range| estate.merge(layout(is_physical), kinship, &range))
        .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_estate_holds(
    estate: &FlowEstate,
    key: Items<u8>,
) -> i32 {
    let key = Bytes::copy_from_slice(unsafe { key.as_slice() });
    let lot = estate.at(&key);
    lot.is_some_and(|lot| estate.holds(&lot.shard)) as i32
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_estate_is_occupied(
    estate: &FlowEstate,
    desired: u64,
) -> i32 {
    estate.is_occupied(desired) as i32
}
