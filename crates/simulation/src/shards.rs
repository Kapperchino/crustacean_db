use crustacean_exported::exported;
use std::{cell::RefCell, ffi::c_void, rc::Rc};

use crustacean_core::key::KeyRange;
use crustacean_shard_movement::{
    identity::Id,
    ownership::{Flaw, Ownership, Tenure},
    partition::Segment,
    team::{Side, Team},
};

use crate::memory::{Items, Span};

pub type SharedOwnership = RefCell<Ownership>;

#[repr(C)]
pub struct RawTeam {
    servers: Items<Id>,
    primary: i32,
}

impl RawTeam {
    pub unsafe fn to_team(&self) -> Team {
        let side = match self.primary {
            0 => Side::Remote,
            _ => Side::Primary,
        };
        Team::new(unsafe { self.servers.as_slice() }, side)
    }
}

impl From<&Team> for RawTeam {
    fn from(team: &Team) -> Self {
        Self {
            servers: Items::from(team.servers()),
            primary: match team.side() {
                Side::Remote => 0,
                Side::Primary => 1,
            },
        }
    }
}

impl Items<RawTeam> {
    pub unsafe fn teams(&self) -> Vec<Team> {
        unsafe { self.as_slice() }
            .iter()
            .map(|team| unsafe { team.to_team() })
            .collect()
    }
}

#[repr(C)]
pub struct TenureVisitor {
    context: *mut c_void,
    visit: extern "C-unwind" fn(*mut c_void, Span, Items<RawTeam>, Items<RawTeam>),
}

impl TenureVisitor {
    pub fn new(
        context: *mut c_void,
        visit: extern "C-unwind" fn(*mut c_void, Span, Items<RawTeam>, Items<RawTeam>),
    ) -> Self {
        Self { context, visit }
    }

    fn show(&self, range: &KeyRange, tenure: &Tenure) {
        let [owners, previous] = [&tenure.owners, &tenure.previous]
            .map(|teams| teams.iter().map(RawTeam::from).collect::<Vec<_>>());
        (self.visit)(
            self.context,
            Span::from(range),
            Items::from(owners.as_slice()),
            Items::from(previous.as_slice()),
        );
    }

    fn show_segment(&self, segment: Segment<'_, Tenure>) {
        self.show(&segment.range(), segment.value);
    }
}

#[repr(C)]
pub struct SpanVisitor {
    context: *mut c_void,
    visit: extern "C-unwind" fn(*mut c_void, Span),
}

impl SpanVisitor {
    pub fn new(context: *mut c_void, visit: extern "C-unwind" fn(*mut c_void, Span)) -> Self {
        Self { context, visit }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_ownership_open(whole: Span) -> *const SharedOwnership {
    let whole = unsafe { whole.to_range() };
    Rc::into_raw(Rc::new(RefCell::new(Ownership::new(&whole))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_ownership_close(ownership: *const SharedOwnership) {
    drop(unsafe { Rc::from_raw(ownership) });
}

#[exported]
pub extern "C-unwind" fn crustacean_ownership_size(ownership: &SharedOwnership) -> usize {
    ownership.borrow().len()
}

#[exported]
pub extern "C-unwind" fn crustacean_ownership_burden(
    ownership: &SharedOwnership,
    server: Id,
) -> usize {
    ownership.borrow().burden(server)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_ownership_shard_count(
    ownership: &SharedOwnership,
    team: RawTeam,
) -> usize {
    let team = unsafe { team.to_team() };
    ownership.borrow().shard_count(&team)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_ownership_shards_of(
    ownership: &SharedOwnership,
    team: RawTeam,
    visitor: SpanVisitor,
) {
    let team = unsafe { team.to_team() };
    ownership
        .borrow()
        .shards_of(&team)
        .for_each(|range| (visitor.visit)(visitor.context, Span::from(&range)));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_ownership_containing(
    ownership: &SharedOwnership,
    key: Items<u8>,
    visitor: TenureVisitor,
) {
    let key = unsafe { key.to_bytes() };
    visitor.show_segment(ownership.borrow().containing(&key));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_ownership_intersecting(
    ownership: &SharedOwnership,
    range: Span,
    visitor: TenureVisitor,
) {
    let range = unsafe { range.to_range() };
    ownership
        .borrow()
        .intersecting(&range)
        .for_each(|segment| visitor.show_segment(segment));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_ownership_define(
    ownership: &SharedOwnership,
    shard: Span,
) {
    let shard = unsafe { shard.to_range() };
    ownership.borrow_mut().define(&shard);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_ownership_reassign(
    ownership: &SharedOwnership,
    moved: Span,
    destinations: Items<RawTeam>,
) {
    let (moved, destinations) = unsafe { (moved.to_range(), destinations.teams()) };
    ownership.borrow_mut().reassign(&moved, &destinations);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_ownership_replace(
    ownership: &SharedOwnership,
    shard: Span,
    sources: Items<RawTeam>,
    destinations: Items<RawTeam>,
) {
    let (shard, sources, destinations) =
        unsafe { (shard.to_range(), sources.teams(), destinations.teams()) };
    ownership
        .borrow_mut()
        .replace(&shard, &sources, &destinations);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_ownership_settle(
    ownership: &SharedOwnership,
    moved: Span,
) {
    let moved = unsafe { moved.to_range() };
    ownership.borrow_mut().settle(&moved);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_ownership_forget_server(
    ownership: &SharedOwnership,
    range: Span,
    server: Id,
) {
    let range = unsafe { range.to_range() };
    ownership.borrow_mut().forget_server(&range, server);
}

#[exported]
pub extern "C-unwind" fn crustacean_ownership_find_flaw(
    ownership: &SharedOwnership,
    visitor: SpanVisitor,
) -> i32 {
    match ownership.borrow().flaw() {
        None => 0,
        Some(Flaw::Stray { shard, .. }) => {
            (visitor.visit)(visitor.context, Span::from(&shard));
            1
        }
        Some(Flaw::Missing { shard, .. }) => {
            (visitor.visit)(visitor.context, Span::from(&shard));
            2
        }
    }
}
