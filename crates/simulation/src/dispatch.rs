use std::ffi::c_void;

use crustacean_commit_proxy::{
    dispatch::{Dispatch, Placement, Reach, Resolvers, SystemKeys},
    ruling::Ruling,
};
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_exported::exported;

use crate::{
    memory::{Items, Span},
    mutation::RawRange,
};

#[exported]
pub extern "C-unwind" fn crustacean_resolvers_assigning_every_key(count: usize) -> *mut Resolvers {
    Box::into_raw(Box::new(Resolvers::new(count, SystemKeys::Assigned)))
}

#[exported]
pub extern "C-unwind" fn crustacean_resolvers_sharing_system_keys(count: usize) -> *mut Resolvers {
    Box::into_raw(Box::new(Resolvers::new(count, SystemKeys::Shared)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_resolvers_destroy(resolvers: *mut Resolvers) {
    drop(unsafe { Box::from_raw(resolvers) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_resolvers_reassign(
    resolvers: *mut Resolvers,
    range: Span,
    since: i64,
    resolver: usize,
) {
    let range = unsafe { range.to_range() };
    unsafe { &mut *resolvers }.reassign(&range, Version(since), resolver);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_resolvers_forget_before(
    resolvers: *mut Resolvers,
    horizon: i64,
) {
    unsafe { &mut *resolvers }.forget_before(Version(horizon));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_resolvers_assert_coalesced(resolvers: *const Resolvers) {
    unsafe { &*resolvers }.assert_coalesced();
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_resolvers_regions(resolvers: *const Resolvers) -> usize {
    unsafe { &*resolvers }.regions()
}

#[repr(C)]
pub struct Claims {
    snapshot: i64,
    reads: Items<RawRange>,
    writes: Items<RawRange>,
}

impl Claims {
    unsafe fn send(&self, dispatch: &mut Dispatch, resolvers: &Resolvers, reach: Reach) -> i32 {
        let (reads, writes) = unsafe { (self.reads.as_slice(), self.writes.as_slice()) };
        let added = dispatch.add(
            resolvers,
            reach,
            Version(self.snapshot),
            reads.iter().map(|read| unsafe { read.as_interval() }),
            writes.iter().map(|write| unsafe { write.as_interval() }),
        );
        added.err().unwrap_or(ErrorCode::SUCCESS).0
    }
}

#[repr(C)]
pub struct RawHandout {
    transaction: usize,
    reads: Items<u32>,
    writes: Items<u32>,
}

#[repr(C)]
pub struct HandoutVisitor {
    context: *mut c_void,
    visit: extern "C-unwind" fn(*mut c_void, RawHandout),
}

#[repr(C)]
pub struct Reports {
    context: *mut c_void,
    reported: extern "C-unwind" fn(*mut c_void, usize, usize) -> Items<i32>,
    conflicting: extern "C-unwind" fn(*mut c_void, u32),
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_dispatch_create(
    resolvers: *const Resolvers,
) -> *mut Dispatch {
    Box::into_raw(Box::new(Dispatch::to(unsafe { &*resolvers })))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_dispatch_destroy(dispatch: *mut Dispatch) {
    drop(unsafe { Box::from_raw(dispatch) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_dispatch_add(
    dispatch: *mut Dispatch,
    resolvers: *const Resolvers,
    claims: Claims,
) -> i32 {
    unsafe { claims.send(&mut *dispatch, &*resolvers, Reach::Claimed) }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_dispatch_add_metadata(
    dispatch: *mut Dispatch,
    resolvers: *const Resolvers,
    claims: Claims,
) -> i32 {
    unsafe { claims.send(&mut *dispatch, &*resolvers, Reach::Everyone) }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_dispatch_handouts(
    dispatch: *const Dispatch,
    resolver: usize,
    visitor: HandoutVisitor,
) {
    unsafe { &*dispatch }
        .handouts(resolver)
        .for_each(|handout| {
            (visitor.visit)(
                visitor.context,
                RawHandout {
                    transaction: handout.transaction,
                    reads: handout.reads.into(),
                    writes: handout.writes.into(),
                },
            )
        });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_dispatch_combine(
    dispatch: *const Dispatch,
    rulings: Items<Items<u8>>,
    combined: *mut u8,
) {
    let rulings = unsafe { rulings.as_slice() }.iter().map(|ruled| {
        unsafe { ruled.as_slice() }
            .iter()
            .map(|code| Ruling::from_code(*code).expect("a resolver sends known rulings"))
    });
    unsafe { &*dispatch }
        .combine(rulings)
        .into_iter()
        .enumerate()
        .for_each(|(transaction, ruling)| unsafe {
            combined.add(transaction).write(ruling.code());
        });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_dispatch_conflicts(
    dispatch: *const Dispatch,
    transaction: usize,
    reports: Reports,
) {
    let dispatch = unsafe { &*dispatch };
    dispatch.placements(transaction).for_each(|placement| {
        let Placement { resolver, position } = placement;
        let reported = (reports.reported)(reports.context, resolver, position);
        unsafe { reported.as_slice() }
            .iter()
            .map(|read| usize::try_from(*read).expect("conflicts name reads"))
            .map(|read| dispatch.original_read(placement, read))
            .for_each(|read| (reports.conflicting)(reports.context, read));
    });
}
