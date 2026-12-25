use crustacean_exported::exported;
use std::{ffi::c_void, rc::Rc};

use crustacean_blob::lineage::{Ancestor, GranuleId, Lineage, Moment, Past, Record, Walk};
use crustacean_core::{error::ErrorCode, version::Version};

use crate::{
    granule::{Sink, answer},
    memory::{Items, Span},
};

unsafe extern "C-unwind" {
    fn crustacean_past_files_new() -> *mut c_void;
    fn crustacean_past_files_drop(files: *mut c_void);
}

pub struct FlowFiles(*mut c_void);

impl Default for FlowFiles {
    fn default() -> Self {
        Self(unsafe { crustacean_past_files_new() })
    }
}

impl Drop for FlowFiles {
    fn drop(&mut self) {
        unsafe { crustacean_past_files_drop(self.0) };
    }
}

#[repr(C)]
pub struct RawAncestor {
    range: Span,
    since: Version,
}

impl RawAncestor {
    pub unsafe fn to_ancestor(&self) -> Ancestor {
        Ancestor {
            range: unsafe { self.range.to_range() },
            since: self.since,
        }
    }
}

impl From<&Ancestor> for RawAncestor {
    fn from(ancestor: &Ancestor) -> Self {
        Self {
            range: Span::from(&ancestor.range),
            since: ancestor.since,
        }
    }
}

#[repr(C)]
pub struct RawRecord {
    id: GranuleId,
    born: RawAncestor,
    boundaries: Items<Items<u8>>,
    versions: Items<Version>,
}

impl RawRecord {
    pub unsafe fn to_record(&self) -> Result<Record, ErrorCode> {
        let born = unsafe { self.born.to_ancestor() };
        let boundaries = unsafe { self.boundaries.to_keys() };
        let versions: Vec<Version> = unsafe { self.versions.unaligned() }.collect();
        Record::new(self.id, born, &boundaries, &versions)
    }
}

#[repr(C)]
pub struct RawPast {
    id: GranuleId,
    range: Span,
    files: *mut c_void,
}

impl From<&Rc<Past<FlowFiles>>> for RawPast {
    fn from(past: &Rc<Past<FlowFiles>>) -> Self {
        Self {
            id: past.id,
            range: Span::from(&past.range),
            files: past.files.0,
        }
    }
}

fn give_pasts(sink: &Sink<RawPast>, pasts: &[Rc<Past<FlowFiles>>]) {
    let pasts: Vec<RawPast> = pasts.iter().map(RawPast::from).collect();
    sink.give(&pasts);
}

#[exported]
pub extern "C-unwind" fn crustacean_lineage_new() -> *mut Lineage<FlowFiles> {
    Box::into_raw(Box::default())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_lineage_drop(lineage: *mut Lineage<FlowFiles>) {
    drop(unsafe { Box::from_raw(lineage) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_lineage_visit(
    lineage: &Lineage<FlowFiles>,
    range: Span,
    granule_since: Version,
    read: Version,
    touched: Sink<RawPast>,
    covering: Sink<RawPast>,
) -> i32 {
    let moment = Moment {
        granule_since,
        read,
    };
    let visit = lineage.visit(&unsafe { range.to_range() }, moment);
    give_pasts(&touched, &visit.touched);
    answer(visit.covering, |pasts| give_pasts(&covering, &pasts))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_walk_new(active: &RawRecord) -> *mut Walk {
    let record = unsafe { active.to_record() }.expect("granule history is well formed");
    Box::into_raw(Box::new(Walk::from_active(record)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_walk_drop(walk: *mut Walk) {
    drop(unsafe { Box::from_raw(walk) });
}

#[exported]
pub extern "C-unwind" fn crustacean_walk_wanted(
    walk: &mut Walk,
    lineage: &Lineage<FlowFiles>,
    wanted: &mut RawAncestor,
) -> i32 {
    match walk.wanted(lineage) {
        None => 0,
        Some(ancestor) => {
            *wanted = ancestor.into();
            1
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_walk_supply(
    walk: &mut Walk,
    parent: Option<&RawRecord>,
) -> i32 {
    let supplied = parent
        .map(|parent| unsafe { parent.to_record() })
        .transpose()
        .and_then(|parent| walk.supply(parent));
    answer(supplied, |()| ())
}

#[exported]
pub extern "C-unwind" fn crustacean_walk_place(
    walk: &mut Walk,
    lineage: &mut Lineage<FlowFiles>,
) -> i32 {
    walk.place_next(lineage).map_or(0, |_| 1)
}
