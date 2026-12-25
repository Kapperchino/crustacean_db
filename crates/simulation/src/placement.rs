use crustacean_exported::exported;
use std::{cell::RefCell, collections::HashMap, ffi::c_void};

use bytes::Bytes;
use crustacean_shard_teams::{
    locality::Locality,
    placement::{Atlas, Entry},
    policy::Policy,
};

use crate::{host::FlowHost, memory::Items};

#[repr(C)]
pub struct RawAttribute {
    name: Items<u8>,
    value: Items<u8>,
    known: i32,
}

impl RawAttribute {
    unsafe fn pair(&self) -> (Bytes, Option<Bytes>) {
        let value = match self.known {
            0 => None,
            _ => Some(unsafe { self.value.to_bytes() }),
        };
        (unsafe { self.name.to_bytes() }, value)
    }

    pub unsafe fn locality(attributes: &Items<Self>) -> Locality {
        unsafe { attributes.as_slice() }
            .iter()
            .map(|attribute| unsafe { attribute.pair() })
            .collect()
    }
}

thread_local! {
    static ATLASES: RefCell<HashMap<*const c_void, Atlas>> = RefCell::default();
}

#[exported]
pub extern "C-unwind" fn crustacean_atlas_clear(owner: *const c_void) {
    ATLASES.with_borrow_mut(|atlases| atlases.remove(&owner));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_atlas_add(
    owner: *const c_void,
    site: Items<RawAttribute>,
) {
    let locality = unsafe { RawAttribute::locality(&site) };
    ATLASES.with_borrow_mut(|atlases| atlases.entry(owner).or_default().add(&locality));
}

#[repr(C)]
pub struct Chooser {
    context: *mut c_void,
    choose: extern "C-unwind" fn(*mut c_void, i32),
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_atlas_select(
    owner: *const c_void,
    policy: Items<u8>,
    chosen: Items<i32>,
    chooser: Chooser,
) -> i32 {
    let policy = Policy::decode(&mut unsafe { policy.to_bytes() }).expect("the policy is known");
    let chosen: Vec<_> = unsafe { chosen.as_slice() }
        .iter()
        .map(|entry| Entry(*entry as usize))
        .collect();
    let host = FlowHost { id: [0, 0] };
    let selected = ATLASES.with_borrow_mut(|atlases| {
        atlases
            .entry(owner)
            .or_default()
            .select(&policy, &host, &chosen)
    });
    selected.map_or(0, |entries| {
        entries
            .iter()
            .for_each(|entry| (chooser.choose)(chooser.context, entry.0 as i32));
        1
    })
}
