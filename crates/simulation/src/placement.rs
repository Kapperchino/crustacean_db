use crustacean_exported::exported;
use std::ffi::c_void;

use bytes::Bytes;
use crustacean_shard_teams::{locality::Locality, placement::Atlas, policy::Policy};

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

#[repr(C)]
pub struct Chooser {
    context: *mut c_void,
    choose: extern "C-unwind" fn(*mut c_void, usize),
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_replicas_select(
    sites: Items<Items<RawAttribute>>,
    policy: Items<u8>,
    chooser: Chooser,
) {
    let policy = Policy::decode(&mut unsafe { policy.to_bytes() }).expect("the policy is known");
    let mut atlas = Atlas::default();
    unsafe { sites.as_slice() }.iter().for_each(|site| {
        atlas.add(&unsafe { RawAttribute::locality(site) });
    });
    atlas
        .select(&policy, &FlowHost { id: [0, 0] }, &[])
        .into_iter()
        .flatten()
        .for_each(|entry| (chooser.choose)(chooser.context, entry.0));
}
