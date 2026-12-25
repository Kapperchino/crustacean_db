use std::ffi::c_void;

use bytes::Bytes;
use crustacean_backup::uid::Uid;
use crustacean_cluster_controller::{
    coercion::{Province, Rearrangement},
    founding::{Mandate, Realm, Scribe, found},
    muster::{DataCenter, Reach},
};
use crustacean_core::{key::KeyRange, tag::Locality, version::Version};
use crustacean_exported::exported;
use crustacean_runtime::fault::Fault;

use crate::{
    flow::Outcome,
    memory::{Collector, Items, Span, collected, flagged},
};

type RawScribe = c_void;

#[derive(Default)]
#[repr(C)]
pub struct RawMandate {
    forced: i32,
    safe: i8,
}

impl From<RawMandate> for Mandate {
    fn from(raw: RawMandate) -> Self {
        let safe = Locality(raw.safe);
        flagged(raw.forced, Self::Forced { safe }, Self::Ordinary)
    }
}

#[repr(C)]
struct RawRealm {
    locality: i8,
    spans_regions: i32,
    coordinators: Items<u8>,
    logs: Items<u8>,
    home: Items<u8>,
}

#[repr(C)]
pub struct RawProvince {
    data_center: Items<u8>,
    priority: i32,
}

unsafe extern "C-unwind" {
    fn crustacean_scribe_stored(scribe: *mut RawScribe, key: Items<u8>) -> Items<u8>;
    fn crustacean_scribe_set(scribe: *mut RawScribe, key: Items<u8>, value: Items<u8>);
    fn crustacean_scribe_clear(scribe: *mut RawScribe, range: Span);
    fn crustacean_scribe_seed(scribe: *mut RawScribe);
    fn crustacean_scribe_adopt_changes(scribe: *mut RawScribe);
    fn crustacean_scribe_check_snapshot(scribe: *mut RawScribe, flag: Items<u8>);
    fn crustacean_scribe_pause_backups(scribe: *mut RawScribe) -> Items<u8>;
    fn crustacean_scribe_unique_id(id: *mut u64);
    fn crustacean_scribe_realm(scribe: *mut RawScribe) -> RawRealm;
    fn crustacean_scribe_primary(scribe: *mut RawScribe, labels: Collector<Items<u8>>);
    fn crustacean_scribe_remote(scribe: *mut RawScribe, labels: Collector<Items<u8>>);
    fn crustacean_scribe_finish(scribe: *mut RawScribe) -> Outcome;
}

struct FlowScribe(*mut RawScribe);

struct Site(DataCenter);

impl From<Items<u8>> for Site {
    fn from(label: Items<u8>) -> Self {
        Self(optional(&label))
    }
}

fn optional(bytes: &Items<u8>) -> Option<Bytes> {
    unsafe { bytes.as_label() }.map(Bytes::copy_from_slice)
}

fn sites(visit: impl FnOnce(Collector<Items<u8>>)) -> Vec<DataCenter> {
    let sites: Vec<Site> = collected(visit);
    sites.into_iter().map(|Site(site)| site).collect()
}

impl Scribe for FlowScribe {
    fn stored(&self, key: &[u8]) -> Option<Bytes> {
        optional(&unsafe { crustacean_scribe_stored(self.0, Items::from(key)) })
    }

    fn set(&self, key: &[u8], value: &[u8]) {
        unsafe { crustacean_scribe_set(self.0, Items::from(key), Items::from(value)) };
    }

    fn clear(&self, range: &KeyRange) {
        unsafe { crustacean_scribe_clear(self.0, Span::from(range)) };
    }

    fn seed(&self) {
        unsafe { crustacean_scribe_seed(self.0) };
    }

    fn adopt_changes(&self) {
        unsafe { crustacean_scribe_adopt_changes(self.0) };
    }

    fn check_snapshot(&self, flag: Option<&Bytes>) {
        let flag = Items::from(flag.map(Bytes::as_ref));
        unsafe { crustacean_scribe_check_snapshot(self.0, flag) };
    }

    fn pause_backups(&self) -> Bytes {
        unsafe { crustacean_scribe_pause_backups(self.0).to_bytes() }
    }

    fn unique_id(&self) -> Uid {
        let mut id = [0; 2];
        unsafe { crustacean_scribe_unique_id(id.as_mut_ptr()) };
        Uid(id)
    }

    fn realm(&self) -> Realm {
        let raw = unsafe { crustacean_scribe_realm(self.0) };
        Realm {
            locality: Locality(raw.locality),
            coordinators: unsafe { raw.coordinators.to_bytes() },
            logs: unsafe { raw.logs.to_bytes() },
            home: optional(&raw.home),
            reach: flagged(raw.spans_regions, Reach::ManyRegions, Reach::OneRegion),
            primary: sites(|labels| unsafe { crustacean_scribe_primary(self.0, labels) }),
            remote: sites(|labels| unsafe { crustacean_scribe_remote(self.0, labels) }),
        }
    }

    fn finish(&self) -> Result<(), Fault> {
        unsafe { crustacean_scribe_finish(self.0) }.finished()
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_found(
    scribe: *mut RawScribe,
    epoch_end: i64,
    mandate: RawMandate,
) -> Outcome {
    let founded = found(
        &FlowScribe(scribe),
        Version(epoch_end),
        Mandate::from(mandate),
    );
    Outcome::from(founded)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_coerce(
    home: Items<u8>,
    provinces: Items<RawProvince>,
    priorities: Collector<i32>,
) {
    let home = unsafe { home.to_bytes() };
    let provinces: Vec<Province> = unsafe { provinces.as_slice() }
        .iter()
        .map(|province| Province {
            data_center: unsafe { province.data_center.to_bytes() },
            priority: province.priority,
        })
        .collect();
    match Rearrangement::around(&home, &provinces) {
        Rearrangement::Unneeded => {}
        Rearrangement::Priorities(forced) => priorities.extend(forced),
    }
}
