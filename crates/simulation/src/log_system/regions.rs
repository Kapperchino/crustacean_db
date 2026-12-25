use crustacean_core::tag::Locality;
use crustacean_exported::exported;
use crustacean_log_system::{
    regions::{Regions, Resident},
    takeover::Site,
};

use crate::memory::Items;

#[repr(C)]
pub struct RawResident {
    locality: i8,
    elsewhere: i8,
}

impl From<&RawResident> for Resident {
    fn from(resident: &RawResident) -> Self {
        Self {
            locality: Locality(resident.locality),
            site: match resident.elsewhere {
                0 => Site::Here,
                _ => Site::Elsewhere,
            },
        }
    }
}

#[repr(C)]
pub struct RawRegions {
    primary: i8,
    remote: i8,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_regions(logs: Items<RawResident>) -> RawRegions {
    let logs = unsafe { logs.as_slice() }.iter().map(Resident::from);
    let regions = Regions::seen_from_here(logs);
    RawRegions {
        primary: regions.primary.0,
        remote: regions.remote.0,
    }
}
