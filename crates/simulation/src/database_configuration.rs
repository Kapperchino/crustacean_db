use std::ffi::c_void;

use crustacean_exported::exported;
use crustacean_management::{
    database_configuration::{
        Assignment, Configuration, Fitness, Locality, Names, Numbers, Policies, PolicyDetail,
        Proxies, Region, Satellite, Spread, Usual,
    },
    region_document::{Redundancy, RegionPlan},
};

use crate::{
    host::FlowHost,
    memory::{Collector, Items, flagged},
};

const HOST: FlowHost = FlowHost { id: [0; 2] };

#[repr(C)]
pub struct RawSatellite {
    datacenter: Items<u8>,
    priority: i32,
    logs: i32,
}

#[repr(C)]
pub struct RawRegion {
    datacenter: Items<u8>,
    priority: i32,
    satellite_logs: i32,
    spread: Spread,
    fallback: Spread,
    policy: *const Items<u8>,
    fallback_policy: *const Items<u8>,
    satellites: Items<RawSatellite>,
}

#[repr(C)]
pub struct RawConfiguration {
    numbers: Numbers,
    storage_policy: *const Items<u8>,
    log_policy: *const Items<u8>,
    remote_log_policy: *const Items<u8>,
    regions: Items<RawRegion>,
}

#[repr(C)]
pub struct RawNames {
    log_engine: Items<u8>,
    storage_engine: Items<u8>,
    test_engine: Items<u8>,
    wiggle_engine: Items<u8>,
    wiggle_locality: Items<u8>,
    migration: Items<u8>,
    tenant_mode: Items<u8>,
    encryption_mode: Items<u8>,
}

#[repr(C)]
pub struct RawOverrides {
    configuration: *const c_void,
    holds: unsafe extern "C-unwind" fn(*const c_void, Items<u8>) -> i32,
}

unsafe fn perhaps(text: *const Items<u8>) -> Option<String> {
    let text = unsafe { text.as_ref() }?;
    Some(String::from_utf8_lossy(unsafe { text.as_slice() }).into_owned())
}

impl RawRegion {
    unsafe fn region(&self) -> Region {
        let satellites = unsafe { self.satellites.as_slice() }.iter();
        Region {
            datacenter: unsafe { self.datacenter.to_bytes() },
            priority: self.priority,
            satellite_logs: self.satellite_logs,
            spread: self.spread,
            fallback: self.fallback,
            policy: unsafe { perhaps(self.policy) },
            fallback_policy: unsafe { perhaps(self.fallback_policy) },
            satellites: satellites
                .map(|satellite| Satellite {
                    datacenter: unsafe { satellite.datacenter.to_bytes() },
                    priority: satellite.priority,
                    logs: satellite.logs,
                })
                .collect(),
        }
    }
}

impl RawConfiguration {
    unsafe fn configuration(&self) -> Configuration {
        let regions = unsafe { self.regions.as_slice() }.iter();
        Configuration {
            numbers: self.numbers,
            policies: Policies {
                storage: unsafe { perhaps(self.storage_policy) },
                log: unsafe { perhaps(self.log_policy) },
                remote_log: unsafe { perhaps(self.remote_log_policy) },
            },
            regions: regions.map(|region| unsafe { region.region() }).collect(),
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_configuration_assign(
    numbers: &mut Numbers,
    name: Items<u8>,
    value: Items<u8>,
) -> Assignment {
    let (name, value) = unsafe { (name.as_slice(), value.as_slice()) };
    numbers.assign(name, value)
}

#[exported]
pub extern "C-unwind" fn crustacean_configuration_split_proxies(
    numbers: &mut Numbers,
    stored: Proxies,
    usual: Usual,
) {
    numbers.split_proxies(&HOST, stored, &usual);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_configuration_is_valid(
    configuration: &RawConfiguration,
    is_locality_readable: i32,
) -> i32 {
    let locality = flagged(
        is_locality_readable,
        Locality::Readable,
        Locality::Unreadable,
    );
    let fitness = unsafe { configuration.configuration() }.fitness(locality);
    i32::from(fitness == Fitness::Valid)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_configuration_document(
    configuration: &RawConfiguration,
    names: &RawNames,
    usual: Usual,
    detail: PolicyDetail,
    overrides: RawOverrides,
    document: Collector<Items<u8>>,
) {
    let names = unsafe {
        Names {
            log_engine: names.log_engine.as_slice(),
            storage_engine: names.storage_engine.as_slice(),
            test_engine: names.test_engine.as_slice(),
            wiggle_engine: names.wiggle_engine.as_slice(),
            wiggle_locality: names.wiggle_locality.as_slice(),
            migration: names.migration.as_slice(),
            tenant_mode: names.tenant_mode.as_slice(),
            encryption_mode: names.encryption_mode.as_slice(),
        }
    };
    let is_overridden = |name: &str| {
        let name = Items::from(name.as_bytes());
        unsafe { (overrides.holds)(overrides.configuration, name) != 0 }
    };
    let configuration = unsafe { configuration.configuration() };
    let written = configuration.document(&names, &usual, detail, is_overridden);
    document.extend([Items::from(&written.to_bytes()[..])]);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_configuration_regions(
    configuration: &RawConfiguration,
    regions: Collector<Items<u8>>,
) {
    let written = unsafe { configuration.configuration() }.regions();
    regions.extend([Items::from(&written.to_bytes()[..])]);
}

#[repr(C)]
pub struct RawRegionPlan {
    datacenter: Items<u8>,
    priority: i32,
    satellite_logs: i32,
    redundancy: Redundancy,
    satellites: Items<RawSatellite>,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_configuration_read_regions(
    document: Items<u8>,
    regions: Collector<RawRegionPlan>,
) {
    let plans = RegionPlan::all(unsafe { document.as_slice() }).unwrap_or_default();
    for plan in plans {
        let satellites: Vec<_> = plan
            .satellites
            .iter()
            .map(|satellite| RawSatellite {
                datacenter: Items::from(&satellite.datacenter[..]),
                priority: satellite.priority,
                logs: satellite.logs,
            })
            .collect();
        regions.extend([RawRegionPlan {
            datacenter: Items::from(&plan.datacenter[..]),
            priority: plan.priority,
            satellite_logs: plan.satellite_logs,
            redundancy: plan.redundancy,
            satellites: Items::from(&satellites[..]),
        }]);
    }
}
