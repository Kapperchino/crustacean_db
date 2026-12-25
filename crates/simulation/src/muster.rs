use std::ffi::c_void;

use bytes::Bytes;
use crustacean_cluster_controller::{
    muster::{
        Acquaintance, Charter, Crew, DataCenter, Domicile, LogPlan, Muster, Past, Plan, Reach,
        Region, Yard,
    },
    office::Reply,
};
use crustacean_core::{tag::Tag, version::Version};
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawOperation, finished, started},
    host::FlowHost,
    memory::{Collector, Items, collected, flagged},
};

type RawYard = c_void;

#[repr(C)]
pub struct RawMuster {
    yard: *mut RawYard,
    seeding_delay: f64,
}

#[repr(C)]
pub struct RawDomicile {
    data_center: Items<u8>,
    locality: i8,
}

unsafe extern "C-unwind" {
    fn crustacean_yard_drop(yard: *mut RawYard);
    fn crustacean_yard_plan(yard: *mut RawYard) -> i32;
    fn crustacean_yard_has_logs(yard: *mut RawYard) -> i32;
    fn crustacean_yard_announce(yard: *mut RawYard, charter: Charter) -> Outcome;
    fn crustacean_yard_router_tags(yard: *mut RawYard, numbers: Collector<i32>);
    fn crustacean_yard_place(yard: *mut RawYard, router_tags: i32) -> *mut RawOperation;
    fn crustacean_yard_primary(yard: *mut RawYard) -> Items<u8>;
    fn crustacean_yard_regions(yard: *mut RawYard, labels: Collector<Items<u8>>);
    fn crustacean_yard_settle(yard: *mut RawYard, remote: Items<u8>) -> Outcome;
    fn crustacean_yard_epoch_end(yard: *mut RawYard) -> i64;
    fn crustacean_yard_storage(yard: *mut RawYard, labels: Collector<Items<u8>>);
    fn crustacean_yard_seed(
        yard: *mut RawYard,
        candidate: usize,
        locality: i8,
        id: u16,
    ) -> *mut RawOperation;
    fn crustacean_yard_populate(
        yard: *mut RawYard,
        domiciles: *const RawDomicile,
        count: usize,
    ) -> Outcome;
    fn crustacean_yard_strength(yard: *mut RawYard, crew: Crew) -> usize;
    fn crustacean_yard_initialise(
        yard: *mut RawYard,
        crew: Crew,
        member: usize,
    ) -> *mut RawOperation;
    fn crustacean_yard_install(yard: *mut RawYard, crew: Crew) -> Outcome;
    fn crustacean_yard_spans_regions(yard: *mut RawYard) -> i32;
    fn crustacean_yard_knows(yard: *mut RawYard, region: Region) -> i32;
    fn crustacean_yard_acquaint(yard: *mut RawYard, region: Region) -> Outcome;
    fn crustacean_yard_logs(yard: *mut RawYard) -> i32;
    fn crustacean_yard_desired_routers(yard: *mut RawYard) -> i32;
    fn crustacean_yard_recruit_remote(yard: *mut RawYard, routers: i32) -> Outcome;
    fn crustacean_yard_begin_epoch(yard: *mut RawYard) -> *mut RawOperation;
    fn crustacean_yard_inform(yard: *mut RawYard) -> *mut RawOperation;
}

impl From<&Domicile> for RawDomicile {
    fn from(domicile: &Domicile) -> Self {
        Self {
            data_center: Items::from(domicile.data_center.as_deref()),
            locality: domicile.locality.0,
        }
    }
}

struct Site(DataCenter);

impl From<Items<u8>> for Site {
    fn from(label: Items<u8>) -> Self {
        Self(unsafe { label.as_label() }.map(Bytes::copy_from_slice))
    }
}

pub struct FlowYard {
    host: FlowHost,
    raw: *mut RawYard,
}

impl From<RawMuster> for Muster<FlowYard> {
    fn from(raw: RawMuster) -> Self {
        Self {
            yard: FlowYard {
                host: FlowHost { id: [0, 0] },
                raw: raw.yard,
            },
            seeding_delay: raw.seeding_delay,
        }
    }
}

impl Drop for FlowYard {
    fn drop(&mut self) {
        unsafe { crustacean_yard_drop(self.raw) };
    }
}

impl Yard for FlowYard {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn plan(&self) -> Plan {
        match unsafe { crustacean_yard_plan(self.raw) } {
            0 => Plan::Absent,
            1 => Plan::Malformed,
            _ => Plan::Usable,
        }
    }

    fn past(&self) -> Past {
        let has_logs = unsafe { crustacean_yard_has_logs(self.raw) };
        flagged(has_logs, Past::Logs, Past::Nothing)
    }

    fn announce(&self, charter: Charter) -> Result<(), Fault> {
        unsafe { crustacean_yard_announce(self.raw, charter) }.finished()
    }

    fn router_tags(&self) -> Vec<i32> {
        collected(|numbers| unsafe { crustacean_yard_router_tags(self.raw, numbers) })
    }

    fn place(&self, router_tags: i32) -> Operation<()> {
        finished(unsafe { crustacean_yard_place(self.raw, router_tags) })
    }

    fn primary(&self) -> DataCenter {
        let Site(primary) = Site::from(unsafe { crustacean_yard_primary(self.raw) });
        primary
    }

    fn regions(&self) -> Vec<Bytes> {
        let regions: Vec<Site> =
            collected(|labels| unsafe { crustacean_yard_regions(self.raw, labels) });
        regions
            .into_iter()
            .map(|Site(region)| region.unwrap_or_default())
            .collect()
    }

    fn settle(&self, remote: DataCenter) -> Result<(), Fault> {
        unsafe { crustacean_yard_settle(self.raw, Items::from(remote.as_deref())) }.finished()
    }

    fn epoch_end(&self) -> Version {
        Version(unsafe { crustacean_yard_epoch_end(self.raw) })
    }

    fn storage(&self) -> Vec<DataCenter> {
        let storage: Vec<Site> =
            collected(|labels| unsafe { crustacean_yard_storage(self.raw, labels) });
        storage.into_iter().map(|Site(site)| site).collect()
    }

    fn seed(&self, candidate: usize, tag: Tag) -> Operation<Reply> {
        started(unsafe { crustacean_yard_seed(self.raw, candidate, tag.locality.0, tag.id) })
            .map_ok(|planted| match planted {
                0 => Reply::Declined,
                _ => Reply::Accepted,
            })
            .boxed_local()
    }

    fn populate(&self, domiciles: &[Domicile]) -> Result<(), Fault> {
        let raw: Vec<RawDomicile> = domiciles.iter().map(RawDomicile::from).collect();
        unsafe { crustacean_yard_populate(self.raw, raw.as_ptr(), raw.len()) }.finished()
    }

    fn strength(&self, crew: Crew) -> usize {
        unsafe { crustacean_yard_strength(self.raw, crew) }
    }

    fn initialise(&self, crew: Crew, member: usize) -> Operation<()> {
        finished(unsafe { crustacean_yard_initialise(self.raw, crew, member) })
    }

    fn install(&self, crew: Crew) -> Result<(), Fault> {
        unsafe { crustacean_yard_install(self.raw, crew) }.finished()
    }

    fn reach(&self) -> Reach {
        let spans = unsafe { crustacean_yard_spans_regions(self.raw) };
        flagged(spans, Reach::ManyRegions, Reach::OneRegion)
    }

    fn acquaintance(&self, region: Region) -> Acquaintance {
        let known = unsafe { crustacean_yard_knows(self.raw, region) };
        flagged(known, Acquaintance::Known, Acquaintance::Unknown)
    }

    fn acquaint(&self, region: Region) -> Result<(), Fault> {
        unsafe { crustacean_yard_acquaint(self.raw, region) }.finished()
    }

    fn log_plan(&self) -> LogPlan {
        LogPlan {
            logs: unsafe { crustacean_yard_logs(self.raw) },
            desired_routers: unsafe { crustacean_yard_desired_routers(self.raw) },
        }
    }

    fn recruit_remote(&self, routers: i32) -> Result<(), Fault> {
        unsafe { crustacean_yard_recruit_remote(self.raw, routers) }.finished()
    }

    fn begin_epoch(&self) -> Operation<()> {
        finished(unsafe { crustacean_yard_begin_epoch(self.raw) })
    }

    fn inform(&self) -> Operation<()> {
        finished(unsafe { crustacean_yard_inform(self.raw) })
    }
}
