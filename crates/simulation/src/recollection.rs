use std::{ffi::c_void, rc::Rc};

use bytes::Bytes;
use crustacean_backup::database::Row;
use crustacean_cluster_controller::{
    founding::Mandate,
    muster::Domicile,
    recollection::{Annals, Bounds, Recollection, Regions, Vantage},
};
use crustacean_core::{
    key::KeyRange,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log::storage::Storage;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage::table::Limits;
use futures::{FutureExt, TryFutureExt};

use crate::{
    backup::RawTag,
    flow::{Outcome, RawOperation, finished},
    founding::RawMandate,
    host::FlowHost,
    muster::RawDomicile,
    rows::FlowRows,
};

pub type RawAnnals = c_void;

const EVERYTHING: Limits = Limits {
    rows: 1 << 30,
    bytes: 1 << 30,
};

#[repr(C)]
struct RawRegions {
    primary: i8,
    secondary: i8,
}

#[repr(C)]
struct RawBounds {
    has_epoch: i32,
    epoch: i64,
    end: i64,
    next: i64,
}

unsafe extern "C-unwind" {
    fn crustacean_annals_drop(annals: *mut RawAnnals);
    fn crustacean_annals_regions(annals: *mut RawAnnals) -> RawRegions;
    fn crustacean_annals_committed(annals: *mut RawAnnals) -> i64;
    fn crustacean_annals_observe(annals: *mut RawAnnals, regions: RawRegions, committed: i64);
    fn crustacean_annals_relocation(annals: *mut RawAnnals) -> *mut RawOperation;
    fn crustacean_annals_open(annals: *mut RawAnnals) -> Outcome;
    fn crustacean_annals_store(annals: *mut RawAnnals) -> *mut c_void;
    fn crustacean_annals_elapsed(annals: *mut RawAnnals) -> f64;
    fn crustacean_annals_end(annals: *mut RawAnnals) -> i64;
    fn crustacean_annals_gap(annals: *mut RawAnnals) -> i64;
    fn crustacean_annals_settle(annals: *mut RawAnnals, bounds: RawBounds);
    fn crustacean_annals_configure(annals: *mut RawAnnals) -> *mut RawOperation;
    fn crustacean_annals_populate(
        annals: *mut RawAnnals,
        domiciles: *const RawDomicile,
        count: usize,
    );
    fn crustacean_annals_mandate(annals: *mut RawAnnals, mandate: *mut RawMandate) -> Outcome;
    fn crustacean_annals_list(annals: *mut RawAnnals, tags: *const RawTag, count: usize);
    fn crustacean_annals_enter_metacluster(annals: *mut RawAnnals) -> *mut RawOperation;
    fn crustacean_annals_conclude(annals: *mut RawAnnals);
}

pub struct FlowAnnals {
    host: FlowHost,
    raw: *mut RawAnnals,
}

pub fn recollection(raw: *mut RawAnnals) -> Recollection<FlowAnnals> {
    let host = FlowHost { id: [0, 0] };
    Recollection {
        annals: Rc::new(FlowAnnals { host, raw }),
    }
}

impl FlowAnnals {
    fn rows(&self) -> FlowRows {
        FlowRows::new(unsafe { crustacean_annals_store(self.raw) })
    }
}

impl Drop for FlowAnnals {
    fn drop(&mut self) {
        unsafe { crustacean_annals_drop(self.raw) };
    }
}

impl Annals for FlowAnnals {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn regions(&self) -> Regions {
        let raw = unsafe { crustacean_annals_regions(self.raw) };
        Regions {
            primary: Locality(raw.primary),
            secondary: Locality(raw.secondary),
        }
    }

    fn committed(&self) -> Version {
        Version(unsafe { crustacean_annals_committed(self.raw) })
    }

    fn observe(&self, Vantage { regions, committed }: Vantage) {
        let raw = RawRegions {
            primary: regions.primary.0,
            secondary: regions.secondary.0,
        };
        unsafe { crustacean_annals_observe(self.raw, raw, committed.0) };
    }

    fn relocation(&self) -> Operation<()> {
        finished(unsafe { crustacean_annals_relocation(self.raw) })
    }

    fn open(&self) -> Result<(), Fault> {
        unsafe { crustacean_annals_open(self.raw) }.finished()
    }

    fn read(&self, key: &'static [u8]) -> Operation<Option<Bytes>> {
        self.rows().read(key)
    }

    fn scan(&self, range: &KeyRange) -> Operation<Vec<Row>> {
        let row = |row: crustacean_storage::table::Row| Row {
            key: row.key,
            value: row.value,
        };
        self.rows()
            .scan(range, EVERYTHING)
            .map_ok(move |rows| rows.into_iter().map(row).collect())
            .boxed_local()
    }

    fn elapsed(&self) -> f64 {
        unsafe { crustacean_annals_elapsed(self.raw) }
    }

    fn end(&self) -> Version {
        Version(unsafe { crustacean_annals_end(self.raw) })
    }

    fn gap(&self) -> i64 {
        unsafe { crustacean_annals_gap(self.raw) }
    }

    fn settle(&self, bounds: Bounds) {
        let raw = RawBounds {
            has_epoch: i32::from(bounds.epoch.is_some()),
            epoch: bounds.epoch.unwrap_or_default(),
            end: bounds.end.0,
            next: bounds.next.0,
        };
        unsafe { crustacean_annals_settle(self.raw, raw) };
    }

    fn configure(&self) -> Operation<()> {
        finished(unsafe { crustacean_annals_configure(self.raw) })
    }

    fn populate(&self, domiciles: &[Domicile]) {
        let raw: Vec<RawDomicile> = domiciles.iter().map(RawDomicile::from).collect();
        unsafe { crustacean_annals_populate(self.raw, raw.as_ptr(), raw.len()) };
    }

    fn mandate(&self) -> Result<Mandate, Fault> {
        let mut raw = RawMandate::default();
        unsafe { crustacean_annals_mandate(self.raw, &raw mut raw) }.finished()?;
        Ok(Mandate::from(raw))
    }

    fn list(&self, tags: &[Tag]) {
        let raw: Vec<RawTag> = tags.iter().copied().map(RawTag::from).collect();
        unsafe { crustacean_annals_list(self.raw, raw.as_ptr(), raw.len()) };
    }

    fn enter_metacluster(&self) -> Operation<()> {
        finished(unsafe { crustacean_annals_enter_metacluster(self.raw) })
    }

    fn conclude(&self) {
        unsafe { crustacean_annals_conclude(self.raw) };
    }
}
