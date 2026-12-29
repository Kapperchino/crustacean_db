use std::{ffi::c_void, ptr::null};

use crustacean_commit_proxy::{
    access::{RawAccess, Refusal, Split, is_admissible},
    catalog::{Catalog, Host, Location, Search},
    change::{Change, Touched},
    metadata::{Attendant, Viewer},
    pricing::{Charge, ClearCharges, ClearCost, WritePrice},
    scope::{Domain, Keyring},
    tenants::TenantIds,
    uid::Uid,
    world::Restores,
};
use crustacean_core::{interval::Interval, tag::Tag, version::Version};
use crustacean_exported::exported;
use crustacean_runtime::host::Host as _;

use crate::{
    host::FlowHost,
    memory::{Collector, Items, Span},
    metadata::{Applied, Batch, EncodedTag},
    mutation::RawMutation,
    restorations::FlowRestorations,
    store::Store,
    world::{FlowContact, FlowWorld, RawContact},
};

pub type FlowCatalog = Catalog<FlowWorld>;

#[repr(C)]
pub struct RawAttendant {
    opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_attendant_retire(
        attendant: *mut RawAttendant,
        tag: Items<EncodedTag>,
        version: i64,
    );
    fn crustacean_attendant_tenant_added(attendant: *mut RawAttendant, id: i64, name: Items<u8>);
    fn crustacean_attendant_tenants_removed(attendant: *mut RawAttendant, first: i64, end: i64);
    fn crustacean_attendant_restores(attendant: *mut RawAttendant) -> *const c_void;
}

pub struct FlowAttendant(pub *mut RawAttendant);

impl Attendant for FlowAttendant {
    fn retire(&self, tag: Tag, version: Version) {
        let tag = [tag.encoded()];
        unsafe { crustacean_attendant_retire(self.0, Items::from(tag.as_slice()), version.0) };
    }

    fn tenant_added(&self, id: i64, name: &[u8]) {
        unsafe { crustacean_attendant_tenant_added(self.0, id, Items::from(name)) };
    }

    fn tenants_removed(&self, ids: TenantIds) {
        let (first, end) = (ids.first.unwrap_or(i64::MAX), ids.end.unwrap_or(i64::MAX));
        unsafe { crustacean_attendant_tenants_removed(self.0, first, end) };
    }

    fn restores(&self) -> Option<&dyn Restores> {
        let restorations =
            unsafe { crustacean_attendant_restores(self.0) }.cast::<FlowRestorations>();
        let restorations = unsafe { restorations.as_ref() };
        restorations.map(|restorations| restorations as &dyn Restores)
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_catalog_create(
    store: *const Store,
    id: Uid,
) -> *mut FlowCatalog {
    let world = unsafe { FlowWorld::new(store, id.into()) };
    Box::into_raw(Box::new(Catalog::new(world)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_catalog_destroy(catalog: *mut FlowCatalog) {
    drop(unsafe { Box::from_raw(catalog) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_catalog_apply(
    catalog: *mut FlowCatalog,
    batch: Batch,
    attendant: *mut RawAttendant,
    version: i64,
) -> Applied {
    let viewer = Viewer::Proxy {
        catalog: unsafe { &mut *catalog },
        attendant: &FlowAttendant(attendant),
        version: Version(version),
    };
    unsafe { batch.apply(viewer) }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_catalog_tags(
    catalog: *const FlowCatalog,
    key: Items<u8>,
    tags: Collector<EncodedTag>,
) {
    let (catalog, key) = unsafe { (&*catalog, key.as_slice()) };
    tags.extend(catalog.shards.tags_at(key).iter().map(|tag| tag.encoded()));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_catalog_audience(
    catalog: *const FlowCatalog,
    mutation: &RawMutation,
    tags: Collector<EncodedTag>,
) {
    let (catalog, change) = unsafe { (&*catalog, mutation.as_change()) };
    tags.extend(catalog.audience(change).iter().map(|tag| tag.encoded()));
}

#[repr(C)]
pub struct RawCharge {
    server: Uid,
    cost: u64,
}

impl From<&Charge> for RawCharge {
    fn from(charge: &Charge) -> Self {
        Self {
            server: charge.server,
            cost: charge.cost,
        }
    }
}

#[repr(C)]
pub struct RawWritePrice {
    transaction: f64,
    write: f64,
    sample: f64,
}

impl From<RawWritePrice> for WritePrice {
    fn from(raw: RawWritePrice) -> Self {
        Self {
            transaction: raw.transaction,
            write: raw.write,
            sample: raw.sample,
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_catalog_charge_write(
    catalog: *const FlowCatalog,
    mutation: &RawMutation,
    price: RawWritePrice,
    charges: Collector<RawCharge>,
) {
    let price = WritePrice::from(price);
    let host = FlowHost { id: [0, 0] };
    if host.uniform() < price.odds() {
        let (catalog, change) = unsafe { (&*catalog, mutation.as_change()) };
        for team in catalog.sources(change) {
            charges.extend(price.charges(&team).iter().map(RawCharge::from));
        }
    }
}

#[repr(C)]
pub struct RawClearCost {
    mutation: i32,
    cost: u64,
}

impl From<&RawClearCost> for ClearCost {
    fn from(raw: &RawClearCost) -> Self {
        Self {
            mutation: raw.mutation,
            cost: raw.cost,
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_catalog_charge_clear(
    catalog: *const FlowCatalog,
    mutation: &RawMutation,
    index: i32,
    costs: Items<RawClearCost>,
    charges: Collector<RawCharge>,
) -> usize {
    let (catalog, change) = unsafe { (&*catalog, mutation.as_change()) };
    let costs: Vec<_> = unsafe { costs.as_slice() }
        .iter()
        .map(ClearCost::from)
        .collect();
    let clear = ClearCharges::new(index, &costs, &catalog.sources(change));
    charges.extend(clear.charges.iter().map(RawCharge::from));
    clear.used
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_catalog_backup_regions(
    catalog: *const FlowCatalog,
) -> usize {
    unsafe { &*catalog }.backups.regions()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_catalog_backups(
    catalog: *const FlowCatalog,
    mutation: &RawMutation,
    context: *mut c_void,
    visit: extern "C-unwind" fn(*mut c_void, Span, Items<Items<u8>>),
) {
    let (catalog, change) = unsafe { (&*catalog, mutation.as_change()) };
    let send = |interval: Interval, destinations: &mut dyn Iterator<Item = &[u8]>| {
        let destinations: Vec<_> = destinations.map(Items::from).collect();
        let destinations = Items::from(destinations.as_slice());
        visit(context, Span::from(interval), destinations);
    };
    match change.touched() {
        Touched::Key(key) => {
            let interval = Interval::new(key, key).expect("a key does not precede itself");
            let destinations = catalog.backups.at(key);
            send(interval, &mut destinations.iter().map(AsRef::as_ref));
        }
        Touched::Keys(interval) => {
            for clip in catalog.backups.clipped(interval) {
                send(clip.keys, &mut clip.value.iter().map(AsRef::as_ref));
            }
        }
        Touched::Nothing => {}
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_catalog_has_tenant(
    catalog: *const FlowCatalog,
    id: i64,
) -> i32 {
    i32::from(unsafe { &*catalog }.tenants.contains(id))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_catalog_is_without_tenants(
    catalog: *const FlowCatalog,
) -> i32 {
    i32::from(unsafe { &*catalog }.tenants.is_empty())
}

unsafe fn changes<'a>(mutations: &'a Items<RawMutation>) -> impl Iterator<Item = Change<'a>> {
    unsafe { mutations.as_slice() }
        .iter()
        .map(|mutation| unsafe { mutation.as_change() })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_catalog_admits(
    catalog: *const FlowCatalog,
    written: Items<i64>,
    mutations: Items<RawMutation>,
) -> i32 {
    let tenants = &unsafe { &*catalog }.tenants;
    let (written, changes) = unsafe { (written.as_slice(), changes(&mutations)) };
    i32::from(is_admissible(tenants, written, changes))
}

const ALLOWED: i32 = 0;
const UNKNOWN_OWNER: i32 = 1;
const CHANGES_TENANTS: i32 = 2;
const INVERTED_CLEAR: i32 = 3;

#[exported]
pub unsafe extern "C-unwind" fn crustacean_catalog_check_raw_access(
    catalog: *const FlowCatalog,
    mutations: Items<RawMutation>,
    tenants: Collector<i64>,
    context: *mut c_void,
    split: extern "C-unwind" fn(*mut c_void, usize, Items<Span>),
) -> i32 {
    let (catalog, changes) = unsafe { (&*catalog, changes(&mutations)) };
    match RawAccess::check(&catalog.tenants, changes) {
        Err(Refusal::UnknownOwner) => UNKNOWN_OWNER,
        Err(Refusal::ChangesTenants) => CHANGES_TENANTS,
        Err(Refusal::InvertedClear) => INVERTED_CLEAR,
        Ok(access) => {
            tenants.extend(access.tenants);
            for Split { position, clears } in &access.splits {
                let spans: Vec<_> = clears.iter().map(Interval::from).map(Span::from).collect();
                split(context, *position, Items::from(spans.as_slice()));
            }
            ALLOWED
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_catalog_tenant_is_restricted(
    catalog: *const FlowCatalog,
    id: i64,
) -> i32 {
    i32::from(unsafe { &*catalog }.tenants.is_restricted(id))
}

#[repr(C)]
pub struct RawHost {
    contact: *const RawContact,
    twin: *const RawContact,
    tag: EncodedTag,
}

impl From<&Host<FlowContact>> for RawHost {
    fn from(host: &Host<FlowContact>) -> Self {
        Self {
            contact: host.contact.as_ptr(),
            twin: host.twin.as_ref().map_or(null(), FlowContact::as_ptr),
            tag: host.tag.encoded(),
        }
    }
}

#[repr(C)]
pub struct RawVisitor {
    context: *mut c_void,
    visit: extern "C-unwind" fn(*mut c_void, Items<u8>, Items<u8>, Items<RawHost>),
}

impl RawVisitor {
    fn show(&self, locations: &[Location<FlowContact>]) {
        for location in locations {
            let hosts: Vec<_> = location.hosts.iter().map(RawHost::from).collect();
            (self.visit)(
                self.context,
                Items::from(location.begin.as_ref()),
                Items::from(location.end.as_ref()),
                Items::from(hosts.as_slice()),
            );
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_catalog_locate_containing(
    catalog: *const FlowCatalog,
    key: Items<u8>,
    visitor: RawVisitor,
) {
    let (catalog, key) = unsafe { (&*catalog, key.as_slice()) };
    visitor.show(&catalog.locate(Search::Containing(key)));
}

const SYSTEM_DOMAIN: i32 = 0;
const DEFAULT_DOMAIN: i32 = 1;
const TENANT_DOMAIN: i32 = 2;

#[repr(C)]
pub struct RawDomain {
    kind: i32,
    tenant: i64,
}

impl From<Domain> for RawDomain {
    fn from(domain: Domain) -> Self {
        let (kind, tenant) = match domain {
            Domain::System => (SYSTEM_DOMAIN, 0),
            Domain::Default => (DEFAULT_DOMAIN, 0),
            Domain::Tenant(id) => (TENANT_DOMAIN, id),
        };
        Self { kind, tenant }
    }
}

const SHARED_KEYRING: i32 = 1;

#[exported]
pub unsafe extern "C-unwind" fn crustacean_catalog_domain(
    catalog: *const FlowCatalog,
    mutation: &RawMutation,
    keyring: i32,
) -> RawDomain {
    let keyring = match keyring {
        SHARED_KEYRING => Keyring::Shared,
        _ => Keyring::PerTenant,
    };
    let (catalog, change) = unsafe { (&*catalog, mutation.as_change()) };
    Domain::of(change, &catalog.tenants, keyring).into()
}
