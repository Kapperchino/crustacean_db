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
    world::{Restore, Restores},
};
use crustacean_core::{interval::Interval, tag::Tag, version::Version};
use crustacean_exported::exported;
use crustacean_runtime::host::Host as _;

use crate::{
    host::FlowHost,
    memory::{Collector, Items, Span},
    metadata::{Applied, Batch, EncodedTag},
    mutation::RawMutation,
    store::Store,
    world::{FlowContact, FlowWorld, RawContact},
};

type FlowCatalog = Catalog<FlowWorld>;

#[repr(C)]
pub struct RawAttendant {
    opaque: [u8; 0],
}

#[repr(C)]
struct RawRestore {
    name: Items<u8>,
    begin: i64,
    end: i64,
    added_prefix: Items<u8>,
    removed_prefix: Items<u8>,
}

unsafe extern "C-unwind" {
    fn crustacean_attendant_retire(
        attendant: *mut RawAttendant,
        tag: Items<EncodedTag>,
        version: i64,
    );
    fn crustacean_attendant_tenant_added(attendant: *mut RawAttendant, id: i64, name: Items<u8>);
    fn crustacean_attendant_tenants_removed(attendant: *mut RawAttendant, first: i64, end: i64);
    fn crustacean_attendant_restores(attendant: *mut RawAttendant) -> i32;
    fn crustacean_attendant_advance(attendant: *mut RawAttendant, restore: RawRestore);
    fn crustacean_attendant_set_version(
        attendant: *mut RawAttendant,
        name: Items<u8>,
        key: Items<u8>,
        version: i64,
    );
    fn crustacean_attendant_clear_versions(
        attendant: *mut RawAttendant,
        name: Items<u8>,
        keys: Span,
    );
    fn crustacean_attendant_forget_between(
        attendant: *mut RawAttendant,
        first: Items<u8>,
        end: Items<u8>,
    );
    fn crustacean_attendant_forget_from(attendant: *mut RawAttendant, first: Items<u8>);
}

struct FlowAttendant(*mut RawAttendant);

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
        match unsafe { crustacean_attendant_restores(self.0) } {
            0 => None,
            _ => Some(self),
        }
    }
}

impl Restores for FlowAttendant {
    fn advance(&self, restore: Restore) {
        let restore = RawRestore {
            name: Items::from(restore.name),
            begin: restore.begin.0,
            end: restore.end.0,
            added_prefix: Items::from(restore.added_prefix),
            removed_prefix: Items::from(restore.removed_prefix),
        };
        unsafe { crustacean_attendant_advance(self.0, restore) };
    }

    fn set_version(&self, name: &[u8], key: &[u8], version: Version) {
        let (name, key) = (Items::from(name), Items::from(key));
        unsafe { crustacean_attendant_set_version(self.0, name, key, version.0) };
    }

    fn clear_versions(&self, name: &[u8], keys: Interval) {
        let (name, keys) = (Items::from(name), Span::from(keys));
        unsafe { crustacean_attendant_clear_versions(self.0, name, keys) };
    }

    fn forget(&self, first: &[u8], end: Option<&[u8]>) {
        let first = Items::from(first);
        match end.map(Items::from) {
            Some(end) => unsafe { crustacean_attendant_forget_between(self.0, first, end) },
            None => unsafe { crustacean_attendant_forget_from(self.0, first) },
        }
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
pub unsafe extern "C-unwind" fn crustacean_catalog_tenant(
    catalog: *const FlowCatalog,
    name: Items<u8>,
    id: Collector<i64>,
) {
    let (catalog, name) = unsafe { (&*catalog, name.as_slice()) };
    id.extend(catalog.tenants.id(name));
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

#[exported]
pub unsafe extern "C-unwind" fn crustacean_catalog_locate_before(
    catalog: *const FlowCatalog,
    key: Items<u8>,
    visitor: RawVisitor,
) {
    let (catalog, key) = unsafe { (&*catalog, key.as_slice()) };
    visitor.show(&catalog.locate(Search::Before(key)));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_catalog_locate_upwards(
    catalog: *const FlowCatalog,
    begin: Items<u8>,
    end: Items<u8>,
    limit: usize,
    visitor: RawVisitor,
) {
    let (catalog, begin, end) = unsafe { (&*catalog, begin.as_slice(), end.as_slice()) };
    visitor.show(&catalog.locate(Search::Upwards { begin, end, limit }));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_catalog_locate_downwards(
    catalog: *const FlowCatalog,
    begin: Items<u8>,
    end: Items<u8>,
    limit: usize,
    visitor: RawVisitor,
) {
    let (catalog, begin, end) = unsafe { (&*catalog, begin.as_slice(), end.as_slice()) };
    visitor.show(&catalog.locate(Search::Downwards { begin, end, limit }));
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
