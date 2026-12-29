mod land;

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, tuple};
use crustacean_metacluster::{
    cluster::{ClusterEntry, ClusterState, ClusterUsage},
    configuration::{Change, configure},
    creation::{Creating, Placement, Terms},
    groups::CapacityRule,
    ledger::Ledger,
    metadata::cluster_entry,
    removal::remove,
    renaming::rename,
    tenant::{AssignedTenant, Global, Setting, TenantState},
};
use crustacean_runtime::fault::Fault;
use crustacean_tenancy::{
    book::{Book, Handle, Local},
    creation::Limits,
    entry::{Cleanup, Latch, LockWish, TenantEntry},
    renaming::Renaming,
    stored::{storable, stored},
};
use futures::executor::block_on;
use land::{Land, id, text};

const LIMITS: Limits = Limits {
    tenants: 3,
    tombstone_versions: 100,
};
const MODE: &[u8] = b"\xff/conf/tenant_mode";
const CAPACITY_INDEX: &[u8] = b"metacluster/clusterCapacityIndex/";

struct Country(Land);

impl Country {
    fn founded() -> Self {
        let land = Land::founded();
        land.data().put(MODE, text("3"));
        land.management()
            .put(b"\xff/tenant/idPrefix", tuple::of_integer(2));
        let country = Self(land);
        country.settle(1, 5);
        country
    }

    fn settle(&self, allocated: i32, capacity: i32) {
        let known = self.usage();
        let entry = ClusterEntry {
            id: land::EAST,
            capacity: ClusterUsage {
                tenant_groups: capacity,
            },
            allocated: ClusterUsage {
                tenant_groups: allocated,
            },
            state: ClusterState::Ready as i32,
        };
        self.0
            .management()
            .put(&cluster_entry(b"east"), storable(&entry));
        self.0.management().remove(&capacity_key(known));
        if entry.has_capacity() {
            self.0
                .management()
                .put(&capacity_key(allocated), Bytes::new());
        }
    }

    fn afresh(&self) -> Land {
        let land = self.0.clone();
        land.depart();
        land
    }

    fn create(&self, tenant: AssignedTenant, placement: Placement) -> Result<(), Fault> {
        let terms = Terms {
            limits: LIMITS,
            candidates: 5,
            first_choice_delay: 1.0,
            availability_timeout: 10.0,
        };
        block_on(Creating::new(self.afresh(), tenant, placement, terms).run())
    }

    fn set(
        &self,
        name: &'static str,
        setting: &'static str,
        value: Option<Bytes>,
    ) -> Result<(), Fault> {
        let settings = vec![Setting {
            name: text(setting),
            value,
        }];
        let rule = CapacityRule::Binding;
        let change = Change::Settings { settings, rule };
        block_on(configure(self.afresh(), text(name), change))
    }

    fn lock(&self, name: &'static str, latch: Latch, holder: u64) -> Result<(), Fault> {
        let wish = LockWish {
            latch,
            id: id(holder),
        };
        block_on(configure(self.afresh(), text(name), Change::Lock(wish)))
    }

    fn rename(&self, from: &'static str, to: &'static str) -> Result<(), Fault> {
        let names = Renaming {
            from: text(from),
            to: text(to),
        };
        block_on(rename(self.afresh(), names, LIMITS))
    }

    fn remove(&self, tenant: Handle) -> Result<(), Fault> {
        block_on(remove(self.afresh(), tenant, LIMITS))
    }

    fn known(&self, name: &'static str) -> Option<AssignedTenant> {
        let book = Book::<_, Global>::of(&self.0.management().draft(self.0.fate()));
        block_on(book.perhaps(Handle::Name(text(name)))).unwrap()
    }

    fn settled(&self, name: &'static str) -> Option<TenantEntry> {
        let book = Book::<_, Local>::of(&self.0.data().draft(self.0.fate()));
        block_on(book.perhaps(Handle::Name(text(name)))).unwrap()
    }

    fn rewrite(&self, tenant: &AssignedTenant) {
        let key = [b"tenant/map/", &tenant.id.to_be_bytes()[..]].concat();
        self.0.management().put(&key, storable(tenant));
    }

    fn usage(&self) -> i32 {
        let entry = self.0.management().row(&cluster_entry(b"east")).unwrap();
        let entry: ClusterEntry = stored(&entry).unwrap();
        entry.allocated.tenant_groups
    }

    fn tenants(&self) -> i64 {
        let draft = self.0.management().draft(self.0.fate());
        block_on(Ledger(&draft).tenants_of(b"east")).unwrap()
    }

    fn places(&self, prefix: &'static str) -> Vec<Vec<u8>> {
        let keys = self.0.management().keys().into_iter();
        keys.filter_map(|key| key.strip_prefix(prefix.as_bytes()).map(<[u8]>::to_vec))
            .collect()
    }
}

fn capacity_key(allocated: i32) -> Bytes {
    let place = [tuple::of_integer(allocated.into()), tuple::bytes(b"east")].concat();
    [CAPACITY_INDEX, &place].concat().into()
}

fn place(parts: &[&[u8]], tenant: Option<i64>) -> Vec<u8> {
    let names = parts.iter().map(|part| tuple::bytes(part));
    let id = tenant.map(tuple::of_integer);
    names.chain(id).flatten().collect()
}

fn wanted(name: &'static str, group: Option<&'static str>) -> AssignedTenant {
    AssignedTenant {
        id: -1,
        name: text(name),
        state: TenantState::Ready,
        latch: Latch::Unlocked,
        holder: None,
        group: group.map(text),
        cluster: text("east"),
        revision: 0,
        destination: None,
        error: Bytes::new(),
    }
}

fn code<T: std::fmt::Debug>(outcome: Result<T, Fault>) -> ErrorCode {
    outcome.expect_err("a refusal").code
}

fn first() -> i64 {
    (2 << 48) + 1
}

#[test]
fn a_tenant_is_known_on_both_sides() {
    let country = Country::founded();
    country
        .create(wanted("a", None), Placement::Automatic)
        .unwrap();
    let known = country.known("a").unwrap();
    assert_eq!(known.id, first());
    assert_eq!(known.state, TenantState::Ready);
    assert_eq!(country.settled("a"), Some(known.local()));
    assert_eq!(country.usage(), 2);
    assert_eq!(country.tenants(), 1);
    assert_eq!(
        country.places("metacluster/dataCluster/tenantMap/"),
        [place(&[b"east", b"a"], Some(first()))]
    );
    assert_eq!(
        country.places("metacluster/clusterCapacityIndex/"),
        [capacity_key(2)[CAPACITY_INDEX.len()..].to_vec()]
    );
}

#[test]
fn a_group_is_counted_once() {
    let country = Country::founded();
    let placement = Placement::Requested;
    country.create(wanted("a", Some("g")), placement).unwrap();
    country.create(wanted("b", Some("g")), placement).unwrap();
    assert_eq!(country.usage(), 2);
    assert_eq!(country.tenants(), 2);
    assert_eq!(
        country.places("metacluster/dataCluster/tenantGroupMap/"),
        [place(&[b"east", b"g"], None)]
    );
    country.remove(Handle::Name(text("a"))).unwrap();
    assert_eq!(country.usage(), 2);
    country.remove(Handle::Name(text("b"))).unwrap();
    assert_eq!(country.usage(), 1);
    assert!(
        country
            .places("metacluster/dataCluster/tenantGroupMap/")
            .is_empty()
    );
    assert!(
        country
            .places("metacluster/dataCluster/tenantMap/")
            .is_empty()
    );
    assert_eq!((country.known("a"), country.settled("b")), (None, None));
}

#[test]
fn a_tenant_needs_room() {
    let country = Country::founded();
    country.settle(5, 5);
    let requested = country.create(wanted("a", None), Placement::Requested);
    assert_eq!(code(requested), ErrorCode::CLUSTER_NO_CAPACITY);
    let automatic = country.create(wanted("a", None), Placement::Automatic);
    assert_eq!(code(automatic), ErrorCode::METACLUSTER_NO_CAPACITY);
}

#[test]
fn a_cluster_holds_only_so_many_tenants() {
    let country = Country::founded();
    for name in ["a", "b", "c"] {
        country
            .create(wanted(name, Some("g")), Placement::Automatic)
            .unwrap();
    }
    let fourth = country.create(wanted("d", Some("g")), Placement::Automatic);
    assert_eq!(code(fourth), ErrorCode::CLUSTER_NO_CAPACITY);
    let renamed = country.rename("a", "e");
    assert_eq!(code(renamed), ErrorCode::CLUSTER_NO_CAPACITY);
}

#[test]
fn a_group_stays_on_its_cluster() {
    let country = Country::founded();
    country
        .create(wanted("a", Some("g")), Placement::Automatic)
        .unwrap();
    let elsewhere = AssignedTenant {
        cluster: text("west"),
        ..wanted("b", Some("g"))
    };
    let refused = country.create(elsewhere, Placement::Requested);
    assert_eq!(code(refused), ErrorCode::INVALID_TENANT_CONFIGURATION);
}

#[test]
fn an_interrupted_creation_is_taken_up_again() {
    let country = Country::founded();
    country
        .create(wanted("a", None), Placement::Automatic)
        .unwrap();
    let again = country.create(wanted("a", None), Placement::Automatic);
    assert_eq!(code(again), ErrorCode::TENANT_ALREADY_EXISTS);
    let known = country.known("a").unwrap();
    country.rewrite(&known.clone().in_state(TenantState::Registering));
    country
        .create(wanted("a", None), Placement::Automatic)
        .unwrap();
    assert_eq!(country.known("a"), Some(known));
    assert_eq!(country.tenants(), 1);
}

#[test]
fn an_id_beyond_its_burial_is_replaced() {
    let country = Country::founded();
    let cleanup = Cleanup {
        erased_through: first(),
        next_version: 100,
        next_id: first(),
    };
    country
        .0
        .data()
        .put(b"\xff/tenant/tombstoneCleanup", storable(&cleanup));
    country
        .create(wanted("a", Some("g")), Placement::Automatic)
        .unwrap();
    let known = country.known("a").unwrap();
    assert_eq!(known.id, first() + 1);
    assert_eq!(country.settled("a"), Some(known.local()));
    assert_eq!((country.usage(), country.tenants()), (2, 1));
    assert_eq!(
        country.places("metacluster/dataCluster/tenantMap/"),
        [place(&[b"east", b"a"], Some(first() + 1))]
    );
}

#[test]
fn a_tenant_changes_its_group() {
    let country = Country::founded();
    country
        .create(wanted("a", Some("g")), Placement::Automatic)
        .unwrap();
    country.set("a", "tenant_group", Some(text("h"))).unwrap();
    let known = country.known("a").unwrap();
    assert_eq!((known.group.clone(), known.revision), (Some(text("h")), 1));
    assert_eq!(known.state, TenantState::Ready);
    assert_eq!(country.settled("a"), Some(known.local()));
    assert_eq!(country.usage(), 2);
    country.set("a", "tenant_group", None).unwrap();
    assert_eq!(country.known("a").unwrap().group, None);
    assert_eq!(country.usage(), 2);
    country.set("a", "tenant_group", None).unwrap();
    assert_eq!(country.known("a").unwrap().revision, 2);
}

#[test]
fn a_tenant_stays_on_its_cluster() {
    let country = Country::founded();
    country
        .create(wanted("a", None), Placement::Automatic)
        .unwrap();
    let refused = ErrorCode::INVALID_TENANT_CONFIGURATION;
    let moved = country.set("a", "assigned_cluster", Some(text("west")));
    assert_eq!(code(moved), refused);
    assert_eq!(code(country.set("a", "colour", None)), refused);
    country
        .set("a", "assigned_cluster", Some(text("east")))
        .unwrap();
    assert_eq!(country.known("a").unwrap().revision, 0);
}

#[test]
fn a_lock_reaches_both_sides() {
    let country = Country::founded();
    country
        .create(wanted("a", None), Placement::Automatic)
        .unwrap();
    country.lock("a", Latch::ReadOnly, 4).unwrap();
    assert_eq!(country.settled("a").unwrap().holder, Some(id(4)));
    let other = country.lock("a", Latch::Unlocked, 5);
    assert_eq!(code(other), ErrorCode::TENANT_LOCKED);
    country.lock("a", Latch::Unlocked, 4).unwrap();
    assert_eq!(country.settled("a").unwrap().holder, None);
}

#[test]
fn a_lock_already_held_changes_nothing() {
    let country = Country::founded();
    country
        .create(wanted("a", None), Placement::Automatic)
        .unwrap();
    country.lock("a", Latch::ReadOnly, 4).unwrap();
    let held = country.known("a").unwrap();
    assert_eq!((held.latch, held.revision), (Latch::ReadOnly, 1));
    country.lock("a", Latch::ReadOnly, 4).unwrap();
    assert_eq!(country.known("a").unwrap(), held);
    country.lock("a", Latch::Locked, 4).unwrap();
    let tightened = country.known("a").unwrap();
    assert_eq!((tightened.latch, tightened.revision), (Latch::Locked, 2));
    assert_eq!(country.settled("a").unwrap().latch, Latch::Locked);
}

#[test]
fn a_tenant_locked_by_another_stays_as_it_is() {
    let country = Country::founded();
    country
        .create(wanted("a", None), Placement::Automatic)
        .unwrap();
    country.lock("a", Latch::ReadOnly, 4).unwrap();
    let held = country.known("a").unwrap();
    let refused = [Latch::ReadOnly, Latch::Locked, Latch::Unlocked]
        .map(|latch| code(country.lock("a", latch, 5)));
    assert_eq!(refused, [ErrorCode::TENANT_LOCKED; 3]);
    assert_eq!(country.known("a").unwrap(), held);
    assert_eq!(
        code(country.lock("b", Latch::Locked, 4)),
        ErrorCode::TENANT_NOT_FOUND
    );
}

#[test]
fn only_an_open_tenant_is_locked() {
    let country = Country::founded();
    country
        .create(wanted("a", None), Placement::Automatic)
        .unwrap();
    let known = country.known("a").unwrap();
    let closed = [
        TenantState::Registering,
        TenantState::Removing,
        TenantState::Renaming,
        TenantState::Failed,
    ];
    let refused = closed.map(|state| {
        country.rewrite(&known.clone().in_state(state));
        code(country.lock("a", Latch::Locked, 4))
    });
    assert_eq!(refused, [ErrorCode::INVALID_TENANT_STATE; 4]);
    country.rewrite(&known.in_state(TenantState::UpdatingConfiguration));
    country.lock("a", Latch::Locked, 4).unwrap();
    assert_eq!(country.known("a").unwrap().state, TenantState::Ready);
}

#[test]
fn a_silent_cluster_is_given_up_after_the_timeout() {
    let country = Country::founded();
    country.0.data().silence();
    let refused = country.create(wanted("a", None), Placement::Automatic);
    assert_eq!(code(refused), ErrorCode::TRANSACTION_TOO_OLD);
    assert_eq!(country.0.fate().pauses(), [1.0, 10.0]);
    assert_eq!(country.known("a"), None);
    assert_eq!(country.tenants(), 0);
}

#[test]
fn a_tenant_is_renamed_on_both_sides() {
    let country = Country::founded();
    country
        .create(wanted("a", None), Placement::Automatic)
        .unwrap();
    country
        .create(wanted("b", None), Placement::Automatic)
        .unwrap();
    let taken = ErrorCode::TENANT_ALREADY_EXISTS;
    assert_eq!(code(country.rename("a", "b")), taken);
    assert_eq!(code(country.rename("a", "a")), taken);
    country.rename("a", "c").unwrap();
    let known = country.known("c").unwrap();
    assert_eq!((known.revision, known.destination.clone()), (1, None));
    assert_eq!(country.settled("c"), Some(known.local()));
    assert_eq!((country.known("a"), country.settled("a")), (None, None));
    assert_eq!(
        country.places("metacluster/dataCluster/tenantMap/"),
        [
            place(&[b"east", b"b"], Some(first() + 1)),
            place(&[b"east", b"c"], Some(first())),
        ]
    );
}

#[test]
fn only_an_empty_tenant_is_removed() {
    let country = Country::founded();
    country
        .create(wanted("a", None), Placement::Automatic)
        .unwrap();
    let key = [&first().to_be_bytes()[..], b"key"].concat();
    country.0.data().put(&key, text("value"));
    let refused = country.remove(Handle::Id(first()));
    assert_eq!(code(refused), ErrorCode::TENANT_NOT_EMPTY);
    assert_eq!(country.known("a").unwrap().state, TenantState::Ready);
    country.0.data().remove(&key);
    country.remove(Handle::Id(first())).unwrap();
    let missing = country.remove(Handle::Name(text("a")));
    assert_eq!(code(missing), ErrorCode::TENANT_NOT_FOUND);
}
