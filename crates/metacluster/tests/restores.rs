mod land;

use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, tuple};
use crustacean_metacluster::{
    cluster::{ClusterEntry, ClusterState},
    cluster_restore::{Authority, Effect, Joining, PrefixReuse, Restoration, Restoring},
    metadata::{active_restore_id, cluster_entry},
    office::Territory,
    tenant::{AssignedTenant, TenantState},
};
use crustacean_runtime::fault::Fault;
use crustacean_tenancy::{
    creation::Limits,
    entry::{Latch, TenantEntry},
    kind::REGISTRATION,
    registration::{Registration, RegistrationEntry},
    stored::{storable, stored},
};
use futures::executor::block_on;
use land::{EAST, Land, METACLUSTER, Shelf, id, text};

const PREFIX: i64 = 2 << 48;

struct Restored {
    outcome: Result<(), Fault>,
    messages: Vec<String>,
}

fn plan(authority: Authority) -> Restoration {
    Restoration {
        name: text("east"),
        connection: text("east:id@2.2.2.2:2"),
        authority,
        effect: Effect::Applied,
        joining: Joining::Matching,
        reuse: PrefixReuse::Refused,
        batch: 2,
        limits: Limits {
            tenants: 3,
            tombstone_versions: 100,
        },
    }
}

fn restore(land: &Land, plan: Restoration) -> Restored {
    let messages = Rc::new(RefCell::new(Vec::new()));
    let told = messages.clone();
    let tell = move |message: &str| told.borrow_mut().push(message.to_owned());
    let outcome = block_on(Restoring::new(land.apart(), plan, tell).run());
    Restored {
        outcome,
        messages: messages.take(),
    }
}

fn local(number: i64, name: &'static str) -> TenantEntry {
    TenantEntry {
        id: PREFIX + number,
        name: text(name),
        latch: Latch::Unlocked,
        holder: None,
        group: None,
        revision: 0,
    }
}

fn assigned(number: i64, name: &'static str) -> AssignedTenant {
    AssignedTenant::adopted(local(number, name), text("east"))
}

fn space(prefix: &str, place: &str, rest: &[u8]) -> Vec<u8> {
    [prefix.as_bytes(), place.as_bytes(), rest].concat()
}

fn settle(land: &Land, tenant: &TenantEntry) {
    let shelf = land.data();
    let entry = [b"\xff/tenant/map/", &tenant.id.to_be_bytes()[..]].concat();
    shelf.put(&entry, storable(tenant));
    let name = [b"\xff/tenant/nameIndex/", &tuple::bytes(&tenant.name)[..]];
    shelf.put(&name.concat(), tuple::of_integer(tenant.id));
}

fn assign(land: &Land, tenant: &AssignedTenant) {
    let shelf = land.management();
    let entry = space("tenant/", "map/", &tenant.id.to_be_bytes());
    shelf.put(&entry, storable(tenant));
    let name = space("tenant/", "nameIndex/", &tuple::bytes(&tenant.name));
    shelf.put(&name, tuple::of_integer(tenant.id));
}

fn residents(land: &Land) -> Vec<TenantEntry> {
    let shelf = land.data();
    let keys = shelf.keys().into_iter();
    keys.filter(|key| key.starts_with(b"\xff/tenant/map/"))
        .map(|key| stored(&shelf.row(&key).unwrap()).unwrap())
        .collect()
}

fn roll(land: &Land) -> Vec<AssignedTenant> {
    let shelf = land.management();
    let keys = shelf.keys().into_iter();
    keys.filter(|key| key.starts_with(b"tenant/map/"))
        .map(|key| stored(&shelf.row(&key).unwrap()).unwrap())
        .collect()
}

fn cluster(land: &Land) -> ClusterEntry {
    stored(&land.management().row(&cluster_entry(b"east")).unwrap()).unwrap()
}

fn last_id(shelf: &Shelf, key: &[u8]) -> Option<i64> {
    shelf.row(key).and_then(|last| tuple::integer(&last))
}

fn refusal(restored: Restored) -> ErrorCode {
    restored.outcome.expect_err("a refusal").code
}

fn known() -> Land {
    let land = Land::founded();
    land.management()
        .put(b"tenant/lastId", tuple::of_integer(PREFIX + 9));
    land
}

fn lone() -> Land {
    let land = Land::default();
    let metacluster = Registration::of_management(text("meta"), METACLUSTER);
    land.management().register(metacluster);
    land.management()
        .put(b"\xff/tenant/idPrefix", tuple::of_integer(2));
    land
}

#[test]
fn a_known_cluster_follows_its_metacluster() {
    let land = known();
    let swapped = [assigned(1, "a"), assigned(2, "b")];
    let grouped = AssignedTenant {
        group: Some(text("g")),
        revision: 4,
        ..assigned(3, "c")
    };
    let moved = AssignedTenant {
        cluster: text("west"),
        ..assigned(4, "d")
    };
    let lost = assigned(5, "e");
    let unfinished = assigned(6, "f").in_state(TenantState::Registering);
    for tenant in swapped.iter().chain([&grouped, &moved, &lost, &unfinished]) {
        assign(&land, tenant);
    }
    let old = [
        local(1, "b"),
        local(2, "a"),
        local(3, "c"),
        local(4, "d"),
        local(7, "h"),
    ];
    for tenant in &old {
        settle(&land, tenant);
    }
    let plan = Restoration {
        limits: Limits {
            tenants: 9,
            tombstone_versions: 100,
        },
        ..plan(Authority::ManagementCluster)
    };
    let restored = restore(&land, plan);
    assert_eq!(restored.outcome, Ok(()));
    assert_eq!(
        restored.messages,
        ["The metacluster has 1 tenants that are missing in the restored data cluster"]
    );
    let kept = [local(1, "a"), local(2, "b"), grouped.local()];
    assert_eq!(residents(&land), kept);
    let failed: Vec<_> = roll(&land)
        .into_iter()
        .filter(|tenant| tenant.state == TenantState::Failed)
        .map(|tenant| tenant.id)
        .collect();
    assert_eq!(failed, [lost.id]);
    assert_eq!(cluster(&land).state, ClusterState::Ready as i32);
    assert_eq!(
        last_id(land.data(), b"\xff/tenant/lastId"),
        Some(PREFIX + 9)
    );
    let claims =
        [land.management(), land.data()].map(|shelf| shelf.row(&active_restore_id(b"east")));
    assert_eq!(claims, [None, None]);
}

#[test]
fn a_rehearsal_only_tells_what_would_change() {
    let land = known();
    assign(&land, &assigned(1, "a"));
    assign(&land, &assigned(2, "b"));
    settle(&land, &local(2, "c"));
    settle(&land, &local(7, "h"));
    let before = [land.management().keys(), land.data().keys()];
    let rehearsed = restore(
        &land,
        Restoration {
            effect: Effect::Rehearsed,
            ..plan(Authority::ManagementCluster)
        },
    );
    assert_eq!(rehearsed.outcome, Ok(()));
    let mut messages = rehearsed.messages;
    messages.sort();
    assert_eq!(
        messages,
        [
            format!(
                "Delete missing tenant `h' with ID {} on data cluster",
                PREFIX + 7
            ),
            format!(
                "Rename tenant `c' with ID {} to `b' on data cluster",
                PREFIX + 2
            ),
            format!(
                "The tenant `a' with ID {} is missing on the data cluster",
                PREFIX + 1
            ),
        ]
    );
    assert_eq!([land.management().keys(), land.data().keys()], before);
}

#[test]
fn a_foreign_cluster_joins_only_by_force() {
    let foreign = |joining| {
        let land = known();
        let other = Registration::of_management(text("other"), id(5));
        let other = other.into_data_cluster(text("east"), id(6)).unwrap();
        land.data().register(other);
        let plan = Restoration {
            joining,
            ..plan(Authority::ManagementCluster)
        };
        let outcome = restore(&land, plan).outcome;
        let entry = land.data().row(REGISTRATION).unwrap();
        let entry: RegistrationEntry = stored(&entry).unwrap();
        (outcome.map_err(|fault| fault.code), entry.metacluster_name)
    };
    let refused = Err(ErrorCode::CLUSTER_ALREADY_REGISTERED);
    assert_eq!(foreign(Joining::Matching), (refused, text("other")));
    assert_eq!(foreign(Joining::Forced), (Ok(()), text("meta")));
}

#[test]
fn an_unregistered_cluster_is_no_known_data_cluster() {
    let land = known();
    land.data().remove(REGISTRATION);
    let restored = restore(&land, plan(Authority::ManagementCluster));
    assert_eq!(refusal(restored), ErrorCode::INVALID_DATA_CLUSTER);
}

#[test]
fn a_metacluster_is_filled_from_a_data_cluster() {
    let land = lone();
    let grouped = |number, name| TenantEntry {
        group: Some(text("g")),
        ..local(number, name)
    };
    let tenants = [local(1, "a"), grouped(2, "b"), grouped(3, "c")];
    for tenant in &tenants {
        settle(&land, tenant);
    }
    let restored = restore(&land, plan(Authority::DataCluster));
    assert_eq!((restored.outcome, restored.messages), (Ok(()), Vec::new()));
    let expected = tenants.map(|tenant| AssignedTenant::adopted(tenant, text("east")));
    assert_eq!(roll(&land), expected);
    let entry = cluster(&land);
    assert_eq!(
        (entry.state, entry.allocated.tenant_groups),
        (ClusterState::Ready as i32, 2)
    );
    let count = land.management().row(b"tenant/count").unwrap();
    assert_eq!(count, Bytes::copy_from_slice(&3_i64.to_le_bytes()));
    let last = last_id(land.management(), b"tenant/lastId");
    assert_eq!(last, Some(PREFIX + 3));
    assert_eq!(
        last_id(land.data(), b"\xff/tenant/lastId"),
        Some(PREFIX + 3)
    );
    let entry: RegistrationEntry = stored(&land.data().row(REGISTRATION).unwrap()).unwrap();
    assert_eq!((entry.name, entry.id), (text("east"), cluster(&land).id));
}

#[test]
fn a_shared_id_prefix_needs_force() {
    let shared = |reuse| {
        let land = lone();
        land.data()
            .put(b"\xff/tenant/lastId", tuple::of_integer(PREFIX + 5));
        settle(&land, &local(1, "a"));
        let plan = Restoration {
            reuse,
            ..plan(Authority::DataCluster)
        };
        let restored = restore(&land, plan);
        let last = last_id(land.management(), b"tenant/lastId");
        let outcome = restored.outcome.map_err(|fault| fault.code);
        (outcome, last, restored.messages.len())
    };
    let refused = Err(ErrorCode::INVALID_METACLUSTER_CONFIGURATION);
    assert_eq!(shared(PrefixReuse::Refused), (refused, None, 1));
    assert_eq!(shared(PrefixReuse::Forced), (Ok(()), Some(PREFIX + 5), 0));
}

#[test]
fn a_present_cluster_is_not_filled_again() {
    let land = known();
    let restored = restore(&land, plan(Authority::DataCluster));
    assert_eq!(refusal(restored), ErrorCode::CLUSTER_ALREADY_EXISTS);
    assert_eq!(cluster(&land).id, EAST);
    assert_eq!(land.fate().events(), ["RestoredClusterAlreadyExists"]);
}

#[test]
fn a_taken_name_ends_the_filling() {
    let land = lone();
    settle(&land, &local(1, "a"));
    let elsewhere = AssignedTenant {
        cluster: text("west"),
        ..assigned(8, "a")
    };
    assign(&land, &elsewhere);
    let restored = restore(&land, plan(Authority::DataCluster));
    assert_eq!(
        restored.messages,
        ["The tenant `a' already exists on cluster `west'"]
    );
    assert_eq!(refusal(restored), ErrorCode::TENANT_ALREADY_EXISTS);
}
