mod land;

use bytes::Bytes;
use crustacean_backup::database::Transaction;
use crustacean_core::{error::ErrorCode, tuple};
use crustacean_metacluster::{
    cluster::{ClusterEntry, ClusterState, ClusterUsage},
    cluster_registration::{Application, ClusterName, Registering},
    cluster_removal::{Notice, Removal, Removing, Rigor, Vantage},
    directory::clusters,
    foundation::{Charter, ModeCheck, Verdict, dissolve, found},
    ledger::{Ledger, Occupant},
    metadata::{active_restore_id, cluster_connection, cluster_entry, registration_tombstone},
    office::Territory,
};
use crustacean_runtime::fault::Fault;
use crustacean_tenancy::{
    book::Span,
    creation::IdPrefix,
    deed::Candour,
    kind::REGISTRATION,
    registration::{ClusterKind, Registration, RegistrationEntry},
    stored::{storable, stored},
};
use crustacean_wire::uid::Uid;
use futures::{FutureExt, executor::block_on};
use land::{Land, Shelf, id, text};

const MODE: &[u8] = b"\xff/conf/tenant_mode";
const PREFIX: &[u8] = b"\xff/tenant/idPrefix";
const LAST_ID: &[u8] = b"\xff/tenant/lastId";
const METACLUSTER: Uid = id(101);

fn code<T: std::fmt::Debug>(outcome: Result<T, Fault>) -> ErrorCode {
    outcome.expect_err("a refusal").code
}

fn charter(mode_check: ModeCheck) -> Charter {
    Charter {
        name: ClusterName::new(text("meta")).unwrap(),
        prefix: IdPrefix::new(2).unwrap(),
        mode_check,
    }
}

fn create(land: &Land, mode_check: ModeCheck) -> Result<Verdict, Fault> {
    block_on(found(land.apart(), charter(mode_check)))
}

fn refused(complaint: &str) -> Result<Verdict, Fault> {
    Ok(Verdict::Refused(complaint.into()))
}

fn founded() -> Land {
    let land = Land::default();
    let verdict = create(&land, ModeCheck::Required).unwrap();
    assert_eq!(verdict, Verdict::Founded);
    land
}

fn application(tenant_groups: i32) -> Application {
    Application {
        name: ClusterName::new(text("east")).unwrap(),
        connection: text("east:id@1.1.1.1:1"),
        capacity: ClusterUsage { tenant_groups },
    }
}

fn register(land: &Land, tenant_groups: i32) -> Result<(), Fault> {
    block_on(Registering::new(land.apart(), application(tenant_groups), 10).run())
}

fn remove(land: &Land, vantage: Vantage, rigor: Rigor) -> Result<Notice, Fault> {
    let removal = Removal {
        name: text("east"),
        rigor,
        patience: 15.0,
        batch: 1,
        suspect: None,
    };
    block_on(Removing::new(land.apart(), removal).run(vantage))
}

fn registration(shelf: &Shelf) -> Option<Registration> {
    let entry = shelf.row(REGISTRATION)?;
    let entry: RegistrationEntry = stored(&entry).unwrap();
    Some(entry.try_into().unwrap())
}

fn known(land: &Land) -> Option<ClusterEntry> {
    let entry = land.management().row(&cluster_entry(b"east"))?;
    Some(stored(&entry).unwrap())
}

fn keys(shelf: &Shelf, prefix: &str) -> usize {
    let keys = shelf.keys().into_iter();
    keys.filter(|key| key.starts_with(prefix.as_bytes()))
        .count()
}

fn occupy(land: &Land) {
    let entry = known(land).unwrap();
    let draft = land.management().draft(land.fate());
    let ledger = Ledger(&draft);
    let occupied = ClusterEntry {
        allocated: ClusterUsage { tenant_groups: 2 },
        ..entry.clone()
    };
    ledger.revise(b"east", &entry, &occupied).unwrap();
    let occupants = [
        Occupant::Settled { name: b"a", id: 7 },
        Occupant::Settled { name: b"b", id: 8 },
        Occupant::Awaited { name: b"c" },
    ];
    for occupant in occupants {
        ledger.admit(b"east", occupant).unwrap();
    }
    ledger
        .admit(b"west", Occupant::Settled { name: b"d", id: 9 })
        .unwrap();
    ledger.add_tenants(b"east", 2).unwrap();
    ledger.admit_group(b"east", b"g").unwrap();
    ledger.admit_group(b"east", b"h").unwrap();
    block_on(draft.commit()).unwrap();
    let shelf = land.management();
    shelf.put(
        b"tenant/count",
        Bytes::copy_from_slice(&3_i64.to_le_bytes()),
    );
    shelf.put(b"tenant/lastId", tuple::of_integer((2 << 48) + 9));
    for tenant in [7_i64, 8, 9] {
        let key = [b"tenant/map/", &tenant.to_be_bytes()[..]].concat();
        shelf.put(&key, text("entry"));
    }
    for name in ["a", "b", "c", "d"] {
        let key = [b"tenant/nameIndex/", &tuple::bytes(name.as_bytes())[..]].concat();
        shelf.put(&key, text("id"));
    }
    shelf.put(b"tenant/tenantGroup/map/g", text("entry"));
    let member = [tuple::bytes(b"g"), tuple::of_integer(7)].concat();
    let member = [b"tenant/tenantGroup/tenantIndex/", &member[..]].concat();
    shelf.put(&member, Bytes::new());
}

#[test]
fn a_metacluster_is_created_once() {
    let land = founded();
    let known = Registration::of_management(text("meta"), METACLUSTER);
    assert_eq!(registration(land.management()), Some(known));
    assert_eq!(land.management().row(PREFIX), Some(tuple::of_integer(2)));
    assert_eq!(land.candour(), [Candour::Honest]);
    assert_eq!(
        create(&land, ModeCheck::Required),
        refused("cluster is already registered as a metacluster named `meta'")
    );
}

#[test]
fn an_uncertain_creation_keeps_its_id() {
    let land = Land::default();
    land.fate().doubt_commits(1);
    assert_eq!(create(&land, ModeCheck::Omitted), Ok(Verdict::Founded));
    let known = registration(land.management()).unwrap();
    assert_eq!(known.metacluster_id, METACLUSTER);
    assert_eq!(land.candour().len(), 1);
}

#[test]
fn a_data_cluster_founds_no_metacluster() {
    let land = Land::default();
    let known = Registration::of_management(text("meta"), METACLUSTER);
    let known = known.into_data_cluster(Bytes::from_static(b"e\x01"), id(4));
    land.management().register(known.unwrap());
    assert_eq!(
        create(&land, ModeCheck::Omitted),
        refused("cluster is already registered as a data cluster named `e\\x01'")
    );
}

#[test]
fn a_metacluster_needs_disabled_tenants() {
    let land = Land::default();
    let complaints = ["1", "2"].map(|mode| {
        land.management().put(MODE, text(mode));
        create(&land, ModeCheck::Required)
    });
    let complaint = |mode: &str| {
        refused(&format!(
            "cluster is configured with tenant mode `{mode}' when tenants should be disabled"
        ))
    };
    assert_eq!(
        complaints,
        [
            complaint("optional_experimental"),
            complaint("required_experimental")
        ]
    );
    assert_eq!(create(&land, ModeCheck::Omitted), Ok(Verdict::Founded));
}

#[test]
fn a_metacluster_needs_an_empty_cluster_and_a_proper_name() {
    let land = Land::default();
    land.management().put(b"a", text("b"));
    let crowded = create(&land, ModeCheck::Required);
    assert_eq!(code(crowded), ErrorCode::CLUSTER_NOT_EMPTY);
    let reserved = ClusterName::new(Bytes::from_static(b"\xffa"));
    assert_eq!(code(reserved), ErrorCode::INVALID_CLUSTER_NAME);
    assert!(IdPrefix::new(32767).is_ok());
    assert!([-1, 32768].map(IdPrefix::new).iter().all(Result::is_err));
}

#[test]
fn a_metacluster_is_dissolved_with_its_history() {
    let land = founded();
    for key in [
        "count",
        "lastId",
        "tombstones/a",
        "tombstoneCleanup",
        "lastModification",
    ] {
        let key = format!("tenant/{key}");
        land.management().put(key.as_bytes(), text("a"));
    }
    land.fate().doubt_commits(1);
    block_on(dissolve(land.apart())).unwrap();
    assert_eq!(land.management().keys(), [PREFIX]);
    let again = block_on(dissolve(land.apart()));
    assert_eq!(code(again), ErrorCode::INVALID_METACLUSTER_OPERATION);
}

#[test]
fn a_metacluster_with_a_data_cluster_is_not_dissolved() {
    let land = founded();
    register(&land, 3).unwrap();
    let kept = block_on(dissolve(land.apart()));
    assert_eq!(code(kept), ErrorCode::CLUSTER_NOT_EMPTY);
    assert!(registration(land.management()).is_some());
}

#[test]
fn a_data_cluster_is_registered_on_both_sides() {
    let land = founded();
    land.data().put(LAST_ID, tuple::of_integer(4));
    land.data().put(&active_restore_id(b"east"), text("a"));
    land.management()
        .put(&active_restore_id(b"east"), text("a"));
    register(&land, 3).unwrap();
    let entry = known(&land).unwrap();
    assert_eq!(entry.id, id(102));
    assert_eq!(entry.state, ClusterState::Ready as i32);
    assert_eq!(
        keys(land.management(), "metacluster/clusterCapacityIndex/"),
        1
    );
    assert_eq!(land.management().row(&active_restore_id(b"east")), None);
    let known = Registration::of_management(text("meta"), METACLUSTER);
    let known = known.into_data_cluster(text("east"), entry.id).unwrap();
    assert_eq!(registration(land.data()), Some(known));
    assert_eq!(land.data().keys().len(), 1);
    let again = register(&land, 3);
    assert_eq!(code(again), ErrorCode::CLUSTER_ALREADY_EXISTS);
}

#[test]
fn a_cluster_without_capacity_is_not_offered() {
    let land = founded();
    register(&land, 0).unwrap();
    assert_eq!(
        keys(land.management(), "metacluster/clusterCapacityIndex/"),
        0
    );
}

#[test]
fn an_uncertain_registration_keeps_its_id() {
    let land = founded();
    land.fate().doubt_commits(3);
    register(&land, 3).unwrap();
    let entry = known(&land).unwrap();
    assert_eq!(
        (entry.id, entry.state),
        (id(102), ClusterState::Ready as i32)
    );
}

#[test]
fn a_registration_is_taken_up_only_for_the_same_cluster() {
    let land = founded();
    register(&land, 3).unwrap();
    let entry = |state: ClusterState| ClusterEntry {
        state: state as i32,
        ..known(&land).unwrap()
    };
    let codes = [
        (ClusterState::Removing, 3),
        (ClusterState::Restoring, 3),
        (ClusterState::Registering, 4),
    ]
    .map(|(state, capacity)| {
        let entry = storable(&entry(state));
        land.management().put(&cluster_entry(b"east"), entry);
        code(register(&land, capacity))
    });
    assert_eq!(
        codes,
        [
            ErrorCode::CLUSTER_REMOVED,
            ErrorCode::CLUSTER_ALREADY_EXISTS,
            ErrorCode::CLUSTER_ALREADY_EXISTS
        ]
    );
    register(&land, 3).unwrap();
    assert_eq!(known(&land).unwrap().state, ClusterState::Ready as i32);
}

#[test]
fn a_cluster_with_contents_is_rolled_back() {
    let land = founded();
    land.data().put(b"a", text("b"));
    let crowded = register(&land, 3);
    assert_eq!(code(crowded), ErrorCode::CLUSTER_NOT_EMPTY);
    assert_eq!(known(&land), None);
    assert_eq!(land.management().row(&cluster_connection(b"east")), None);
    let barred = land.data().row(&registration_tombstone(id(102)));
    assert_eq!(barred, Some(Bytes::new()));
    let events = land.fate().events();
    let told = |name: &str| events.iter().any(|event| event == name);
    assert!(told("CannotRegisterClusterWithData") && told("RegisterClusterRolledBack"));
}

#[test]
fn a_foreign_data_cluster_is_not_registered() {
    let land = founded();
    let other = Registration::of_management(text("other"), id(5));
    let other = other.into_data_cluster(text("east"), id(6)).unwrap();
    land.data().register(other.clone());
    let foreign = register(&land, 3);
    assert_eq!(code(foreign), ErrorCode::CLUSTER_ALREADY_REGISTERED);
    assert_eq!(registration(land.data()), Some(other));
    assert_eq!(known(&land), None);
}

#[test]
fn an_abandoned_registration_begins_its_rollback() {
    let land = founded();
    land.data().silence();
    let mut registering = Registering::new(land.apart(), application(3), 10)
        .run()
        .boxed_local();
    assert!((&mut registering).now_or_never().is_none());
    assert_eq!(
        known(&land).unwrap().state,
        ClusterState::Registering as i32
    );
    drop(registering);
    assert_eq!(known(&land), None);
}

#[test]
fn an_abandoned_rollback_is_reported_as_failed() {
    let land = founded();
    land.data().silence();
    let mut registering = Registering::new(land.apart(), application(3), 10)
        .run()
        .boxed_local();
    assert!((&mut registering).now_or_never().is_none());
    land.management().silence();
    land.fate().events();
    drop(registering);
    assert_eq!(land.fate().events(), ["RegisterClusterRollbackFailed"]);
}

#[test]
fn an_occupied_cluster_leaves_only_by_force() {
    let land = founded();
    register(&land, 3).unwrap();
    occupy(&land);
    let careful = remove(&land, Vantage::Management, Rigor::Careful);
    assert_eq!(code(careful), ErrorCode::CLUSTER_NOT_EMPTY);
    let forced = remove(&land, Vantage::Management, Rigor::Forced);
    assert_eq!(forced, Ok(Notice::Delivered));
    let left = land.management();
    assert_eq!(keys(left, "metacluster/"), 1);
    assert_eq!(keys(left, "metacluster/dataCluster/tenantMap/"), 1);
    assert_eq!(keys(left, "tenant/map/"), 1);
    assert_eq!(keys(left, "tenant/nameIndex/"), 1);
    assert_eq!(keys(left, "tenant/tenantGroup/"), 0);
    let count = left.row(b"tenant/count").unwrap();
    assert_eq!(count[..], 1_i64.to_le_bytes());
    assert_eq!(registration(land.data()), None);
    let last = land.data().row(LAST_ID);
    assert_eq!(last, Some(tuple::of_integer((2 << 48) + 9)));
}

#[test]
fn a_later_or_foreign_last_id_is_kept() {
    let kept = [(2_i64 << 48) + 10, 3 << 48, 1 << 48].map(|last| {
        let land = founded();
        register(&land, 3).unwrap();
        occupy(&land);
        land.data().put(LAST_ID, tuple::of_integer(last));
        remove(&land, Vantage::Management, Rigor::Forced).unwrap();
        land.data().row(LAST_ID) == Some(tuple::of_integer(last))
    });
    assert_eq!(kept, [true; 3]);
}

#[test]
fn an_unanswering_cluster_is_removed_without_notice() {
    let land = founded();
    register(&land, 3).unwrap();
    land.data().silence();
    let removed = remove(&land, Vantage::Management, Rigor::Forced);
    assert_eq!(removed, Ok(Notice::Undelivered));
    assert_eq!(land.fate().pauses().last(), Some(&15.0));
    assert_eq!(known(&land), None);
    assert!(registration(land.data()).is_some());
}

#[test]
fn an_unknown_cluster_is_not_removed() {
    let land = founded();
    let unknown = remove(&land, Vantage::Management, Rigor::Forced);
    assert_eq!(code(unknown), ErrorCode::CLUSTER_NOT_FOUND);
}

#[test]
fn a_data_cluster_forgets_its_metacluster_by_force() {
    let land = founded();
    register(&land, 3).unwrap();
    let seen_from_data = land.reversed();
    let careful = remove(&seen_from_data, Vantage::Data, Rigor::Careful);
    assert_eq!(code(careful), ErrorCode::INVALID_METACLUSTER_OPERATION);
    let forgotten = remove(&seen_from_data, Vantage::Data, Rigor::Forced);
    assert_eq!(forgotten, Ok(Notice::Delivered));
    assert_eq!(land.data().keys(), [registration_tombstone(id(102))]);
    let again = remove(&seen_from_data, Vantage::Data, Rigor::Forced);
    assert_eq!(again, Ok(Notice::Delivered));
}

#[test]
fn only_the_named_data_cluster_forgets() {
    let land = founded();
    let management = remove(&land, Vantage::Data, Rigor::Forced);
    assert_eq!(code(management), ErrorCode::INVALID_METACLUSTER_OPERATION);
    let west = Registration::of_management(text("meta"), METACLUSTER);
    let west = west.into_data_cluster(text("west"), id(9)).unwrap();
    assert_eq!(west.kind, ClusterKind::Data);
    land.management().register(west);
    let misnamed = remove(&land, Vantage::Data, Rigor::Forced);
    assert_eq!(code(misnamed), ErrorCode::METACLUSTER_MISMATCH);
}

#[test]
fn a_list_between_swapped_names_is_refused_and_logged() {
    let land = founded();
    register(&land, 3).unwrap();
    let between = |begin, end| {
        let span = Span {
            begin: text(begin),
            end: text(end),
            rows: 9,
        };
        land.fate().events();
        let listed = block_on(clusters(land.management().draft(land.fate()), span));
        let count = listed
            .map(|listed| listed.len())
            .map_err(|fault| fault.code);
        (count, land.fate().events())
    };
    assert_eq!(between("a", "z"), (Ok(1), Vec::new()));
    let inverted = vec!["InvertedRange".to_owned()];
    assert_eq!(
        between("z", "a"),
        (Err(ErrorCode::INVERTED_RANGE), inverted)
    );
}
