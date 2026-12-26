mod town;

use std::collections::BTreeSet;

use bytes::Bytes;
use crustacean_backup::{database::Privilege, uid::Uid};
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, successor},
    version::Version,
};
use crustacean_management::{
    exclusion::{
        Exclusion, Order, Patience, Route, Subject, Verdict, all_servers, await_exclusion,
        exclude_everywhere, include,
    },
    feed::{self, Change},
    lock,
    maintenance::{self, Manner, Scope},
    replication::await_replication,
    staff::{self, Class},
};
use crustacean_runtime::fault::Fault;
use futures::{FutureExt, executor::block_on};
use town::{Town, address};

const LOCK: &[u8] = b"\xff/dbLocked";
const ZONE: &[u8] = b"\xff\x02/healthyZone";

fn text(contents: &[u8]) -> Vec<u8> {
    [&(contents.len() as u32).to_le_bytes(), contents].concat()
}

#[test]
fn a_lock_belongs_to_its_holder() {
    let town = Town::with(&[]);
    town.refuse_commits(1);
    let (ours, theirs) = (Uid([1, 2]), Uid([3, 4]));
    let locked = Err(Fault::genuine(ErrorCode::DATABASE_LOCKED));
    block_on(async {
        assert_eq!(lock::unlock_database(town.clone(), ours).await, Ok(()));
        town.refuse_commits(1);
        assert_eq!(
            lock::lock_database(town.clone(), town.clone(), ours).await,
            Ok(())
        );
        let expected = [b"0123456789", &ours.bytes()[..]].concat();
        assert_eq!(town.row(LOCK).unwrap(), expected);
        assert!(
            town.guarded()
                .contains(&KeyRange::until_key(b"\xff"[..].into()))
        );
        assert_eq!(
            lock::lock_database(town.clone(), town.clone(), ours).await,
            Ok(())
        );
        assert_eq!(
            lock::lock_database(town.clone(), town.clone(), theirs).await,
            locked
        );
        assert_eq!(lock::unlock_database(town.clone(), theirs).await, locked);
        assert_eq!(lock::unlock_database(town.clone(), ours).await, Ok(()));
        assert_eq!(town.row(LOCK), None);
    });
}

#[test]
fn a_change_feed_is_registered_as_upstream_registers_it() {
    let town = Town::with(&[]);
    let range = KeyRange::new(b"a"[..].into(), b"b"[..].into()).unwrap();
    let single = KeyRange::single(b"a"[..].into());
    let change = |change, range: &KeyRange| {
        block_on(feed::update_database(
            town.clone(),
            town.clone(),
            b"id"[..].into(),
            change,
            range.clone(),
        ))
    };
    let unsupported = Err(Fault::genuine(ErrorCode::UNSUPPORTED_OPERATION));
    let stored = |begin: &[u8], end: &[u8], status: i32| {
        [
            &0x0FDB_00B0_7101_0000u64.to_le_bytes()[..],
            &text(begin),
            &text(end),
            &(-1i64).to_le_bytes(),
            &status.to_le_bytes(),
        ]
        .concat()
    };
    let key = b"\xff\x02/feed/id";
    assert_eq!(change(Change::Stop, &range), unsupported);
    assert_eq!(change(Change::Destroy, &range), Ok(()));
    assert_eq!(change(Change::Create, &range), Ok(()));
    assert_eq!(town.row(key).unwrap(), stored(b"a", b"b", 0));
    assert_eq!(change(Change::Create, &range), Ok(()));
    assert_eq!(change(Change::Create, &single), unsupported);
    assert_eq!(change(Change::Stop, &range), Ok(()));
    assert_eq!(town.row(key).unwrap(), stored(b"a", b"b", 1));
    assert_eq!(change(Change::Destroy, &range), Ok(()));
    assert_eq!(town.row(key), None);
    assert_eq!(town.forgotten(), [Bytes::from_static(b"id")]);
    assert_eq!(change(Change::Create, &single), Ok(()));
    assert_eq!(town.row(key).unwrap(), stored(b"a\0", b"", 0));
    assert_eq!(change(Change::Create, &single), Ok(()));
}

fn zone(name: &[u8], until: i64) -> Vec<u8> {
    [
        &0x0FDB_00B0_6201_0001u64.to_le_bytes()[..],
        &text(name),
        &until.to_le_bytes(),
    ]
    .concat()
}

#[test]
fn a_zone_is_maintained_for_a_while() {
    let town = Town::with(&[]);
    block_on(async {
        let begin = |manner| {
            let zone = Bytes::from_static(b"z");
            maintenance::begin(town.clone(), town.clone(), zone, 2.5, manner)
        };
        let end = |scope| maintenance::end(town.clone(), town.clone(), Manner::Silent, scope);
        let announced = async || {
            maintenance::announce_zone(town.clone(), town.clone())
                .await
                .unwrap();
            town.messages().concat()
        };
        assert_eq!(announced().await, "No ongoing maintenance.\n");
        assert_eq!(begin(Manner::Silent).await, Ok(maintenance::Verdict::Done));
        assert_eq!(town.row(ZONE).unwrap(), zone(b"z", 3_500_000));
        assert_eq!(
            announced().await,
            "Maintenance for zone z will continue for 2 seconds.\n"
        );
        town.put(ZONE, &zone(b"IgnoreSSFailures", 0));
        let refused = Ok(maintenance::Verdict::Refused);
        assert_eq!(begin(Manner::Spoken).await, refused);
        assert!(town.messages()[0].starts_with("ERROR: Maintenance mode cannot"));
        assert_eq!(end(Scope::Zones).await, refused);
        assert_eq!(
            end(Scope::ZonesAndEveryFailure).await,
            Ok(maintenance::Verdict::Done)
        );
        assert_eq!(town.row(ZONE), None);
    });
}

#[test]
fn the_first_distribution_mode_survives_a_retry() {
    let town = Town::with(&[(b"\xff/dataDistributionMode", &0i32.to_le_bytes())]);
    town.put(ZONE, &zone(b"IgnoreSSFailures", 0));
    town.put(b"\xff\x02/rebalanceDDIgnored", b"");
    town.refuse_commits(2);
    let changed = maintenance::set_distribution(town.clone(), town.clone(), 1);
    assert_eq!(block_on(changed), Ok(0));
    assert_eq!(town.events(), ["SetDDModeRetrying", "SetDDModeRetrying"]);
    assert_eq!(town.row(ZONE), None);
    assert_eq!(
        town.row(b"\xff/moveKeysLock/Write").unwrap(),
        Uid([3, 0]).bytes()
    );
    assert_eq!(
        town.row(b"\xff/moveKeysLock/Owner").unwrap(),
        Uid([6345, 3425]).bytes()
    );
    assert_eq!(town.row(b"\xff\x02/rebalanceDDIgnored"), None);
}

#[test]
fn versions_advance_until_they_pass_the_target() {
    let town = Town::with(&[]);
    let advanced = maintenance::advance(town.clone(), town.clone(), Version(1_600_000));
    assert_eq!(block_on(advanced), Ok(()));
    assert_eq!(town.messages(), ["Current read version is 2000000\n"]);
    assert_eq!(
        town.row(b"\xff/minRequiredCommitVersion").unwrap(),
        1_600_001i64.to_le_bytes()[..]
    );
    let reached = maintenance::reach_primary(town.clone(), b"dc"[..].into());
    assert_eq!(block_on(reached), Ok(()));
    town.refuse_commits(1);
    let begun = town.begun();
    assert_eq!(
        block_on(maintenance::disable_time_keeper(town.clone())),
        Ok(())
    );
    assert_eq!(town.begun(), begun + 2);
}

fn exclusion(name: &str) -> Exclusion {
    Exclusion::parse(&Town::default(), name.as_bytes())
}

#[test]
fn an_exclusion_names_a_machine_or_a_process() {
    ["1.2.3.4", "1.2.3.4:4500", "[::1]:4500", "::1"]
        .iter()
        .for_each(|name| assert_eq!(exclusion(name).to_string(), *name));
    let town = Town::default();
    ["1.2.3.4:4500:tls", "somewhere", "", "1.2.3"]
        .iter()
        .for_each(|name| assert!(!Exclusion::parse(&town, name.as_bytes()).is_valid()));
    assert_eq!(town.events().len(), 4);
    assert!(exclusion("1.2.3.4").excludes(&address(4, 4500)));
    assert!(!exclusion("1.2.3.4:4501").excludes(&address(4, 4500)));
}

#[test]
fn servers_are_excluded_and_included() {
    let order = |names: &[&str], verdict| Order {
        subject: Subject::Servers(names.iter().map(|name| exclusion(name)).collect()),
        verdict,
    };
    let town = Town::with(&[(b"\xff/conf/excluded/1.2.3.4", b"")]);
    let exclude = |route, order| {
        block_on(exclude_everywhere(town.clone(), town.clone(), route, order)).unwrap()
    };
    let include =
        |route, order| block_on(include(town.clone(), town.clone(), route, order)).unwrap();
    let known = order(&["1.2.3.4"], Verdict::Excluded);
    exclude(Route::Direct, known);
    assert_eq!(town.keys(), ["\\xff/conf/excluded/1.2.3.4"]);
    exclude(
        Route::Direct,
        order(&["1.2.3.4:1", "1.2.3.40"], Verdict::Excluded),
    );
    assert_eq!(
        town.keys(),
        [
            "\\xff/conf/excluded",
            "\\xff/conf/excluded/1.2.3.4",
            "\\xff/conf/excluded/1.2.3.40",
            "\\xff/conf/excluded/1.2.3.4:1",
        ]
    );
    include(Route::Direct, order(&["1.2.3.4"], Verdict::Excluded));
    assert_eq!(
        town.keys(),
        ["\\xff/conf/excluded", "\\xff/conf/excluded/1.2.3.40"]
    );
    town.claims();
    exclude(Route::Special, order(&["1.2.3.4:1"], Verdict::Failed));
    assert_eq!(
        town.claims(),
        [Privilege::RawAccess, Privilege::SpecialWrites]
    );
    assert_eq!(
        town.keys()[2..],
        [
            "\\xff\\xff/management/failed/1.2.3.4:1",
            "\\xff\\xff/management/options/failed/force",
        ]
    );
    let everyone = Order {
        subject: Subject::Servers(vec![Exclusion::parse(&town, b"")]),
        verdict: Verdict::Failed,
    };
    include(Route::Special, everyone);
    assert_eq!(town.keys().len(), 3);
}

#[test]
fn an_abandoned_change_of_exclusions_is_reported() {
    let order = || Order {
        subject: Subject::Servers(vec![exclusion("1.2.3.4")]),
        verdict: Verdict::Excluded,
    };
    let last_events = |town: &Town| town.events().pop();
    for route in [Route::Direct, Route::Special] {
        let town = Town::default();
        town.silence_commits();
        let included = include(town.clone(), town.clone(), route, order()).now_or_never();
        assert!(included.is_none());
        assert_eq!(last_events(&town).as_deref(), Some("IncludeServersError"));
        let excluded =
            exclude_everywhere(town.clone(), town.clone(), route, order()).now_or_never();
        assert!(excluded.is_none());
        assert_eq!(last_events(&town).as_deref(), Some("ExcludeServersError"));
    }
}

fn staffed() -> Town {
    Town::with(&[
        (b"\xff/worker/a", &[1, 0]),
        (b"\xff/worker/b", &[2, 1]),
        (b"\xff/worker/c", &[3, 4]),
        (
            b"\xff/processClass/\x02\0\0\0p\x01",
            b"\x01\0\x01\x62\xb0\0\xdb\x0f\x08\0\x01\0",
        ),
        (
            b"\xff/processClass/\x02\0\0\0p\x02",
            b"\x01\0\x01\x62\xb0\0\xdb\x0f\x06\0\x01\0",
        ),
    ])
}

#[test]
fn workers_take_their_class_from_the_database() {
    let town = staffed();
    let classes = || {
        let workers = block_on(staff::all_workers(town.clone(), town.clone())).unwrap();
        workers
            .iter()
            .map(|worker| (worker.last, worker.class.kind))
            .collect::<Vec<_>>()
    };
    assert_eq!(classes(), [(1, 8), (2, 1)]);
    let class = Class {
        kind: 6,
        source: Class::DATABASE,
    };
    let reassigned = staff::reassign(town.clone(), town.clone(), exclusion("1.2.3.2"), class);
    assert_eq!(block_on(reassigned), Ok(()));
    assert_eq!(classes(), [(1, 8), (2, 6)]);
    assert!(town.row(b"\xff/processClassChanges").is_some());
}

#[test]
fn a_locality_excludes_its_workers() {
    let town = staffed();
    let excluded = || {
        let transaction = crustacean_backup::database::Database::begin(
            &town,
            crustacean_backup::database::Dialect::Native,
        );
        block_on(all_servers(&town, &transaction)).unwrap()
    };
    town.put(b"\xff/conf/failed/1.2.3.9", b"");
    assert_eq!(excluded(), BTreeSet::from([exclusion("1.2.3.9")]));
    town.put(b"\xff/conf/excluded_locality/locality_dcid:1", b"");
    let expected = [exclusion("1.2.3.9"), exclusion("1.2.3.1:4500")];
    assert_eq!(excluded(), BTreeSet::from(expected));
}

#[test]
fn an_exclusion_is_awaited_until_nothing_serves() {
    let check = |patience, exclusions: &[&str]| {
        let town = Town::with(&[(b"\xff/serverList/a", &[1, 2]), (b"\xff/logs", &[5])]);
        let exclusions = exclusions.iter().map(|name| exclusion(name)).collect();
        let checked = await_exclusion(town.clone(), town.clone(), exclusions, patience);
        (block_on(checked).unwrap(), town.pauses())
    };
    assert_eq!(check(Patience::Once, &[]), (BTreeSet::new(), 0));
    assert_eq!(
        check(Patience::Once, &["1.2.3.2:4501"]).0,
        BTreeSet::from([address(2, 4501)])
    );
    assert_eq!(
        check(Patience::Once, &["1.2.3.5"]).0,
        BTreeSet::from([address(5, 4500)])
    );
    assert_eq!(
        check(Patience::UntilExcluded, &["1.2.3.2"]),
        (BTreeSet::new(), 1)
    );
    assert_eq!(successor(b"a"), b"a\0"[..]);
}

#[test]
fn full_replication_is_awaited_in_every_usable_region() {
    let first = b"\xff\x02/datacenterReplicas/\x01\x01\0\0\0a";
    let second = b"\xff\x02/datacenterReplicas/\x01\x01\0\0\0b";
    let awaited = |town: &Town| block_on(await_replication(town.clone(), town.clone()));
    let both = Town::with(&[(b"\xff/conf/a", b""), (b"\xff/conf/b", b"")]);
    both.put(second, b"protocol\x02\0\0\0");
    assert_eq!(awaited(&both), Ok(()));
    assert_eq!(both.row(first), both.row(second));
    let one = Town::with(&[(b"\xff/conf/a", b"")]);
    one.put(second, b"protocol\x03\0\0\0");
    assert_eq!(awaited(&one), Ok(()));
}
