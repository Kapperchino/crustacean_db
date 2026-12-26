mod town;

use std::collections::BTreeMap;

use bytes::Bytes;
use crustacean_backup::database::{Database, Dialect, Privilege};
use crustacean_core::key::KeyRange;
use crustacean_management::{
    automatic::Plan,
    change::{Caution, Outcome, Tuning, change, change_to, tune},
    mode::{PREFIX, Settings},
    staff::Class,
};
use futures::executor::block_on;
use town::{Town, address};

const MOVER: &[u8] = b"\xff/moveKeysLock/Owner";
const INITIAL_ID: &[u8] = b"\xff/init_id";
const COMPLETE: [(&str, &str); 6] = [
    ("initialized", "1"),
    ("log_replicas", "1"),
    ("log_anti_quorum", "0"),
    ("storage_replicas", "1"),
    ("log_engine", "2"),
    ("storage_engine", "2"),
];

fn key(name: &str) -> Bytes {
    [PREFIX, name.as_bytes()].concat().into()
}

fn settings(chosen: &[(&str, &str)]) -> Settings {
    let chosen = chosen.iter();
    chosen
        .map(|(name, value)| (key(name), Bytes::copy_from_slice(value.as_bytes())))
        .collect()
}

fn configured(chosen: &[(&str, &str)]) -> Town {
    let town = Town::with(&[]);
    let usual = [
        ("storage_replicas", "2"),
        ("storage_migration_type", "2"),
        ("tenant_mode", "0"),
    ];
    let stored = [settings(&usual), settings(chosen)].into_iter().flatten();
    stored.for_each(|(key, value)| town.put(&key, &value));
    [1u8, 2, 11, 12].iter().for_each(|last| {
        town.put(&[b"\xff/worker/", &[*last][..]].concat(), &[*last, 0]);
    });
    town
}

fn changed(town: &Town, settings: Settings, caution: Caution) -> Outcome {
    let transaction = town.begin(Dialect::ReadsItsWrites);
    block_on(change(town, &transaction, settings, caution)).expect("an outcome")
}

fn checked(stored: &[(&str, &str)], asked: &[(&str, &str)]) -> Outcome {
    changed(&configured(stored), settings(asked), Caution::Checked)
}

fn known_datacenter(town: &Town, name: u8) {
    let place = [b"\xff/tagLocalityList/", &[1, 1, 0, 0, 0, name][..]].concat();
    town.put(&place, b"\x01");
}

#[test]
fn a_new_database_is_created_once() {
    let town = Town::with(&[]);
    let created = changed(&town, settings(&COMPLETE), Caution::Checked);
    assert_eq!(created, Outcome::Changed);
    assert!(town.row(INITIAL_ID).is_some() && town.row(MOVER).is_some());
    assert_eq!(town.row(&key("storage_engine")), Some("2".into()));
    assert!(town.claims().contains(&Privilege::Creation));
    let guarded = [INITIAL_ID, MOVER].map(|key| KeyRange::single(Bytes::from_static(key)));
    assert_eq!(town.guarded(), guarded);
    town.refuse_commits(1);
    let again = changed(&town, settings(&COMPLETE), Caution::Checked);
    assert_eq!(again, Outcome::AlreadyCreated);
}

#[test]
fn requests_that_contradict_themselves_are_refused() {
    assert_eq!(checked(&[], &[]), Outcome::NothingAsked);
    assert_eq!(checked(&[], &COMPLETE[..3]), Outcome::Incomplete);
    let encrypted = [("encryption_at_rest_mode", "2")];
    assert_eq!(checked(&[], &encrypted), Outcome::EncryptionAlreadySet);
    let locked = Settings::from([(b"\xff/dbLocked"[..].into(), "x".into())]);
    let outcome = changed(&configured(&[]), locked, Caution::Forced);
    assert_eq!(outcome, Outcome::LockedNotNew);
    let town = configured(&[]);
    let transaction = town.begin(Dialect::ReadsItsWrites);
    let modes = [&b"nonsense"[..]];
    let outcome = block_on(change_to(&town, &transaction, modes, Caution::Checked));
    assert_eq!(outcome, Ok(Outcome::Unknown));
}

#[test]
fn a_change_needs_enough_places_unless_it_is_forced() {
    assert_eq!(checked(&[], &[("logs", "4")]), Outcome::Changed);
    assert_eq!(checked(&[], &[("storage_replicas", "0")]), Outcome::Invalid);
    let demanding = settings(&[("storage_replicas", "3")]);
    let town = configured(&[]);
    let refused = changed(&town, demanding.clone(), Caution::Checked);
    assert_eq!(refused, Outcome::TooFewWorkers);
    assert_eq!(town.row(&key("storage_replicas")), Some("2".into()));
    town.guarded();
    assert_eq!(changed(&town, demanding, Caution::Forced), Outcome::Changed);
    assert_eq!(town.row(&key("storage_replicas")), Some("3".into()));
    let guarded = [key("storage_replicas"), MOVER.into()].map(KeyRange::single);
    assert_eq!(town.guarded(), guarded);
    town.refuse_commits(2);
    let repeated = changed(&town, settings(&[("logs", "5")]), Caution::Forced);
    assert_eq!(repeated, Outcome::Changed);
}

#[test]
fn regions_must_match_what_is_stored() {
    let two = [("regions", "1:1,0:-1")];
    let double = [("usable_regions", "2")];
    assert_eq!(checked(&[], &two), Outcome::Changed);
    assert_eq!(checked(&two, &double), Outcome::RegionNotReplicated);
    let moved = [("usable_regions", "2"), ("regions", "1:2,0:-1")];
    assert_eq!(checked(&two, &moved), Outcome::RegionsChanged);
    let both = [("regions", "1:1,0:0")];
    assert_eq!(checked(&both, &double), Outcome::SeveralActiveRegions);
    let spanning = [("log_replication_policy", "dcid"), two[0]];
    assert_eq!(checked(&[], &spanning), Outcome::RegionsMismatched);
    assert_eq!(
        checked(&[], &[("regions", "1:1,x:-1")]),
        Outcome::TooFewWorkers
    );
}

#[test]
fn storage_servers_must_live_in_a_region() {
    let asked = settings(&[("regions", "1:1")]);
    let town = configured(&[]);
    town.put(b"\xff/serverList/a", &[1]);
    let fitting = changed(&town, asked.clone(), Caution::Checked);
    assert_eq!(fitting, Outcome::Changed);
    town.put(b"\xff/serverList/b", &[2]);
    let strange = changed(&town, asked, Caution::Checked);
    assert_eq!(strange, Outcome::StorageElsewhere);
}

#[test]
fn leaving_three_datacenters_needs_them_to_be_known() {
    let stored = [("log_replication_policy", "dcid"), ("usable_regions", "2")];
    let asked = settings(&[("log_replication_policy", "zone"), ("regions", "1:1,0:-1")]);
    let town = configured(&stored);
    known_datacenter(&town, b'1');
    let missing = changed(&town, asked.clone(), Caution::Checked);
    assert_eq!(missing, Outcome::DatacenterMissing);
    known_datacenter(&town, b'0');
    assert_eq!(changed(&town, asked, Caution::Checked), Outcome::Changed);
}

#[test]
fn engines_change_only_by_migration() {
    let sharded = ("storage_engine", "6");
    let disabled = [("storage_migration_type", "1"), sharded];
    assert_eq!(checked(&[], &disabled), Outcome::MigrationDisabled);
    assert_eq!(checked(&[], &[sharded]), Outcome::ChangedToExperimental);
    let stalled = [
        ("perpetual_storage_wiggle", "0"),
        ("storage_migration_type", "3"),
    ];
    assert_eq!(checked(&[], &stalled), Outcome::ChangedWithoutWiggle);
}

#[test]
fn a_registered_cluster_keeps_its_tenant_mode() {
    let asked = settings(&[("tenant_mode", "1")]);
    let town = configured(&[]);
    town.put(b"\xff/metacluster/clusterRegistration", b"entry");
    let refused = changed(&town, asked.clone(), Caution::Checked);
    assert_eq!(refused, Outcome::Registered);
    let free = changed(&configured(&[]), asked, Caution::Checked);
    assert_eq!(free, Outcome::Changed);
}

#[test]
fn stopping_the_wiggle_restarts_its_measurements() {
    let town = configured(&[]);
    let primary = b"\xff/storageWiggleStats/primary";
    town.put(primary, b"metrics");
    let stopped = settings(&[("perpetual_storage_wiggle", "0")]);
    assert_eq!(changed(&town, stopped, Caution::Checked), Outcome::Changed);
    assert_eq!(town.row(primary), Some("restarted metrics".into()));
    assert_eq!(town.row(b"\xff/storageWiggleStats/remote"), None);
}

#[test]
fn advice_is_carried_out_in_one_go() {
    let plan = |old, automatic| Plan {
        old,
        automatic,
        desired: automatic,
    };
    let tuning = |classes| Tuning {
        classes,
        replication: Some("triple".into()),
        logs: plan(3, 4),
        commit_proxies: plan(3, 3),
        grv_proxies: plan(1, 1),
        resolvers: plan(1, 2),
    };
    let town = configured(&[]);
    let transaction = town.begin(Dialect::ReadsItsWrites);
    let idle = block_on(tune(&town, &transaction, &tuning(BTreeMap::new())));
    assert_eq!(idle, Ok(Outcome::Incomplete));
    let class_key = |last: u8| [b"\xff/processClass/", &[2, 0, 0, 0, b'p', last][..]].concat();
    let drafted = BTreeMap::from([(address(1, 4500), Class::DRAFTED)]);
    let done = block_on(tune(&town, &transaction, &tuning(drafted)));
    assert_eq!(done, Ok(Outcome::Changed));
    assert!(town.row(&class_key(1)).is_some());
    assert!(town.row(b"\xff/processClassChanges").is_some());
    assert_eq!(town.row(&key("auto_logs")), Some("4".into()));
    assert_eq!(town.row(&key("auto_commit_proxies")), None);
    assert_eq!(town.row(&key("auto_resolvers")), Some("2".into()));
    assert_eq!(town.row(&key("storage_replicas")), Some("3".into()));
    let released = BTreeMap::from([(address(1, 4500), Class::FREE)]);
    let done = block_on(tune(&town, &transaction, &tuning(released)));
    assert_eq!(done, Ok(Outcome::Changed));
    assert_eq!(town.row(&class_key(1)), None);
}
