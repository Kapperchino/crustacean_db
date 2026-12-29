#[path = "../../management/tests/town/mod.rs"]
mod town;

use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use bytes::Bytes;
use crustacean_backup::database::{Database, Dialect, Privilege, Row, Transaction};
use crustacean_core::{address::Address, error::ErrorCode, key::KeyRange};
use crustacean_management::{
    exclusion::Exclusion,
    quorum::{Council, Recognition},
};
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_special_keys::{
    atlas::{Atlas, Module as Shelf, Region, Source, Tenancy},
    draft::{Change, Draft, overlay},
    health::{Aggregate, Batches, Extent, Health, LogHealth, StorageHealth, Strain},
    limits::Limits,
    lineage::{Portion, Question, Sample, WaitState},
    metrics::Shard,
    module::{Module, commit, read},
    reading::Reader,
    refusal::{Refusal, Remedy},
    session::{Clerk, Session, View},
    settings::{Named, Revision, Setting},
    workers::Reply,
    writing::{Permission, Writer, Writing},
};
use crustacean_wire::uid::Uid;
use futures::{FutureExt, executor::block_on, future::ready};
use town::{Town, Union, address};

type Edits = Rc<RefCell<BTreeMap<Bytes, (Bytes, Change)>>>;

#[derive(Clone)]
struct Visit {
    town: Town,
    transaction: town::Draft,
    edits: Edits,
    status: &'static str,
    view: View,
}

impl Clerk for Town {
    fn without_configuration(&self) -> Self {
        self.clone()
    }
    fn nowhere(&self) -> Union {
        self.at(&[], b"")
    }
    fn residence(&self, _listing: &[u8], _attribute: &[u8]) -> Result<Option<Bytes>, Fault> {
        Ok(None)
    }
    fn enlist(&self, connection: Union, place: &[u8]) -> Result<Option<Union>, Fault> {
        let last = std::str::from_utf8(place)
            .ok()
            .and_then(|text| text.parse().ok());
        let mut connection = connection;
        connection
            .places
            .extend(last.map(|last| address(last, 4500)));
        Ok(last.map(|_: u32| connection))
    }
    fn members(&self, connection: &Union) -> Vec<String> {
        connection.places.iter().map(ToString::to_string).collect()
    }
}

impl Session for Visit {
    type Database = Town;
    type Clerk = Town;

    fn clerk(&self) -> &Town {
        &self.town
    }
    fn database(&self) -> Town {
        self.town.clone()
    }
    fn transaction(&self) -> town::Draft {
        self.transaction.clone()
    }
    fn claim(&self, _privilege: Privilege) -> Result<(), Fault> {
        Ok(())
    }
    fn view(&self) -> View {
        self.view
    }
    fn drafts(&self, range: &KeyRange) -> Vec<Draft> {
        self.edits
            .borrow()
            .iter()
            .filter(|(key, _)| range.contains(key))
            .map(|(begin, (end, change))| Draft {
                range: KeyRange::new(begin.clone(), end.clone()).expect("an edit is ordered"),
                change: Some(change.clone()),
            })
            .collect()
    }
    fn draft(&self, key: &[u8]) -> Option<Change> {
        let edits = self.edits.borrow();
        edits
            .iter()
            .find(|(begin, (end, _))| begin.as_ref() <= key && key < end.as_ref())
            .map(|(_, (_, change))| change.clone())
    }
    fn complain(&self, refusal: &[u8]) {
        self.town.put(b"complaint", refusal);
    }
    fn connection(&self) -> Union {
        Union::parse(b"db@\x02\x01")
    }
    fn status(&self) -> Operation<Bytes> {
        ready(Ok(Bytes::from_static(self.status.as_bytes()))).boxed_local()
    }
    fn deems_safe(&self, servers: &[Exclusion]) -> Operation<bool> {
        ready(Ok(servers.len() < 2)).boxed_local()
    }
    fn shards(&self, range: &KeyRange) -> Operation<Vec<Shard>> {
        let shard = Shard {
            begin: range.begin().clone(),
            bytes: 7,
            bytes_per_kilosecond: -1,
        };
        ready(Ok(vec![shard])).boxed_local()
    }
    fn health(&self, extent: Extent) -> Operation<Option<Health>> {
        let health = health(self.status.len() as i64);
        let known = match extent {
            Extent::EveryProcess => health,
            Extent::Aggregate => Health {
                logs: Vec::new(),
                storages: Vec::new(),
                ..health
            },
        };
        ready(Ok(Some(known))).boxed_local()
    }
    fn workers(&self) -> Operation<Vec<Row>> {
        let worker = |key: &'static str, value: &'static str| Row {
            key: key.into(),
            value: value.into(),
        };
        let workers = vec![worker("2", "silent"), worker("1", "speaking")];
        ready(Ok(workers)).boxed_local()
    }
    fn knock(&self, listings: &[Bytes]) -> Operation<Vec<Reply>> {
        let reply = |listing: &Bytes| match &listing[..] {
            b"speaking" => Reply::Received,
            _ => Reply::Missing,
        };
        ready(Ok(listings.iter().map(reply).collect())).boxed_local()
    }
    fn lineage(&self, question: Question) -> Operation<Vec<Sample>> {
        assert_eq!(question.host, address(7, 4500));
        let sample = |moment, portions| Sample { moment, portions };
        let portion = Portion {
            state: WaitState::Disk,
            packed: Bytes::from_static(&[0x81, 0xa1, b'a', 1]),
        };
        let samples = vec![
            sample(question.moments[0] as f64, vec![portion.clone()]),
            sample(question.moments[0] as f64, vec![portion]),
            sample(question.moments[0] as f64, Vec::new()),
        ];
        ready(Ok(samples)).boxed_local()
    }
    fn settings(&self) -> Vec<Named> {
        let named = |name: &'static str, setting| Named {
            name: name.into(),
            setting,
        };
        vec![
            named("a", Setting::Boolean(true)),
            named("b", Setting::Real(0.5)),
            named("c", Setting::Integer(-3)),
            named(
                "config/fdb_client_info/client_txn_sample_rate",
                Setting::Real(0.25),
            ),
        ]
    }
    fn revise(&self, revision: &Revision) -> Result<(), Fault> {
        revision.insertions.iter().for_each(|row| {
            let key = [b"set/", &row.key[..]].concat();
            self.town.put(&key, &row.value);
        });
        revision.clears.iter().for_each(|range| {
            let key = [b"clear/", &range.begin()[..]].concat();
            self.town.put(&key, range.end());
        });
        Ok(())
    }
    fn address(&self, text: &[u8]) -> Result<Address, Fault> {
        std::str::from_utf8(text)
            .ok()
            .and_then(|text| text.parse().ok())
            .map(|last| address(last, 4500))
            .ok_or(Fault::genuine(ErrorCode::CONNECTION_STRING_INVALID))
    }
}

impl Visit {
    fn to(town: &Town) -> Self {
        Self {
            town: town.clone(),
            transaction: town.begin(Dialect::Native),
            edits: Edits::default(),
            status: "{}",
            view: View::Merged,
        }
    }

    fn set(self, key: &[u8], value: &str) -> Self {
        let end = [key, b"\0"].concat().into();
        let change = Change::Set(Bytes::copy_from_slice(value.as_bytes()));
        let key = Bytes::copy_from_slice(key);
        self.edits.borrow_mut().insert(key, (end, change));
        self
    }

    fn clear(self, prefix: &[u8]) -> Self {
        let range = KeyRange::starting_with(Bytes::copy_from_slice(prefix));
        let edit = (range.end().clone(), Change::Clear);
        self.edits.borrow_mut().insert(range.begin().clone(), edit);
        self
    }

    fn with_status(self, status: &'static str) -> Self {
        Self { status, ..self }
    }

    fn commit(&self, module: Module) -> Result<Option<Refusal>, Fault> {
        block_on(async {
            let verdict = commit(module, self.clone()).await?;
            match verdict {
                Some(_) => Ok(()),
                None => self.transaction.commit().await,
            }?;
            Ok(verdict)
        })
    }

    fn read(&self, module: Module, prefix: &[u8]) -> Vec<(String, String)> {
        let range = KeyRange::starting_with(Bytes::copy_from_slice(prefix));
        self.read_range(module, range)
    }

    fn read_key(&self, module: Module, key: &[u8]) -> Vec<(String, String)> {
        self.read_range(module, KeyRange::single(Bytes::copy_from_slice(key)))
    }

    fn read_range(&self, module: Module, range: KeyRange) -> Vec<(String, String)> {
        let shown = |text: &Bytes| String::from_utf8_lossy(text).replace('\u{fffd}', "~");
        block_on(read(module, self.clone(), range))
            .expect("the module is readable")
            .iter()
            .map(|row| (shown(&row.key), shown(&row.value)))
            .collect()
    }
}

fn health(worst_lag: i64) -> Health {
    let id = Uid {
        first: 1,
        second: 2,
    };
    Health {
        aggregate: Aggregate {
            batches: Batches::Limited,
            rate_limit: 0.5,
            durability_lag: Strain {
                worst: worst_lag,
                limiting: 1,
            },
            storage_queue: Strain {
                worst: 3,
                limiting: 2,
            },
            worst_log_queue: 4,
        },
        logs: vec![LogHealth { id, queue: 5 }],
        storages: vec![StorageHealth {
            id,
            durability_lag: 6,
            queue: 7,
            processor_usage: 8.0,
            disk_usage: 0.1,
        }],
    }
}

#[test]
fn health_is_told_in_total_and_for_each_process() {
    let town = Town::with(&[]);
    let id = "00000000000000010000000000000002";
    let total = r#"{"batch_limited":true,"limiting_storage_durability_lag":1,"limiting_storage_queue":2,"tps_limit":0.5,"worst_log_queue":4,"worst_storage_durability_lag":2,"worst_storage_queue":3}"#;
    let log = format!("~~/metrics/health/log/{id}");
    let storage = format!("~~/metrics/health/storage/{id}");
    let expected = [
        ("~~/metrics/health/aggregate", total),
        (&log, r#"{"log_queue":5}"#),
        (
            &storage,
            r#"{"cpu_usage":8,"disk_usage":0.10000000000000001,"storage_durability_lag":6,"storage_queue":7}"#,
        ),
    ];
    let visit = Visit::to(&town);
    let place = b"\xff\xff/metrics/health/";
    assert_eq!(visit.read(Module::Health, place), pairs(&expected));
    let total_only = visit.read(Module::Health, b"\xff\xff/metrics/health/aggregate");
    assert_eq!(total_only, pairs(&expected[..1]));
    let calm = visit.with_status("").read(Module::Health, place);
    assert_eq!(calm, pairs(&expected[1..]));
}

#[test]
fn only_answering_workers_are_listed_on_demand() {
    let town = Town::with(&[]);
    let place = b"\xff\xff/worker_interfaces/";
    let every = [
        ("~~/worker_interfaces/1", "speaking"),
        ("~~/worker_interfaces/2", "silent"),
    ];
    let visit = Visit::to(&town);
    assert_eq!(visit.read(Module::Workers, place), pairs(&every));
    let option = b"\xff\xff/management/options/worker_interfaces/verify";
    let visit = visit.set(option, "");
    assert_eq!(visit.read(Module::Workers, place), pairs(&every[..1]));
}

#[test]
fn lineage_samples_of_one_host_are_numbered_by_second() {
    let town = Town::with(&[]);
    let read = |begin: &str, end: &str| {
        let key = |place: &str| {
            [b"\xff\xff/actor_lineage/", place.as_bytes()]
                .concat()
                .into()
        };
        let range = KeyRange::new(key(begin), key(end)).unwrap();
        block_on(read(Module::Lineage, Visit::to(&town), range))
    };
    let moment = "2020-02-03T04:05:06+0000";
    let rows = read(
        &format!("time/7/{moment}/disk/1"),
        "time/7/9999-01-01T00:00:00+0000",
    );
    let rows = rows.unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows[0].key.ends_with(b"/Disk/1") && rows[1].key.ends_with(b"/Running/2"));
    assert_eq!(rows[0].value, r#"{"a":1}"#);
    assert_eq!(rows[1].value, "{}");
    let complaint = |begin, end| {
        assert!(read(begin, end).is_err());
        String::from_utf8(town.row(b"complaint").unwrap().to_vec()).unwrap()
    };
    assert!(complaint("state/", "state0").contains("missing required"));
    assert!(complaint("other/7", "other/8").contains("invalid index"));
    assert!(complaint("state/x", "state/y").contains("failed to parse"));
    assert!(complaint("state/7", "state/8").contains("must remain the same"));
}

fn refusal(command: &str, message: &str) -> Result<Option<Refusal>, Fault> {
    Ok(Some(Refusal::of(command, message)))
}

fn pairs(rows: &[(&str, &str)]) -> Vec<(String, String)> {
    rows.iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect()
}

#[test]
fn a_refusal_is_a_json_object_with_sorted_names() {
    let refusal = Refusal::new(Remedy::Retry, "lock", "a \"b\"\n\\");
    let expected = br#"{"command":"lock","message":"a \"b\"\n\\","retriable":true}"#;
    assert_eq!(refusal.text(), expected);
}

#[test]
fn drafts_cover_stored_rows() {
    let row = |key: &'static str, value: &'static str| Row {
        key: key.into(),
        value: value.into(),
    };
    let draft = |begin: &'static str, end: &'static str, change| Draft {
        range: KeyRange::new(begin.into(), end.into()).expect("ordered"),
        change,
    };
    let drafts = [
        draft("b", "b\0", Some(Change::Set("new".into()))),
        draft("b\0", "d", None),
        draft("d", "f", Some(Change::Clear)),
        draft("g", "g\0", Some(Change::Set("new".into()))),
    ];
    let stored = ["a", "b", "c", "d", "e", "f", "g", "h"].map(|key| row(key, "old"));
    let expected = [
        row("a", "old"),
        row("b", "new"),
        row("c", "old"),
        row("f", "old"),
        row("g", "new"),
        row("h", "old"),
    ];
    assert_eq!(overlay(&drafts, stored.to_vec()), expected);
}

const SPACIOUS: &str = r#"{"cluster":{"processes":{
"a":{"address":"1","locality":{"zoneid":"x"},"disk_id":"d1","roles":[{"role":"storage","kvstore_used_bytes":10,
"kvstore_free_bytes":90,"kvstore_available_bytes":90}]},
"b":{"address":"2","locality":{"zoneid":"y"},"disk_id":"d2","roles":[{"role":"log"},{"role":"storage",
"kvstore_used_bytes":10,"kvstore_free_bytes":90,"kvstore_available_bytes":90}]}}}}"#;
const CROWDED: &str = r#"{"cluster":{"processes":{
"a":{"address":"1","roles":[{"role":"storage","kvstore_used_bytes":95,
"kvstore_free_bytes":5,"kvstore_available_bytes":5}]},
"b":{"address":"2","roles":[{"role":"storage","kvstore_used_bytes":95,
"kvstore_free_bytes":5,"kvstore_available_bytes":5}]}}}}"#;

fn starts(verdict: Result<Option<Refusal>, Fault>, text: &str) -> bool {
    let refusal = verdict.expect("no fault").expect("a refusal");
    String::from_utf8_lossy(refusal.text()).contains(text)
}

#[test]
fn servers_are_excluded_when_the_rest_has_room() {
    let town = Town::with(&[]);
    let key = b"\xff\xff/management/excluded/1.2.3.1:4500";
    let visit = Visit::to(&town).set(key, "ignored");
    let verdict = visit.commit(Module::ExcludedServers);
    assert!(starts(verdict, "Could not calculate the impact"));
    let verdict = visit
        .clone()
        .with_status(CROWDED)
        .commit(Module::ExcludedServers);
    assert!(starts(verdict, "below 10%"));
    assert_eq!(town.row(b"\xff/conf/excluded/1.2.3.1:4500"), None);
    let verdict = visit
        .clone()
        .with_status(SPACIOUS)
        .commit(Module::ExcludedServers);
    assert_eq!(verdict, Ok(None));
    assert_eq!(
        town.row(b"\xff/conf/excluded/1.2.3.1:4500"),
        Some(Bytes::new())
    );
    let listed = Visit::to(&town).read(Module::ExcludedServers, b"\xff\xff/management/excluded/");
    assert_eq!(
        listed,
        pairs(&[("~~/management/excluded/1.2.3.1:4500", "")])
    );
    let visit = Visit::to(&town).clear(b"\xff\xff/management/excluded/");
    assert_eq!(visit.commit(Module::ExcludedServers), Ok(None));
    assert_eq!(town.row(b"\xff/conf/excluded/1.2.3.1:4500"), None);
}

#[test]
fn a_forced_exclusion_is_not_checked() {
    let town = Town::with(&[]);
    let visit = Visit::to(&town)
        .set(b"\xff\xff/management/failed/1.2.3.1:4500", "")
        .set(b"\xff\xff/management/options/failed/force", "");
    assert_eq!(visit.commit(Module::FailedServers), Ok(None));
    assert!(town.row(b"\xff/conf/failed/1.2.3.1:4500").is_some());
}

#[test]
fn unreadable_exclusions_are_refused() {
    let town = Town::with(&[]);
    let visit = Visit::to(&town).set(b"\xff\xff/management/excluded/nowhere:tls", "");
    let message = "ERROR: 'nowhere:tls' is not a valid network endpoint address\n        Do not include the `:tls' \
suffix when naming a process\n";
    let verdict = visit.commit(Module::ExcludedServers);
    assert_eq!(verdict, refusal("exclude", message));
    let visit = Visit::to(&town).set(b"\xff\xff/management/failed_locality/zone", "");
    let verdict = visit.commit(Module::FailedLocalities);
    let message = "ERROR: 'zone' is not a valid locality\n";
    assert_eq!(verdict, refusal("exclude failed", message));
}

#[test]
fn localities_leave_when_their_processes_are_spared() {
    let town = Town::with(&[]);
    let key = b"\xff\xff/management/excluded_locality/locality_zoneid:x";
    let visit = Visit::to(&town).set(key, "").with_status(SPACIOUS);
    assert_eq!(visit.commit(Module::ExcludedLocalities), Ok(None));
    let stored = town.row(b"\xff/conf/excluded_locality/locality_zoneid:x");
    assert!(stored.is_some());
}

#[test]
fn locks_are_read_from_drafts_and_storage() {
    let lock = b"\xff\xff/management/db_locked";
    let id = "0000000000000001000000000000000a";
    let town = Town::with(&[]);
    let visit = Visit::to(&town).set(lock, id);
    let expected = pairs(&[("~~/management/db_locked", id)]);
    assert_eq!(visit.read_key(Module::Lock, lock), expected);
    assert_eq!(visit.commit(Module::Lock), Ok(None));
    assert_eq!(Visit::to(&town).read_key(Module::Lock, lock), expected);
    let other = Visit::to(&town).set(lock, "00000000000000020000000000000000");
    let fault = other
        .commit(Module::Lock)
        .expect_err("another holds the lock");
    assert_eq!(fault.code, ErrorCode::DATABASE_LOCKED);
    let malformed = Visit::to(&town).set(lock, "x");
    let verdict = malformed.commit(Module::Lock);
    assert_eq!(verdict, refusal("lock", "Invalid UID hex string: x"));
    let cleared = Visit::to(&town).clear(lock);
    assert_eq!(cleared.commit(Module::Lock), Ok(None));
    assert_eq!(Visit::to(&town).read_key(Module::Lock, lock), pairs(&[]));
}

#[test]
fn versions_advance_only_forward() {
    let key = b"\xff\xff/management/min_required_commit_version";
    let town = Town::with(&[]);
    let advance = |town: &Town, value| {
        Visit::to(town)
            .set(key, value)
            .commit(Module::LeastCommitVersion)
    };
    let message = "Current read version is larger than the given version";
    assert_eq!(advance(&town, "5"), refusal("advanceversion", message));
    let message = "Invalid version(int64_t) argument: 5x";
    assert_eq!(advance(&town, "5x"), refusal("advanceversion", message));
    assert!(starts(
        advance(&town, "9223372036854775807"),
        "maximum allowed"
    ));
    assert_eq!(advance(&town, "2000000"), Ok(None));
    let read = Visit::to(&town).read_key(Module::LeastCommitVersion, key);
    let shown = "~~/management/min_required_commit_version";
    assert_eq!(read, pairs(&[(shown, "2000001")]));
    town.put(b"\xff/versionEpoch", &7i64.to_le_bytes());
    assert!(starts(
        advance(&town, "3000000"),
        "version epoch is enabled"
    ));
}

#[test]
fn one_zone_is_maintained_at_a_time() {
    let zones = b"\xff\xff/management/maintenance/";
    let zone = |name: &str| [zones, name.as_bytes()].concat();
    let town = Town::with(&[]);
    let two = Visit::to(&town).set(&zone("a"), "1").set(&zone("b"), "1");
    assert!(starts(two.commit(Module::Maintenance), "Multiple zones"));
    let negative = Visit::to(&town).set(&zone("a"), "-2.5");
    let verdict = negative.commit(Module::Maintenance);
    assert!(starts(verdict, "maintenance time -2.5 is a negative value"));
    let unreadable = Visit::to(&town).set(&zone("a"), "soon");
    let fault = unreadable
        .commit(Module::Maintenance)
        .expect_err("no number");
    assert_eq!(fault.code, ErrorCode::UNKNOWN_ERROR);
    let one = Visit::to(&town).set(&zone("a"), "30.5");
    assert_eq!(one.commit(Module::Maintenance), Ok(None));
    let read = Visit::to(&town).read(Module::Maintenance, zones);
    assert_eq!(read, pairs(&[("~~/management/maintenance/a", "30")]));
    let cleared = Visit::to(&town).clear(zones);
    assert_eq!(cleared.commit(Module::Maintenance), Ok(None));
    assert_eq!(town.row(b"\xff\x02/healthyZone"), None);
}

#[test]
fn distribution_has_three_modes() {
    let settings = b"\xff\xff/management/data_distribution/";
    let mode = b"\xff\xff/management/data_distribution/mode";
    let town = Town::with(&[]);
    let read = |town: &Town| Visit::to(town).read(Module::DataDistribution, settings);
    let shown = "~~/management/data_distribution/mode";
    assert_eq!(read(&town), pairs(&[(shown, "-1")]));
    let commit = |value| {
        Visit::to(&town)
            .set(mode, value)
            .commit(Module::DataDistribution)
    };
    assert!(starts(commit("3"), "other values are not allowed"));
    assert!(starts(
        commit("on"),
        "Invalid datadistribution mode(int): on"
    ));
    assert_eq!(commit("2"), Ok(None));
    assert_eq!(read(&town), pairs(&[(shown, "2")]));
    let other = Visit::to(&town).set(b"\xff\xff/management/data_distribution/x", "");
    assert!(starts(
        other.commit(Module::DataDistribution),
        "invalid keys"
    ));
}

#[test]
fn classes_are_listed_and_assigned_by_address() {
    let town = Town::with(&[(b"\xff/worker/a", &[2, 1]), (b"\xff/worker/b", &[1, 0])]);
    let types = b"\xff\xff/configuration/process/class_type/";
    let sources = b"\xff\xff/configuration/process/class_source/";
    let first = [&types[..], b"1.2.3.1:4500"].concat();
    let commit = |value| {
        Visit::to(&town)
            .set(&first, value)
            .commit(Module::ProcessClass)
    };
    let message = "ERROR: 'king' is not a valid process class\n";
    assert_eq!(commit("king"), refusal("setclass", message));
    assert_eq!(commit("log"), Ok(None));
    let read = Visit::to(&town).read(Module::ProcessClass, types);
    let listed = pairs(&[
        ("~~/configuration/process/class_type/1.2.3.1:4500", "log"),
        (
            "~~/configuration/process/class_type/1.2.3.2:4500",
            "storage",
        ),
    ]);
    assert_eq!(read, listed);
    let read = Visit::to(&town).read(Module::ProcessClassSource, sources);
    let listed = pairs(&[
        (
            "~~/configuration/process/class_source/1.2.3.1:4500",
            "set_class",
        ),
        (
            "~~/configuration/process/class_source/1.2.3.2:4500",
            "command_line",
        ),
    ]);
    assert_eq!(read, listed);
    assert_eq!(commit("default"), Ok(None));
}

#[test]
fn coordinators_are_read_and_refused_by_reason() {
    let town = Town::with(&[(b"\xff/coordinators", b"db@\x01\x02")]);
    town.recognize(Recognition::Known);
    let settings = b"\xff\xff/configuration/coordinators/";
    let read = Visit::to(&town).read(Module::Coordinators, settings);
    let listed = pairs(&[
        ("~~/configuration/coordinators/cluster_description", "db"),
        (
            "~~/configuration/coordinators/processes",
            "1.2.3.1:4500,1.2.3.2:4500",
        ),
    ]);
    assert_eq!(read, listed);
    let processes = [&settings[..], b"processes"].concat();
    let description = [&settings[..], b"cluster_description"].concat();
    let commit = |key: &[u8], value| {
        Visit::to(&town)
            .set(key, value)
            .commit(Module::Coordinators)
    };
    let message = "ERROR: 'x' is not a valid network endpoint address\n";
    assert_eq!(commit(&processes, "1,x"), refusal("coordinators", message));
    let message = "Cluster description must match [A-Za-z0-9_]+";
    assert_eq!(
        commit(&description, "a b"),
        refusal("coordinators", message)
    );
    let message = "No change (existing configuration satisfies request)";
    assert_eq!(commit(&processes, "1,2"), refusal("coordinators", message));
}

#[test]
fn settings_are_shown_as_text_and_revised() {
    let town = Town::with(&[
        (b"\xff/globalConfig/h/1", b""),
        (b"\xff/globalConfig/h/2", b""),
        (b"\xff/globalConfig/h/3", b""),
    ]);
    let settings = b"\xff\xff/global_config/";
    let read = |end: &[u8]| {
        let range = KeyRange::new(settings[..].into(), [&settings[..], end].concat().into());
        Visit::to(&town).read_range(Module::GlobalConfiguration, range.expect("ordered"))
    };
    assert_eq!(read(b""), pairs(&[]));
    let read = read(b"~");
    let shown = pairs(&[
        ("~~/global_config/a", "1"),
        ("~~/global_config/b", "0.500000"),
        ("~~/global_config/c", "-3"),
    ]);
    assert_eq!(read[..3], shown);
    let visit = Visit::to(&town)
        .set(b"\xff\xff/global_config/x", "1")
        .clear(b"\xff\xff/global_config/y");
    assert_eq!(visit.commit(Module::GlobalConfiguration), Ok(None));
    assert_eq!(town.row(b"set/x"), Some("1".into()));
    assert_eq!(town.row(b"clear/y"), Some("z".into()));
    assert_eq!(town.row(b"\xff/globalConfig/h/1"), None);
    assert!(town.row(b"\xff/globalConfig/h/2").is_some());
}

#[test]
fn profiling_is_kept_in_the_settings() {
    let prefix = b"\xff\xff/management/profiling/";
    let rate = b"\xff\xff/management/profiling/client_txn_sample_rate";
    let limit = b"\xff\xff/management/profiling/client_txn_size_limit";
    let town = Town::with(&[]);
    let read = Visit::to(&town).read(Module::Profiling, prefix);
    let shown = pairs(&[
        ("~~/management/profiling/client_txn_sample_rate", "0.250000"),
        ("~~/management/profiling/client_txn_size_limit", "default"),
    ]);
    assert_eq!(read, shown);
    let visit = Visit::to(&town).set(rate, "default").set(limit, "-1");
    assert_eq!(visit.commit(Module::Profiling), Ok(None));
    let stored = town.row(b"set/config/fdb_client_info/client_txn_size_limit");
    assert_eq!(stored, Some(Bytes::from_static(b"\x13\xfe")));
    let cleared = town.row(b"clear/config/fdb_client_info/client_txn_sample_rate");
    assert!(cleared.is_some());
    let visit = Visit::to(&town).set(rate, "much");
    let message = "Invalid transaction sample rate(double): much";
    assert_eq!(visit.commit(Module::Profiling), refusal("profile", message));
}

#[test]
fn shards_are_described_in_json() {
    let shards = b"\xff\xff/metrics/data_distribution_stats/";
    let read =
        Visit::to(&Town::with(&[])).read_key(Module::ShardMetrics, &[shards, &b"k"[..]].concat());
    let value = r#"{"shard_bytes":7,"shard_bytes_per_ksecond":-1}"#;
    let key = "~~/metrics/data_distribution_stats/k";
    assert_eq!(read, pairs(&[(key, value)]));
}

#[derive(Clone, Debug)]
struct Desk {
    begin: &'static str,
    tenancy: Tenancy,
    refusal: Option<&'static str>,
    journal: Rc<RefCell<Vec<&'static str>>>,
}

impl PartialEq for Desk {
    fn eq(&self, other: &Self) -> bool {
        self.begin == other.begin
    }
}

impl Shelf for Desk {
    fn range(&self) -> KeyRange {
        KeyRange::starting_with(self.begin.into())
    }
    fn source(&self) -> Source {
        Source::Local
    }
    fn tenancy(&self) -> Tenancy {
        self.tenancy
    }
    fn read(&self, _range: &KeyRange, _limits: Limits) -> Operation<Vec<Row>> {
        ready(Ok(Vec::new())).boxed_local()
    }
}

impl Writer for Desk {
    fn commit(&self) -> Operation<Option<Bytes>> {
        self.journal.borrow_mut().push(self.begin);
        ready(Ok(self.refusal.map(Bytes::from))).boxed_local()
    }
}

#[test]
fn writes_reach_one_module_and_commit_in_order() {
    let journal = Rc::default();
    let desk = |begin, tenancy, refusal| Desk {
        begin,
        tenancy,
        refusal,
        journal: Rc::clone(&journal),
    };
    let region = |begin: &'static str, end: &'static str, module| Region {
        range: KeyRange::new(begin.into(), end.into()).expect("ordered"),
        module,
    };
    let writing = |reader, permission| Writing {
        atlas: Atlas::new(vec![
            region("", "a", None),
            region("a", "b", Some(desk("a", Tenancy::Supported, None))),
            region("b", "c", Some(desk("b", Tenancy::Refused, Some("no")))),
            region("c", "d", Some(desk("c", Tenancy::Refused, None))),
        ]),
        reader,
        permission,
    };
    let granted = || writing(Reader::Cluster, Permission::Granted);
    let range = |begin: &'static str, end: &'static str| {
        KeyRange::new(begin.into(), end.into()).expect("ordered")
    };
    let begin = |found: Result<Desk, ErrorCode>| found.map(|desk| desk.begin);
    assert_eq!(begin(granted().at(&"bx".into())), Ok("b"));
    let absent = ErrorCode::SPECIAL_KEYS_NO_WRITE_MODULE_FOUND;
    assert_eq!(begin(granted().at(&"0".into())), Err(absent));
    let withheld = writing(Reader::Cluster, Permission::Withheld).at(&"bx".into());
    assert_eq!(begin(withheld), Err(ErrorCode::SPECIAL_KEYS_WRITE_DISABLED));
    let tenant = writing(Reader::Tenant, Permission::Granted).at(&"bx".into());
    assert_eq!(begin(tenant), Err(ErrorCode::ILLEGAL_TENANT_ACCESS));
    let over = granted().over(&range("a", "b")).expect("one module");
    assert_eq!(over.map(|desk| desk.begin), Some("a"));
    let crossed = granted().over(&range("a", "bx")).map(|_| ());
    assert_eq!(crossed, Err(ErrorCode::SPECIAL_KEYS_CROSS_MODULE_CLEAR));
    let draft = |begin, end, change| Draft {
        range: range(begin, end),
        change,
    };
    let drafts = vec![
        draft("", "a", None),
        draft("a", "a1", Some(Change::Clear)),
        draft("a1", "a2", Some(Change::Clear)),
        draft("b", "b1", Some(Change::Clear)),
        draft("c", "c1", Some(Change::Clear)),
    ];
    let town = Town::with(&[]);
    let complaints = RefCell::new(Vec::new());
    let complain = |refusal: &[u8]| complaints.borrow_mut().push(refusal.to_vec());
    let fault = block_on(granted().commit(town, drafts, complain)).expect_err("b refuses");
    assert_eq!(fault.code, ErrorCode::SPECIAL_KEYS_API_FAILURE);
    assert_eq!(*journal.borrow(), ["a", "b"]);
    assert_eq!(complaints.take(), [b"no"]);
}
