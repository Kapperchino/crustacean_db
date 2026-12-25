mod bench;

use std::collections::{BTreeMap, BTreeSet};

use bench::Bench;
use crustacean_core::error::ErrorCode;
use crustacean_log::generation::SpillType;
use crustacean_runtime::{event::Severity, host::Setting};
use crustacean_storage::checksum::Checksum;
use crustacean_wire::uid::Uid;
use crustacean_worker::{
    disk_store::{Component, DiskStore, Folder, log_queue},
    engine::{Engine, Footprint},
    log_options::{LogOptions, LogServer, LogVersion},
};

const ID: &str = "0123456789abcdeffedcba9876543210";

#[derive(Default)]
struct Listing(BTreeSet<String>);

impl<'a> FromIterator<&'a str> for Listing {
    fn from_iter<I: IntoIterator<Item = &'a str>>(names: I) -> Self {
        Self(names.into_iter().map(str::to_owned).collect())
    }
}

impl Folder for Listing {
    fn files(&self, suffix: &str) -> Vec<String> {
        let mut names = self.0.clone();
        names.retain(|name| name.ends_with(suffix));
        names.into_iter().collect()
    }

    fn directories(&self) -> Vec<String> {
        self.files("rocksdb")
    }

    fn holds(&self, name: &str) -> bool {
        self.0.contains(name)
    }
}

fn found(names: &[&str]) -> Vec<DiskStore> {
    let listing = names.iter().copied().collect::<Listing>();
    DiskStore::discovered(&Bench::new(Setting::Simulated), &listing).unwrap()
}

fn upstream_directories() -> BTreeMap<String, Listing> {
    let mut directories = BTreeMap::<String, Listing>::new();
    include_str!("upstream/directories.txt")
        .lines()
        .for_each(|line| {
            let (directory, name) = line.rsplit_once(' ').unwrap();
            let listing = directories.entry(directory.to_owned()).or_default();
            listing.0.insert(name.to_owned());
        });
    directories
}

#[test]
fn every_store_that_upstream_wrote_is_found_under_the_name_we_would_write() {
    let directories = upstream_directories();
    let engines: BTreeSet<Engine> = directories
        .iter()
        .flat_map(|(directory, listing)| {
            let bench = Bench::new(Setting::Simulated);
            let stores = DiskStore::discovered(&bench, listing).unwrap();
            let expected: BTreeSet<&String> = listing
                .0
                .iter()
                .filter(|name| !name.starts_with("logqueue-"))
                .filter(|name| {
                    Engine::DISCOVERED
                        .iter()
                        .any(|engine| name.ends_with(engine.suffix()))
                })
                .collect();
            assert_eq!(stores.len(), expected.len(), "{directory}");
            stores.iter().for_each(|store| {
                let written = store.component.file(store.engine, store.id);
                assert_eq!(store.file, written, "{directory}");
                let sample = format!(
                    "{}{}",
                    written.strip_suffix(store.engine.ending()).unwrap(),
                    store.engine.suffix()
                );
                assert!(expected.contains(&sample), "{directory} {sample}");
                if let Component::Log(options) = store.component {
                    assert_eq!(store.log_queue(), log_queue(options, store.id));
                    let queue = format!("{}0.fdq", store.log_queue());
                    assert!(listing.holds(&queue), "{directory} {queue}");
                }
            });
            stores.into_iter().map(|store| store.engine)
        })
        .collect();
    assert_eq!(engines.len(), Engine::DISCOVERED.len());
}

#[test]
fn stores_are_listed_engine_by_engine_and_then_by_name() {
    let names = Engine::DISCOVERED.map(|engine| format!("storage-{ID}{}", engine.suffix()));
    let mut listed: Vec<&str> = names.iter().rev().map(String::as_str).collect();
    let other = format!("bw-{ID}.fdb");
    listed.push(&other);
    let engines: Vec<Engine> = found(&listed).iter().map(|store| store.engine).collect();
    let expected: Vec<Engine> = [Engine::BTreeV1]
        .into_iter()
        .chain(Engine::DISCOVERED)
        .collect();
    assert_eq!(engines, expected);
    assert_eq!(found(&listed)[0].component, Component::BlobWorker);
}

#[test]
fn rocks_stores_are_directories_and_the_others_are_files() {
    let directories: Vec<Engine> = Engine::DISCOVERED
        .into_iter()
        .filter(|engine| engine.footprint() == Footprint::Directory)
        .collect();
    assert_eq!(directories, [Engine::RocksDb, Engine::ShardedRocksDb]);
}

#[test]
fn log_labels_mean_what_they_mean_upstream() {
    let options = |version, spill| Some(LogOptions { version, spill });
    let value = Some(SpillType::Value);
    let reference = Some(SpillType::Reference);
    let rows = [
        ("", options(LogVersion::V6, None)),
        ("V_2", options(LogVersion::V2, None)),
        ("V_3_LS_1", options(LogVersion::V3, value)),
        ("V_4_LS_2", options(LogVersion::V4, reference)),
        ("LS_2_V_4", options(LogVersion::V4, reference)),
        ("V_7", options(LogVersion::V7, None)),
        ("V_7_", options(LogVersion::V7, None)),
        ("_5", options(LogVersion::V6, None)),
        ("V_7__9", options(LogVersion::V7, None)),
        ("V", None),
        ("V_", None),
        ("V_1", None),
        ("V_8", None),
        ("V_06", None),
        ("LS_0", None),
        ("LS_3", None),
        ("X_1", None),
        ("__V_7", None),
        ("V_6_X", None),
    ];
    rows.into_iter().for_each(|(label, expected)| {
        let parsed = LogOptions::parse(label);
        assert_eq!(parsed, expected, "{label}");
        let spill = |options: Option<LogOptions>| options.map(|options| options.spill);
        assert_eq!(spill(parsed), spill(expected), "{label}");
    });
}

#[test]
fn each_log_version_has_its_name_checksum_and_server() {
    let value = Some(SpillType::Value);
    let reference = Some(SpillType::Reference);
    let rows = [
        (
            LogVersion::V2,
            value,
            "",
            Checksum::Lookup3,
            LogServer::Before61,
        ),
        (
            LogVersion::V3,
            value,
            "V_3_LS_1-",
            Checksum::Crc32c,
            LogServer::Before61,
        ),
        (
            LogVersion::V3,
            reference,
            "V_3_LS_2-",
            Checksum::Crc32c,
            LogServer::Before63,
        ),
        (
            LogVersion::V4,
            value,
            "V_4_LS_1-",
            Checksum::Crc32c,
            LogServer::Before61,
        ),
        (
            LogVersion::V4,
            None,
            "V_4_LS_0-",
            Checksum::Crc32c,
            LogServer::Before63,
        ),
        (
            LogVersion::V5,
            value,
            "V_5-",
            Checksum::Crc32c,
            LogServer::Current,
        ),
        (
            LogVersion::V6,
            reference,
            "V_6-",
            Checksum::Crc32c,
            LogServer::Current,
        ),
        (
            LogVersion::V7,
            reference,
            "V_7-",
            Checksum::Xxh3,
            LogServer::Current,
        ),
    ];
    rows.into_iter()
        .for_each(|(version, spill, prefix, checksum, server)| {
            let options = LogOptions { version, spill };
            assert_eq!(options.prefix(), prefix);
            assert_eq!(options.checksum(), checksum);
            assert_eq!(options.server(), Ok(server));
        });
    let impossible = LogOptions {
        version: LogVersion::V2,
        spill: reference,
    };
    assert_eq!(
        impossible.server().unwrap_err().code,
        ErrorCode::INTERNAL_ERROR
    );
}

#[test]
fn spilling_stops_mattering_with_version_five() {
    let same = |version| {
        [SpillType::Value, SpillType::Reference].map(|spill| LogOptions {
            version,
            spill: Some(spill),
        })
    };
    let [value, reference] = same(LogVersion::V4);
    assert_ne!(value, reference);
    let [value, reference] = same(LogVersion::V5);
    assert_eq!(value, reference);
}

#[test]
fn logs_before_versioned_names_keep_their_plain_names() {
    let name = format!("log-{ID}.sqlite");
    let stores = found(&[&name]);
    assert_eq!(stores[0].component, Component::Log(LogOptions::UNVERSIONED));
    assert_eq!(stores[0].file, name);
    assert_eq!(stores[0].log_queue(), format!("logqueue-{ID}-"));
    assert_eq!(
        stores[0].component.file(stores[0].engine, stores[0].id),
        name
    );
}

#[test]
fn a_restored_queue_keeps_the_label_from_the_disk() {
    let name = format!("log2-LS_1_V_6-{ID}.sqlite");
    let stores = found(&[&name]);
    assert_eq!(stores[0].log_queue(), format!("logqueue-LS_1_V_6-{ID}-"));
}

#[test]
fn log_files_are_announced_like_upstream() {
    let bench = Bench::new(Setting::Simulated);
    let names = [
        format!("log-{ID}.sqlite"),
        format!("log2-V_6-{ID}.sqlite"),
        format!("log2-V_9-{ID}.sqlite"),
        format!("other-{ID}.sqlite"),
    ];
    let listing: Listing = names.iter().map(String::as_str).collect();
    let stores = DiskStore::discovered(&bench, &listing).unwrap();
    assert_eq!(stores.len(), 2);
    assert_eq!(
        bench.kinds(),
        [
            "DiskStoreUnversioned",
            "DiskStoreVersioned",
            "DiskStoreVersionedSuccess",
            "DiskStoreVersioned",
            "DiskStoreMalformedFilename",
        ]
    );
    assert_eq!(bench.severities()[4], Severity::Warning);
    assert_eq!(bench.details(0), [format!("Filename={}", names[0])]);
}

#[test]
fn a_store_without_an_id_is_a_failed_check() {
    let listing: Listing = ["storage-12.sqlite"].into_iter().collect();
    let outcome = DiskStore::discovered(&Bench::new(Setting::Real), &listing);
    assert_eq!(outcome.unwrap_err().code, ErrorCode::INTERNAL_ERROR);
}

#[test]
fn completeness_looks_for_the_same_files_as_upstream() {
    let id = Uid::named(ID).unwrap();
    let rows = [
        (Engine::BTreeV1, vec![".fdb.fdb-wal"]),
        (Engine::BTreeV2, vec![".sqlite.sqlite-wal"]),
        (Engine::Memory, vec!["-1.fdq"]),
        (Engine::RadixTree, vec!["-1.fdr"]),
        (
            Engine::Redwood,
            vec![".redwood-v10.pagerlog", ".redwood-v11.pagerlog"],
        ),
        (
            Engine::RocksDb,
            vec![".rocksdb/CURRENT", ".rocksdb/IDENTITY"],
        ),
        (
            Engine::ShardedRocksDb,
            vec![".shardedrocksdb/CURRENT", ".shardedrocksdb/IDENTITY"],
        ),
    ];
    rows.into_iter().for_each(|(engine, companions)| {
        let store = &found(&[&format!("storage-{id}{}", engine.suffix())])[0];
        let all: Listing = Listing(
            companions
                .iter()
                .map(|companion| format!("storage-{id}{companion}"))
                .collect(),
        );
        assert!(store.is_complete(&all), "{engine:?}");
        all.0.iter().for_each(|missing| {
            let mut partial = Listing(all.0.clone());
            partial.0.remove(missing);
            assert!(!store.is_complete(&partial), "{engine:?} {missing}");
        });
    });
}

#[test]
fn a_real_sqlite_store_is_never_complete() {
    let names = [
        format!("storage-{ID}.sqlite"),
        format!("storage-{ID}.sqlite-wal"),
    ];
    let listing: Listing = names.iter().map(String::as_str).collect();
    assert!(!found(&[&names[0]])[0].is_complete(&listing));
}

#[test]
fn a_log_is_never_complete() {
    let names = [0, 1].map(|half| format!("log2-V_6-{ID}-{half}.fdq"));
    let listing: Listing = names.iter().map(String::as_str).collect();
    assert!(!found(&[&names[0]])[0].is_complete(&listing));
}

#[test]
fn an_unknown_engine_is_reported() {
    let bench = Bench::new(Setting::Real);
    assert_eq!(Engine::recognized(&bench, 3), Ok(Engine::Redwood));
    [(7, "StoreType=none"), (8, "StoreType=unknown")]
        .into_iter()
        .enumerate()
        .for_each(|(index, (code, detail))| {
            assert!(Engine::recognized(&bench, code).is_err());
            assert_eq!(bench.kinds()[index], "UnknownStoreType");
            assert_eq!(bench.details(index), [detail]);
        });
}
