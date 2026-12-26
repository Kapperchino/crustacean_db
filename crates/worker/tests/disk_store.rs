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
    log_options::{LogLabel, LogOptions, LogVersion, RETIRED},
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
    let readable = |version, spill| LogLabel::Readable(LogOptions { version, spill });
    let value = Some(SpillType::Value);
    let reference = Some(SpillType::Reference);
    let rows = [
        ("", readable(LogVersion::V6, None)),
        ("V_5", readable(LogVersion::V5, None)),
        ("V_5_LS_1", readable(LogVersion::V5, value)),
        ("LS_2_V_6", readable(LogVersion::V6, reference)),
        ("V_7", readable(LogVersion::V7, None)),
        ("V_7_", readable(LogVersion::V7, None)),
        ("_5", readable(LogVersion::V6, None)),
        ("V_7__9", readable(LogVersion::V7, None)),
        ("V_2", LogLabel::Retired),
        ("V_3_LS_1", LogLabel::Retired),
        ("V_4_LS_2", LogLabel::Retired),
        ("LS_2_V_4", LogLabel::Retired),
        ("V", LogLabel::Malformed),
        ("V_", LogLabel::Malformed),
        ("V_1", LogLabel::Malformed),
        ("V_8", LogLabel::Malformed),
        ("V_06", LogLabel::Malformed),
        ("LS_0", LogLabel::Malformed),
        ("LS_3", LogLabel::Malformed),
        ("X_1", LogLabel::Malformed),
        ("__V_7", LogLabel::Malformed),
        ("V_6_X", LogLabel::Malformed),
    ];
    let spill = |label: LogLabel| match label {
        LogLabel::Readable(options) => options.spill,
        LogLabel::Retired | LogLabel::Malformed => None,
    };
    rows.into_iter().for_each(|(label, expected)| {
        let parsed = LogLabel::from(label);
        assert_eq!(parsed, expected, "{label}");
        assert_eq!(spill(parsed), spill(expected), "{label}");
    });
}

#[test]
fn each_log_version_has_its_name_and_checksum() {
    let rows = [
        (LogVersion::V5, "V_5-", Checksum::Crc32c),
        (LogVersion::V6, "V_6-", Checksum::Crc32c),
        (LogVersion::V7, "V_7-", Checksum::Xxh3),
    ];
    rows.into_iter().for_each(|(version, prefix, checksum)| {
        let [value, reference] = [SpillType::Value, SpillType::Reference].map(|spill| LogOptions {
            version,
            spill: Some(spill),
        });
        assert_eq!(value, reference);
        assert_eq!(value.prefix(), prefix);
        assert_eq!(value.checksum(), checksum);
    });
}

#[test]
fn logs_from_before_63_stop_the_worker() {
    let names = [
        format!("log-{ID}.sqlite"),
        format!("log2-V_2-{ID}.sqlite"),
        format!("log2-V_3_LS_1-{ID}.sqlite"),
        format!("log2-V_4_LS_2-{ID}.sqlite"),
    ];
    names.iter().for_each(|name| {
        let bench = Bench::new(Setting::Simulated);
        let listing: Listing = [name.as_str()].into_iter().collect();
        assert_eq!(DiskStore::discovered(&bench, &listing), Err(RETIRED));
        assert_eq!(bench.kinds()[1], "DiskStoreRetired");
        assert_eq!(bench.severities()[1], Severity::Error);
        assert_eq!(bench.details(1), [format!("Filename={name}")]);
    });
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
        format!("log2-V_6-{ID}.sqlite"),
        format!("log2-V_9-{ID}.sqlite"),
        format!("other-{ID}.sqlite"),
    ];
    let listing: Listing = names.iter().map(String::as_str).collect();
    let stores = DiskStore::discovered(&bench, &listing).unwrap();
    assert_eq!(stores.len(), 1);
    assert_eq!(
        bench.kinds(),
        [
            "DiskStoreVersioned",
            "DiskStoreVersionedSuccess",
            "DiskStoreVersioned",
            "DiskStoreMalformedFilename",
        ]
    );
    assert_eq!(bench.severities()[3], Severity::Warning);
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
