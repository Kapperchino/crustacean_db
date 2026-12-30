#[allow(dead_code)]
mod index;
mod load;
mod raw;
mod team;
#[allow(dead_code)]
mod town;
use std::{collections::BTreeMap, thread, time::Duration};

use crustacean_backup::database::{Database, Dialect, Transaction};
use crustacean_core::{error::ErrorCode, key::KeyRange, protocol::Row, version::Version};
use crustacean_wire::interface::storage::{GetMappedKeyValuesReply, Mapped};
use fastrand::Rng;
use index::{PARTS, RECORDS, Survey, entry, has_parts, part_key, part_of, text};
use load::visit;
use team::ZONE;
use town::{Program, Town, eventually};

const SMALL_SHARDS: [&str; 6] = [
    "--knob_min_shard_bytes",
    "20000",
    "--knob_shard_bytes_per_sqrt_bytes",
    "0",
    ZONE,
    "north",
];
const STEP: i64 = 25;
const ROUNDS: usize = 400;
const ROUTES: [&str; 4] = [
    "QuickGetValueHit",
    "QuickGetValueMiss",
    "QuickGetKeyValuesHit",
    "QuickGetKeyValuesMiss",
];

fn scattered(second: Program) -> (Town, usize) {
    let mut town = Town::gathering("stateless", &SMALL_SHARDS);
    town.join_with(Program::Original, "log", &[ZONE, "north"]);
    town.join_with(Program::Original, "log", &[ZONE, "south"]);
    let watched = town.join_with(second, "storage", &[ZONE, "east"]);
    town.join_with(Program::Original, "storage", &[ZONE, "west"]);
    town.join_with(Program::Original, "storage", &[ZONE, "south"]);
    town.create("double ssd-redwood-1");
    index::stow(&town);
    (town, watched)
}

fn parts_of(record: i64) -> Vec<Row> {
    let parts = 0..PARTS * i64::from(has_parts(record));
    parts
        .map(|part| Row {
            key: part_key(record, part),
            value: text(record, part),
        })
        .collect()
}

fn agrees(record: i64, mapped: &Mapped) {
    match mapped {
        Mapped::Range(found) => assert_eq!(found.result.rows, parts_of(record), "{record}"),
        Mapped::Value(found) => {
            let part = part_of(record);
            assert_eq!(found.key, part_key(record, part));
            let parts = parts_of(record);
            let expected = parts.into_iter().nth(part as usize).map(|row| row.value);
            assert_eq!(found.result, expected, "{record}/{part}");
        }
    }
}

fn judged(first: i64, reply: &GetMappedKeyValuesReply) -> usize {
    match reply.error {
        Some(code) => {
            assert_eq!(code, ErrorCode::WRONG_SHARD_SERVER);
            0
        }
        None => {
            assert_eq!(reply.rows.len(), STEP as usize);
            let rows = (first..).zip(&reply.rows);
            rows.for_each(|(record, row)| agrees(record, &row.mapped));
            let ends = [0, STEP - 1].map(|place| &reply.rows[place as usize].row.key);
            assert_eq!(ends, [&entry(first), &entry(first + STEP - 1)]);
            reply.rows.len()
        }
    }
}

type Tally = BTreeMap<u16, usize>;

fn surveyed(town: &Town) -> Tally {
    visit(&town.folder, async |database| {
        let servers = raw::servers(&database).await;
        assert_eq!(servers.len(), 3);
        let mut chance = Rng::with_seed(3);
        let mut tally = Tally::new();
        for round in 0..ROUNDS {
            let first = chance.i64(0..RECORDS - STEP);
            let mapper = [index::to_parts(), index::to_one_part()][round % 2].clone();
            let transaction = database.begin(Dialect::Native);
            let version: Version = transaction.read_version().await.unwrap();
            let range = KeyRange::new(entry(first), entry(first + STEP)).unwrap();
            let survey = Survey::of(&range, mapper, version);
            for (port, server) in &servers {
                let door = server.get_mapped_key_values();
                let reply = raw::ask(&database, &door, |reply| survey.asked(reply)).await;
                let reply = reply.unwrap();
                *tally.entry(*port).or_default() += judged(first, &reply);
            }
        }
        tally
    })
}

fn routes(town: &Town, member: usize) -> [i64; 4] {
    let metrics = town.events_of(member, "StorageMetrics");
    ROUTES.map(|route| {
        let totals = metrics.iter().filter_map(|event| {
            let total = event.get(route)?.split(' ').next_back()?;
            total.parse::<i64>().ok()
        });
        totals.max().unwrap_or(0)
    })
}

fn found_elsewhere(second: Program) {
    let (town, watched) = scattered(second);
    let tally = eventually(300, "lookups here and elsewhere", || {
        let tally = surveyed(&town);
        thread::sleep(Duration::from_secs(6));
        let is_complete = routes(&town, watched).iter().all(|total| *total > 0);
        is_complete.then_some(tally)
    });
    let rows = tally[&town.members[watched].port];
    println!(
        "{second:?}: {rows} rows of its own index, {ROUTES:?} {:?}, all servers {tally:?}",
        routes(&town, watched)
    );
    assert!(rows > 0);
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn an_original_finds_the_records_of_other_servers() {
    found_elsewhere(Program::Original);
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn a_native_server_finds_the_records_of_other_servers() {
    found_elsewhere(Program::Native);
}
