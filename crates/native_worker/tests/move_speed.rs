mod bench;
mod estate;
mod examiner;
#[allow(dead_code)]
mod load;
mod town;

use std::time::{Duration, Instant};

use bench::with_database;
use crustacean_backup::database::{Transaction, transact};
use estate::{PROGRAMS, ZONES, holders, shards};
use futures::future::join_all;
use town::{Program, Town, eventually};

const GIGABYTE: u64 = 1_000_000_000;
const VALUE: usize = 10_000;
const ROWS: usize = 50;
const WRITERS: usize = 16;
const ZONED: &str = "--locality-zoneid";

fn estate() -> Town {
    let mut town = Town::gathering("stateless", &[ZONED, "middle"]);
    ZONES.iter().for_each(|zone| {
        town.join_with(Program::Original, "storage", &[ZONED, zone]);
    });
    ["north", "east"].iter().for_each(|zone| {
        town.join_with(Program::Original, "log", &[ZONED, zone]);
    });
    town.create("double ssd-redwood-1");
    town
}

fn fill(town: &Town, bytes: u64) {
    let batches = bytes as usize / (VALUE * ROWS) / WRITERS;
    with_database(town, async move |database| {
        let writers = (0..WRITERS).map(async |writer| {
            for batch in 0..batches {
                let written = transact(&database, async |transaction| {
                    (0..ROWS).try_for_each(|row| {
                        let key = format!("row/{writer:02}/{batch:06}/{row:02}");
                        let mut value = key.clone().into_bytes();
                        value.resize(VALUE, b'.');
                        transaction.set(key.as_bytes(), &value)
                    })
                });
                written.await.unwrap();
            }
        });
        join_all(writers).await;
    });
}

fn stored(town: &Town, member: usize) -> u64 {
    let listed = town.listed(&town.status(), member);
    let roles = listed.and_then(|process| process["roles"].as_array().cloned());
    let mut roles = roles.into_iter().flatten();
    let storage = roles.find(|role| role["role"] == "storage");
    let bytes = storage.and_then(|role| role["stored_bytes"].as_u64());
    bytes.unwrap_or(0)
}

fn is_calm(town: &Town) -> Option<()> {
    let shards = shards(town);
    let is_still = shards.iter().all(|shard| shard.destinations.is_empty());
    (is_still && holders(town).len() == ZONES.len()).then_some(())
}

fn emptied(program: Program) -> (u64, Duration) {
    let mut town = estate();
    fill(&town, ZONES.len() as u64 * GIGABYTE / 2);
    let member = town.join_with(program, "data_distributor", &[ZONED, "middle"]);
    eventually(120, "the new distributor", || {
        let status = town.status();
        let roles = town.roles(&status, member);
        roles.contains("data_distributor").then_some(())
    });
    eventually(600, "a calm cluster", || {
        is_calm(&town)?;
        std::thread::sleep(Duration::from_secs(20));
        is_calm(&town)
    });
    let bytes = stored(&town, 1);
    let excluded = format!("127.0.0.1:{}", town.members[1].port);
    town.console(&format!("exclude no_wait {excluded}"));
    let began = Instant::now();
    eventually(1_200, "an empty server", || {
        (holders(&town).len() == ZONES.len() - 1).then_some(())
    });
    (bytes, began.elapsed())
}

#[test]
#[ignore = "needs an original fdbserver, fdbcli and a quiet machine"]
fn a_gigabyte_leaves_a_server_next_to_the_original() {
    (0..2).for_each(|round| {
        PROGRAMS.iter().for_each(|program| {
            let (bytes, time) = emptied(*program);
            let pace = bytes as f64 / 1e6 / time.as_secs_f64();
            println!(
                "round {round}, {program:?}: {:.0} MB in {:.1} s, {pace:.1} MB per second",
                bytes as f64 / 1e6,
                time.as_secs_f64()
            );
        });
    });
}
