mod bench;
mod estate;
mod examiner;
mod load;
mod town;

use std::{
    collections::BTreeSet,
    thread::sleep,
    time::{Duration, Instant},
};

use crustacean_shard_movement::identity::Id;
use estate::{
    CALM, PROGRAMS, Pairs, ZONES, addresses, adjust, copies_per_home, engines, holders, homes,
    in_order, is_described, is_healthy, judged, provinces, quarters, records, shards, spread,
    successor, successor_with, twins,
};
use load::{Load, progress, verified};
use town::{Program, Town, eventually, free_port};

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_lost_server_is_replaced_under_load() {
    PROGRAMS.iter().for_each(|program| {
        let mut town = quarters();
        let mut load = Load::begin(&town.folder, CALM);
        progress(&mut town, &[], &load, 0, 1_000);
        eventually(180, "data on every server", || spread(&town));
        let before = holders(&town);
        let member = successor(&mut town, *program);
        let began = Instant::now();
        town.strike(&[1]);
        let left = eventually(300, "copies elsewhere", || {
            let shards = shards(&town);
            let holders: BTreeSet<Id> = holders(&town);
            let is_whole = shards.iter().all(|shard| shard.sources.len() == 2);
            (is_whole && holders.len() == ZONES.len() - 1).then_some(holders)
        });
        println!("{program:?}: whole again after {:?}", began.elapsed());
        assert!(left.is_subset(&before));
        eventually(120, "a healthy cluster", || is_healthy(&town));
        let rows = verified(&mut town, &[member], &load);
        load.finish();
        judged(&town);
        println!("{program:?}: {rows} rows");
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_changed_engine_renews_every_server_under_load() {
    PROGRAMS.iter().for_each(|program| {
        let mut town = quarters();
        let mut load = Load::begin(&town.folder, CALM);
        progress(&mut town, &[], &load, 0, 1_000);
        eventually(180, "data on every server", || spread(&town));
        let before = holders(&town);
        let member = successor(&mut town, *program);
        let began = Instant::now();
        let answer = town.console("configure storage_migration_type=aggressive ssd-2");
        assert!(answer.contains("Configuration changed"), "{answer}");
        eventually(600, "the new engine everywhere", || {
            let is_renewed = engines(&town) == BTreeSet::from(["\"ssd-2\"".to_owned()]);
            is_healthy(&town).filter(|()| is_renewed)
        });
        println!("{program:?}: renewed after {:?}", began.elapsed());
        assert!(holders(&town).is_disjoint(&before));
        let rows = verified(&mut town, &[member], &load);
        load.finish();
        judged(&town);
        println!("{program:?}: {rows} rows");
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn an_excluded_server_is_emptied_under_load() {
    PROGRAMS.iter().for_each(|program| {
        let mut town = quarters();
        let mut load = Load::begin(&town.folder, CALM);
        progress(&mut town, &[], &load, 0, 1_000);
        eventually(180, "data on every server", || spread(&town));
        let member = successor(&mut town, *program);
        let excluded = format!("127.0.0.1:{}", town.members[1].port);
        let began = Instant::now();
        eventually(300, "an empty server", || {
            let answer = town.console(&format!("exclude {excluded}"));
            answer.contains("It is now safe to remove").then_some(())
        });
        println!("{program:?}: empty after {:?}", began.elapsed());
        assert_eq!(holders(&town).len(), ZONES.len() - 1);
        assert!(shards(&town).iter().all(|shard| shard.sources.len() == 2));
        town.console("include all");
        let began = Instant::now();
        eventually(300, "data on the recruited server", || spread(&town));
        println!("{program:?}: back after {:?}", began.elapsed());
        let rows = verified(&mut town, &[member], &load);
        load.finish();
        eventually(60, "a healthy cluster", || is_healthy(&town));
        judged(&town);
        let shards = shards(&town);
        let begin = &shards[0].begin;
        println!(
            "{program:?}: {rows} rows, {} shards from {begin:?}",
            shards.len()
        );
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_distributor_frozen_in_the_middle_of_moves_changes_nothing_afterwards() {
    let mut town = quarters();
    let mut load = Load::begin(&town.folder, CALM);
    progress(&mut town, &[], &load, 0, 1_000);
    eventually(240, "data on every server", || spread(&town));
    let member = successor(&mut town, Program::Native);
    let excluded = format!("127.0.0.1:{}", town.members[1].port);
    town.console(&format!("exclude no_wait {excluded}"));
    let underway = eventually(60, "moves", || {
        let shards = shards(&town).into_iter();
        let moving = shards.filter(|shard| !shard.destinations.is_empty());
        Some(moving.count()).filter(|moving| *moving > 0)
    });
    town.signal(member, "-STOP");
    println!("frozen with {underway} shards on their way");
    eventually(300, "the other distributor's work", || {
        (holders(&town).len() == ZONES.len() - 1).then_some(())
    });
    let rows = verified(&mut town, &[], &load);
    load.finish();
    let before = eventually(120, "a quiet cluster", || {
        let before = records(&town);
        sleep(Duration::from_secs(15));
        (records(&town) == before).then_some(before)
    });
    town.signal(member, "-CONT");
    let end = eventually(60, "the end of the frozen one", || {
        let ends = ["DataDistributorError", "DataDistributorDied"];
        let ends = ends.map(|kind| town.events_of(member, kind));
        ends.concat().pop()
    });
    sleep(Duration::from_secs(20));
    let after = records(&town);
    println!("{rows} rows, it ended with {:?}", end.get("Error"));
    let mut keys = before.keys().chain(after.keys());
    let changed = keys.find(|key| before.get(*key) != after.get(*key));
    assert_eq!(changed, None, "the records of the shards are untouched");
    judged(&town);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_wiggle_renews_every_server_under_load() {
    PROGRAMS.iter().for_each(|program| {
        let mut town = quarters();
        let mut load = Load::begin(&town.folder, CALM);
        progress(&mut town, &[], &load, 0, 1_000);
        eventually(240, "data on every server", || spread(&town));
        let before = holders(&town);
        let hasty = [
            "--knob_perpetual_wiggle_delay",
            "5",
            "--knob_dd_storage_wiggle_min_ss_age_sec",
            "60",
        ];
        let member = successor_with(&mut town, *program, &hasty);
        let began = Instant::now();
        town.console("configure perpetual_storage_wiggle=1");
        eventually(1_200, "a new server on every process", || {
            holders(&town).is_disjoint(&before).then_some(())
        });
        println!("{program:?}: wiggled after {:?}", began.elapsed());
        let status = town.status();
        let wiggler = status.pointer("/cluster/storage_wiggler/primary").cloned();
        println!("{program:?}: {wiggler:?}");
        town.console("configure perpetual_storage_wiggle=0");
        eventually(180, "a healthy cluster", || is_healthy(&town));
        let rows = verified(&mut town, &[member], &load);
        load.finish();
        judged(&town);
        println!("{program:?}: {rows} rows");
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_range_gets_and_loses_a_further_copy_under_load() {
    PROGRAMS.iter().for_each(|program| {
        let mut town = quarters();
        let mut load = Load::begin(&town.folder, CALM);
        progress(&mut town, &[], &load, 0, 1_000);
        eventually(240, "data on every server", || spread(&town));
        let member = successor(&mut town, *program);
        let copies = |town: &Town| {
            let shards = shards(town);
            let ends = shards.iter().skip(1).map(|next| &next.begin);
            let inside = shards.iter().zip(ends);
            let inside = inside.filter(|(shard, end)| {
                shard.begin.as_ref() < &b"load/08"[..] && end.as_ref() > &b"load/05"[..]
            });
            inside
                .map(|(shard, _)| shard.sources.len())
                .collect::<BTreeSet<_>>()
        };
        [("replication 3", 3), ("default", 2)]
            .iter()
            .for_each(|(change, wanted)| {
                let began = Instant::now();
                let answer = town.console(&format!("rangeconfig set load/05 load/08 {change}"));
                eventually(400, "the wanted copies", || {
                    (copies(&town) == BTreeSet::from([*wanted])).then_some(())
                });
                println!("{program:?}: {change} after {:?} {answer}", began.elapsed());
            });
        let rows = verified(&mut town, &[member], &load);
        load.finish();
        judged(&town);
        println!("{program:?}: {rows} rows");
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_testing_server_is_paired_and_dismissed_under_load() {
    PROGRAMS.iter().for_each(|program| {
        let mut town = quarters();
        let mut load = Load::begin(&town.folder, CALM);
        progress(&mut town, &[], &load, 0, 1_000);
        eventually(240, "data on every server", || spread(&town));
        let member = successor(&mut town, *program);
        let answer = town.console("configure tss ssd-2 count=1");
        ["south", "west"].iter().for_each(|zone| {
            let knobs = ["--locality-zoneid", zone];
            town.join_with(Program::Original, "storage", &knobs);
        });
        let began = Instant::now();
        eventually(400, "a pair", || {
            (twins(&town)
                == Pairs {
                    complete: 1,
                    all: 1,
                })
            .then_some(())
        });
        println!("{program:?}: paired after {:?} {answer}", began.elapsed());
        let answer = town.console("configure tss count=0");
        eventually(400, "no pair", || {
            (twins(&town) == Pairs::default()).then_some(())
        });
        println!("{program:?}: dismissed, {answer}");
        let rows = verified(&mut town, &[member], &load);
        load.finish();
        judged(&town);
        println!("{program:?}: {rows} rows");
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_second_region_is_filled_and_left_under_load() {
    in_order().iter().for_each(|program| {
        let mut town = provinces();
        let region = |id: &str, priority: i32| {
            format!(r#"{{\"datacenters\":[{{\"id\":\"{id}\",\"priority\":{priority}}}]}}"#)
        };
        let regions = [region("dc1", 1), region("dc2", -1)].join(",");
        adjust(&town, &format!("configure regions=[{regions}]"));
        let mut load = Load::begin(&town.folder, CALM);
        progress(&mut town, &[], &load, 0, 1_000);
        let member = successor_with(&mut town, *program, &["--datacenter-id", "dc1"]);
        let copied =
            |town: &Town, wanted| (copies_per_home(town) == BTreeSet::from([wanted])).then_some(());
        eventually(240, "two copies in the first region", || {
            copied(&town, (2, 0))
        });
        let (began, before) = (Instant::now(), load.commits());
        adjust(&town, "configure usable_regions=2");
        eventually(600, "two copies in each region", || copied(&town, (2, 2)));
        println!(
            "{program:?}: both regions after {:?}, {} commits meanwhile",
            began.elapsed(),
            load.commits() - before
        );
        let excluded = format!("127.0.0.1:{}", town.members[7].port);
        let began = Instant::now();
        eventually(400, "an empty server in the second region", || {
            let answer = town.console(&format!("exclude {excluded}"));
            answer.contains("It is now safe to remove").then_some(())
        });
        println!(
            "{program:?}: a far server is empty after {:?}",
            began.elapsed()
        );
        assert_eq!(copies_per_home(&town), BTreeSet::from([(2, 2)]));
        town.console("include all");
        let began = Instant::now();
        adjust(&town, "configure usable_regions=1");
        eventually(600, "the end of the second region", || {
            copied(&town, (2, 0))
        });
        println!("{program:?}: one region after {:?}", began.elapsed());
        let rows = verified(&mut town, &[member], &load);
        load.finish();
        eventually(180, "a healthy cluster", || is_healthy(&town));
        judged(&town);
        println!("{program:?}: {rows} rows");
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_locked_database_is_looked_after_as_well() {
    PROGRAMS.iter().for_each(|program| {
        let mut town = quarters();
        let mut load = Load::begin(&town.folder, CALM);
        progress(&mut town, &[], &load, 0, 1_000);
        eventually(240, "data on every server", || spread(&town));
        let member = successor(&mut town, *program);
        let rows = verified(&mut town, &[member], &load);
        load.finish();
        let locked = town.console("lock");
        assert!(locked.contains("Database locked"), "{locked}");
        let before = homes(&town);
        let excluded = format!("127.0.0.1:{}", town.members[1].port);
        let began = Instant::now();
        town.console(&format!("exclude no_wait {excluded}"));
        eventually(300, "one server less", || {
            let left = homes(&town);
            (left.len() == ZONES.len() - 1 && holders(&town).len() == left.len()).then_some(())
        });
        println!("{program:?}: removed after {:?}", began.elapsed());
        let began = Instant::now();
        town.console("include all");
        eventually(300, "a new server with its record", || {
            let now = homes(&town);
            let new = now.keys().find(|id| !before.contains_key(id))?;
            is_described(&town, *new).then_some(())
        });
        println!("{program:?}: hired after {:?}", began.elapsed());
        println!("{program:?}: {rows} rows");
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_server_that_moves_house_is_followed_under_load() {
    PROGRAMS.iter().for_each(|program| {
        let mut town = quarters();
        let mut load = Load::begin(&town.folder, CALM);
        progress(&mut town, &[], &load, 0, 1_000);
        eventually(240, "data on every server", || spread(&town));
        let member = successor(&mut town, *program);
        let before = addresses(&town);
        let old = town.members[1].port;
        let moved = before.iter().find(|(_, port)| **port == old);
        let moved = *moved.unwrap().0;
        town.strike(&[1]);
        let new = free_port();
        let data = |port: u16| town.folder.join(format!("data-{port}"));
        std::fs::rename(data(old), data(new)).unwrap();
        town.join_at_with(
            Program::Original,
            "storage",
            new,
            &["--locality-zoneid", "attic"],
        );
        let began = Instant::now();
        eventually(120, "the same server at its new address", || {
            (addresses(&town).get(&moved) == Some(&new)).then_some(())
        });
        eventually(180, "a healthy cluster", || is_healthy(&town));
        println!("{program:?}: followed after {:?}", began.elapsed());
        assert!(holders(&town).contains(&moved), "it keeps its shards");
        let began = Instant::now();
        eventually(300, "an empty server", || {
            let answer = town.console(&format!("exclude 127.0.0.1:{new}"));
            answer.contains("It is now safe to remove").then_some(())
        });
        println!("{program:?}: empty after {:?}", began.elapsed());
        assert!(!holders(&town).contains(&moved));
        let rows = verified(&mut town, &[member], &load);
        load.finish();
        judged(&town);
        println!("{program:?}: {rows} rows");
    });
}

const WAKE: Duration = Duration::from_millis(250);
const DRAG: Duration = Duration::from_millis(2_500);
const SMALL_LAGS: [&str; 4] = [
    "--knob_dd_ss_failure_versionlag",
    "1500000",
    "--knob_dd_ss_allowed_versionlag",
    "750000",
];

fn dragged<T>(town: &Town, member: usize, mut attempt: impl FnMut() -> Option<T>) -> T {
    let began = Instant::now();
    let mut found = None;
    while found.is_none() {
        assert!(
            began.elapsed().as_secs() < 400,
            "waited for the slow server"
        );
        (0..4).for_each(|_| {
            town.signal(member, "-STOP");
            sleep(DRAG);
            town.signal(member, "-CONT");
            sleep(WAKE);
        });
        found = attempt();
    }
    found.unwrap()
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_server_that_falls_behind_is_spared_until_it_has_caught_up() {
    PROGRAMS.iter().for_each(|program| {
        let mut town = quarters();
        let mut load = Load::begin(&town.folder, CALM);
        progress(&mut town, &[], &load, 0, 1_000);
        let member = successor_with(&mut town, *program, &SMALL_LAGS);
        eventually(240, "data on every server", || spread(&town));
        let seen = |town: &Town, kind: &str| town.events_of(member, kind).pop();
        let began = Instant::now();
        let behind = dragged(&town, 1, || seen(&town, "SSVersionDiffLarge"));
        println!(
            "{program:?}: noticed after {:?} at {:?}",
            began.elapsed(),
            behind.get("VersionLag")
        );
        let caught_up = eventually(300, "the server caught up", || {
            seen(&town, "SSVersionDiffNormal")
        });
        println!(
            "{program:?}: caught up at {:?}",
            caught_up.get("VersionLag")
        );
        let rows = verified(&mut town, &[member], &load);
        load.finish();
        eventually(300, "a healthy cluster", || is_healthy(&town));
        judged(&town);
        println!("{program:?}: {rows} rows");
    });
}
