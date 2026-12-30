mod bench;
mod studio;
mod town;

use std::{collections::BTreeSet, net::Ipv4Addr, rc::Rc, thread::sleep, time::Duration};

use bench::{Bench, place, visit, with_database};
use bytes::Bytes;
use crustacean_backup::database::{Dialect, Privilege, Row, Transaction, transact};
use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_knobs::book::Knobs;
use crustacean_native_database::{
    database::NativeDatabase, tenant::NativeTenant, transaction::NativeTransaction,
};
use crustacean_native_network::service::Remote;
use crustacean_native_worker::{
    distributor::{
        mover::{Depot, NativeMover, recorded},
        settings::Settings,
        stock::NativeStock,
    },
    key_servers::assignment,
    voice::Voice,
};
use crustacean_runtime::host::Host;
use crustacean_shard_movement::{
    database::{Database as _, Dialect as Tongue, Privilege as Capability, Transaction as _},
    enquiries::poll_lease,
    identity::Id,
    inventory::{ModeCheck, Request, take_inventory},
    lease::Lease,
    mover::Mover,
    reasons::MOVE_KEYS_CONFLICT,
    region_map::{Portion, RegionMap},
};
use crustacean_wire::{
    address::Host as Machine,
    domain::Flag,
    interface::{
        distributor::{
            DataDistributorInterface, DistributorExclusionSafetyRequest, DistributorMetricsRequest,
            StorageWigglerStateRequest, TenantsOverQuotaRequest,
        },
        management::StorageMetadata,
        proxy::Exclusion,
    },
    uid::Uid,
};
use studio::Studio;
use town::{Event, Program, Town, eventually};

const ZONES: [&str; 4] = ["north", "east", "south", "west"];
const SMALL_SHARDS: [&str; 4] = [
    "--knob_min_shard_bytes",
    "40000",
    "--knob_shard_bytes_per_sqrt_bytes",
    "0",
];
const KEY_SERVERS: &[u8] = b"\xff/keyServers/";
const SERVER_LIST: &[u8] = b"\xff/serverList/";
const ROWS: usize = 3_000;

fn quarters() -> Town {
    housed_in(&ZONES, &SMALL_SHARDS)
}

fn housed_in(zones: &[&'static str], knobs: &[&'static str]) -> Town {
    let zoned = |zone: &'static str| [&["--locality-zoneid", zone], knobs].concat();
    let mut town = Town::gathering("stateless", &zoned("middle"));
    zones.iter().for_each(|zone| {
        town.join_with(Program::Original, "storage", &zoned(zone));
    });
    ["log", "log"].iter().zip(ZONES).for_each(|(class, zone)| {
        town.join_with(Program::Original, class, &zoned(zone));
    });
    town.create("double ssd-redwood-1");
    town
}

fn mover_of(database: &NativeDatabase) -> NativeMover {
    let voice = Voice {
        host: database.host().clone(),
        id: Uid::random(),
    };
    let settings = Settings::try_from(&Knobs::default()).unwrap();
    NativeMover::new(
        &Depot::new(voice, database.network(), database, settings),
        Rc::default(),
    )
}

async fn rows(database: &NativeDatabase, prefix: &'static [u8]) -> Vec<Row> {
    let range = KeyRange::starting_with(Bytes::from_static(prefix));
    let read = transact(database, async |transaction| {
        transaction.claim(Privilege::ReadSystemKeys)?;
        transaction.claim(Privilege::ReadLockAware)?;
        transaction.scan(&range, 100_000).await?.complete()
    });
    read.await.unwrap()
}

async fn fill(database: &NativeDatabase) {
    for part in 0..30 {
        let written = transact(database, async |transaction| {
            (part * ROWS / 30..(part + 1) * ROWS / 30).try_for_each(|row| {
                let key = format!("row/{row:05}");
                transaction.set(key.as_bytes(), &[b'v'; 1_000])
            })
        });
        written.await.unwrap();
    }
}

fn shards(town: &Town) -> usize {
    with_database(town, async |database| {
        rows(&database, KEY_SERVERS).await.len()
    })
}

fn settled(town: &Town) -> Option<()> {
    let status = town.status();
    let state = status.pointer("/cluster/data/state/name")?;
    (state == "healthy" && shards(town) > 12).then_some(())
}

fn spread(town: &Town) -> Option<()> {
    let holders = with_database(town, async |database| {
        let homes = rows(&database, KEY_SERVERS).await.into_iter();
        let homes = homes.map(|row| assignment(&row.value, &[]).unwrap().sources);
        let holders = homes.flatten().map(|server| server.0);
        holders.collect::<BTreeSet<_>>()
    });
    settled(town).filter(|()| holders.len() == ZONES.len())
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn an_inventory_agrees_with_the_records_of_the_original() {
    let town = quarters();
    with_database(&town, async |database| fill(&database).await);
    eventually(120, "many healthy shards", || settled(&town));
    with_database(&town, async |database| {
        let mover = mover_of(&database);
        let stock = NativeStock::new(database.network(), &database);
        let lease = Lease::read(mover.clone()).await.unwrap();
        let request = Request {
            lease,
            remote_datacenters: Vec::new(),
            mode_check: ModeCheck::Respected,
        };
        let inventory = take_inventory(mover.clone(), stock.clone(), request);
        let inventory = inventory.await.unwrap();
        let recorded_homes = rows(&database, KEY_SERVERS).await;
        let recorded_homes: Vec<(Bytes, BTreeSet<Id>)> = recorded_homes
            .iter()
            .map(|row| {
                let holders = assignment(&row.value, &[]).unwrap().sources;
                let holders = holders.iter().map(|server| Id(server.0)).collect();
                (row.key.slice(KEY_SERVERS.len()..), holders)
            })
            .collect();
        let homes: Vec<(Bytes, BTreeSet<Id>)> = inventory
            .homes
            .iter()
            .map(|home| {
                let holders = home.sources.primary.iter().copied().collect();
                (home.begin.clone(), holders)
            })
            .collect();
        assert_eq!(homes, recorded_homes);
        assert_eq!(inventory.mode, 1);
        let shelves = stock.shelves();
        let listed = rows(&database, SERVER_LIST).await;
        let known: BTreeSet<Id> = shelves.tenants.iter().map(|one| one.store.id()).collect();
        assert_eq!((listed.len(), known.len()), (4, 4));
        for tenant in &shelves.tenants {
            assert_eq!(tenant.class.kind, 1, "{:?}", tenant.class);
            let key = mover.metadata_key(tenant.store.id());
            let stored = transact(&database, async |transaction| {
                transaction.claim(Privilege::ReadSystemKeys)?;
                transaction.get(&key).await
            });
            let stored = stored.await.unwrap().expect("the original's record");
            let details: StorageMetadata = recorded(&stored).unwrap();
            let age = mover.timer() - details.created;
            assert!((0.0..600.0).contains(&age), "{age}");
            println!(
                "{} is {age:.0} s old, {:?}",
                tenant.store.id(),
                details.store
            );
        }
        println!(
            "{} shards, {} teams, {} servers",
            homes.len(),
            inventory.primary_teams.len(),
            known.len()
        );
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn the_lease_passes_between_both_programs() {
    let town = quarters();
    eventually(60, "a distributor", || {
        let taken = town.events_of(0, "DDInitTookMoveKeysLock");
        (!taken.is_empty()).then_some(())
    });
    with_database(&town, async |database| {
        let mover = mover_of(&database);
        let before = Lease::read(mover.clone()).await.unwrap();
        let lease = Lease::take(mover.clone()).await.unwrap();
        assert_eq!(lease.previous_owner, before.previous_owner);
        let ended = poll_lease(mover.clone(), lease).await;
        assert_eq!(ended.unwrap_err().code, MOVE_KEYS_CONFLICT);
        let after = Lease::read(mover).await.unwrap();
        assert_ne!(after.previous_owner, lease.owner);
        println!(
            "{} -> {} -> {}",
            before.previous_owner, lease.owner, after.previous_owner
        );
    });
    town.keeps("still", "alive");
}

const HOMES: [&str; 9] = ["a", "a", "b", "b", "c", "c", "d", "d", "e"];

fn crowded() -> Town {
    let mut town = Town::gathering("stateless", &["--locality-zoneid", "middle"]);
    HOMES.iter().for_each(|zone| {
        town.join_with(Program::Original, "storage", &["--locality-zoneid", zone]);
    });
    ["a", "b", "c"].iter().for_each(|zone| {
        town.join_with(Program::Original, "log", &["--locality-zoneid", zone]);
    });
    town.create("triple ssd-redwood-1");
    town
}

fn number(event: &Event, name: &str) -> i64 {
    event[name].parse().unwrap()
}

const PROGRAMS: [Program; 2] = [Program::Original, Program::Native];

fn complete(town: &Town, member: usize) -> Option<Event> {
    let events = town.events_of(member, "TeamCollectionInfo");
    let last = events.into_iter().next_back()?;
    let has_everyone = number(&last, "DesiredTeams") == 45;
    let has_built = number(&last, "CurrentServerTeams") >= 45;
    (has_everyone && has_built).then_some(last)
}

fn distributes(town: &Town, member: usize) -> Option<()> {
    let status = town.status();
    let roles = town.roles(&status, member);
    roles.contains("data_distributor").then_some(())
}

fn successor(town: &mut Town, program: Program, knobs: &[&str]) -> usize {
    let member = town.join_with(program, "data_distributor", knobs);
    eventually(90, "the new distributor", || distributes(town, member));
    member
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn teams_are_built_as_the_original_builds_them() {
    let mut town = crowded();
    eventually(120, "the teams of the first distributor", || {
        complete(&town, 0)
    });
    town.keeps("some", "row");
    let figures = PROGRAMS.map(|program| {
        let member = successor(&mut town, program, &["--locality-zoneid", "middle"]);
        let built = eventually(90, "its teams", || complete(&town, member));
        let names = [
            "Primary",
            "DesiredTeams",
            "MaxTeams",
            "StorageTeamSize",
            "CurrentMachineTeams",
            "CurrentHealthyMachineTeams",
            "DesiredMachineTeams",
            "TotalHealthyMachines",
        ];
        let least = number(&built, "MinTeamsOnServer");
        let teams = number(&built, "CurrentServerTeams");
        println!("{program:?}: {teams} teams, at least {least} on a server");
        assert!(least >= 10, "{built:?}");
        town.stop(member);
        names.map(|name| (name, number(&built, name)))
    });
    assert_eq!(figures[0], figures[1]);
    town.keeps("still", "alive");
}

fn distributor(bench: &Bench) -> DataDistributorInterface {
    let known = bench.information.distributor.clone();
    known.expect("a distributor is known")
}

async fn weighed(bench: &Bench, range: KeyRange, limit: i32, middle: Flag) -> String {
    let metrics: Remote<DistributorMetricsRequest> =
        Remote::at(&bench.network, place(&distributor(bench).get_metrics));
    let reply = metrics.ask(|reply| DistributorMetricsRequest {
        range: range.clone(),
        limit,
        reply,
        only_middle: middle,
    });
    let reply = reply.await.unwrap();
    let shards = reply.shards.iter();
    let shards = shards.map(|shard| format!("{}={}", shard.begin.escape_ascii(), shard.bytes));
    let shards: Vec<String> = shards.collect();
    format!(
        "{} {:?}: {}",
        shards.len(),
        reply.middle_shard_size,
        shards.join(" ")
    )
}

async fn is_safe(bench: &Bench, ports: &[u16]) -> Flag {
    let safety: Remote<DistributorExclusionSafetyRequest> = Remote::at(
        &bench.network,
        place(&distributor(bench).check_exclusion_safety),
    );
    let exclusions: Vec<Exclusion> = ports
        .iter()
        .map(|port| Exclusion {
            ip: Machine {
                ip: Ipv4Addr::LOCALHOST.into(),
            },
            port: i32::from(*port),
        })
        .collect();
    let reply = safety.ask(|reply| DistributorExclusionSafetyRequest {
        exclusions: exclusions.clone(),
        reply,
    });
    reply.await.unwrap().safe
}

fn interviewed(town: &Town) -> Vec<String> {
    let ports: Vec<u16> = town.members.iter().map(|member| member.port).collect();
    visit(town, &[0], async move |bench| {
        let rows = || KeyRange::starting_with(Bytes::from_static(b"row/"));
        let everything = KeyRange::until_key(Bytes::from_static(b"\xff\xff"));
        let mut answers = vec![
            format!("shards {}", weighed(&bench, rows(), 1_000, Flag::Off).await),
            format!("five {}", weighed(&bench, rows(), 5, Flag::Off).await),
            format!(
                "middle {}",
                weighed(&bench, everything, 1_000, Flag::On).await
            ),
        ];
        let machine: u16 = 0;
        let asked: [&[u16]; 5] = [&[], &ports[1..2], &ports[1..3], &ports[1..5], &[machine]];
        for ports in asked {
            let safe = is_safe(&bench, ports).await;
            answers.push(format!("{} of 4 servers away: {safe:?}", ports.len()));
        }
        let interface = distributor(&bench);
        let wiggler: Remote<StorageWigglerStateRequest> =
            Remote::at(&bench.network, place(&interface.get_wiggler_state));
        let wiggler = wiggler.ask(|reply| StorageWigglerStateRequest { reply });
        answers.push(format!("{:?}", wiggler.await.unwrap()));
        let tenants: Remote<TenantsOverQuotaRequest> =
            Remote::at(&bench.network, place(&interface.get_tenants_over_quota));
        let tenants = tenants.ask(|reply| TenantsOverQuotaRequest { reply });
        answers.push(format!("{:?}", tenants.await.unwrap()));
        answers
    })
}

fn described(town: &Town) -> Vec<String> {
    let status = town.status();
    let places = [
        "/cluster/data/state",
        "/cluster/data/team_trackers",
        "/cluster/data/partitions_count",
        "/cluster/data/moving_data/in_flight_bytes",
        "/cluster/data/moving_data/in_queue_bytes",
        "/cluster/storage_wiggler",
        "/cluster/database_available",
    ];
    let shown = places.map(|place| format!("{place}: {:?}", status.pointer(place)));
    shown.to_vec()
}

#[derive(Clone, Copy)]
enum Door {
    Open,
    Locked,
}

fn answers_are_compared(door: Door) {
    let mut town = quarters();
    with_database(&town, async |database| fill(&database).await);
    eventually(120, "many healthy shards", || settled(&town));
    match door {
        Door::Open => {}
        Door::Locked => assert!(town.console("lock").contains("Database locked")),
    }
    let accounts = PROGRAMS.map(|program| {
        let knobs = [&["--locality-zoneid", "middle"], &SMALL_SHARDS[..]].concat();
        let member = successor(&mut town, program, &knobs);
        eventually(90, "its teams", || {
            let built = town.events_of(member, "TeamCollectionInfo").pop()?;
            (number(&built, "CurrentServerTeams") >= 6).then_some(())
        });
        eventually(60, "health", || settled(&town));
        sleep(Duration::from_secs(12));
        let account = [interviewed(&town), described(&town)].concat();
        let grave = town.events(member).into_iter();
        let grave: Vec<Event> = grave.filter(|event| event["Severity"] == "40").collect();
        assert!(grave.is_empty(), "{grave:?}");
        town.stop(member);
        account
    });
    accounts[0]
        .iter()
        .zip(&accounts[1])
        .for_each(|(original, native)| {
            let shown: String = original.chars().take(230).collect();
            println!("{shown}");
            assert_eq!(original, native);
        });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn questions_are_answered_as_the_original_answers_them() {
    answers_are_compared(Door::Open);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn questions_are_answered_while_the_database_is_locked() {
    answers_are_compared(Door::Locked);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_frozen_distributor_steps_back_after_the_next_has_the_lock() {
    let mut town = quarters();
    let member = successor(&mut town, Program::Native, &["--locality-zoneid", "middle"]);
    let owner = |town: &Town| {
        with_database(town, async |database| {
            Lease::read(mover_of(&database))
                .await
                .unwrap()
                .previous_owner
        })
    };
    let ours = eventually(60, "the lock in our hands", || {
        let taken = town
            .events_of(member, "TakeMoveKeysLockTransaction")
            .pop()?;
        let owner = owner(&town);
        (taken["MyOwner"] == owner.to_string()).then_some(owner)
    });
    town.signal(member, "-STOP");
    let next = eventually(90, "the lock in other hands", || {
        let owner = owner(&town);
        (owner != ours).then_some(owner)
    });
    town.signal(member, "-CONT");
    eventually(60, "the end of the frozen one", || {
        let ends = ["DataDistributorDied", "DataDistributorHalted"];
        let ends = ends.map(|kind| town.events_of(member, kind));
        ends.concat().pop()
    });
    let after = owner(&town);
    println!("{ours} -> {next} -> {after}");
    assert_ne!(after, ours);
    town.keeps("still", "alive");
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn distributors_of_both_programs_take_turns() {
    let mut town = quarters();
    let member = successor(&mut town, Program::Native, &["--locality-zoneid", "middle"]);
    (0..4).for_each(|round| {
        town.strike(&[member]);
        eventually(90, "an original in its place", || {
            let status = town.status();
            let others = 0..town.members.len();
            let mut others = others.filter(|other| *other != member);
            others.find(|other| town.roles(&status, *other).contains("data_distributor"))
        });
        town.keeps("round", &round.to_string());
        town.resume(member);
        eventually(90, "ours again", || distributes(&town, member));
    });
    town.console("datadistribution off");
    eventually(60, "the idle distributor", || {
        town.events_of(member, "DataDistributionDisabled").pop()
    });
    town.console("datadistribution on");
    let idle = town.events_of(member, "DataDistributionDisabled").len();
    eventually(60, "the active distributor", || {
        town.events_of(member, "DataDistributionEnabled").pop()
    });
    println!("four turns, {idle} idle reports");
    town.keeps("still", "alive");
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_snapshot_reaches_the_same_processes() {
    let roles = PROGRAMS.map(|program| {
        let studio = Studio::open(program);
        let copier = studio.copier();
        let allowed = ["--whitelist-binpath", &copier];
        let mut town = Town::found_with(&["unset"], &allowed);
        let member = town.join_with(program, "data_distributor", &allowed);
        eventually(90, "the distributor", || distributes(&town, member));
        let taken = eventually(60, "the snapshot", || {
            let answer = town.console(&format!("snapshot {copier}"));
            answer
                .contains("Snapshot command succeeded")
                .then_some(answer)
        });
        println!("{program:?}: {taken}");
        town.keeps("still", "alive");
        eventually(60, "distribution after the snapshot", || {
            distributes(&town, member)
        });
        studio.taken()
    });
    println!("{:?}", roles[1]);
    assert_eq!(roles[0], roles[1]);
}

fn adjust(town: &Town, change: &str) {
    eventually(120, "the changed configuration", || {
        let answer = town.console(change);
        answer.contains("Configuration changed").then_some(())
    });
}

fn arrange(town: &Town, first: i32, second: i32) {
    let region = |id: &str, priority: i32| {
        format!(r#"{{\"datacenters\":[{{\"id\":\"{id}\",\"priority\":{priority}}}]}}"#)
    };
    let regions = [region("dc1", first), region("dc2", second)].join(",");
    adjust(town, &format!("configure regions=[{regions}]"));
}

fn latest(town: &Town, member: usize, kind: &str, primary: &str) -> Option<Event> {
    let mut events = town.events_of(member, kind).into_iter();
    events.rfind(|event| event["Primary"] == primary)
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn both_regions_have_the_teams_of_the_original() {
    let near = ["--datacenter-id", "dc1", "--locality-zoneid", "near"];
    let far = ["--datacenter-id", "dc2", "--locality-zoneid", "far"];
    let own = ["--datacenter-id", "dc1", "--locality-zoneid", "own"];
    let mut town = Town::found_with(&["unset"], &near);
    town.join_with(Program::Original, "unset", &far);
    town.keeps("some", "row");
    arrange(&town, 1, -1);
    adjust(&town, "configure usable_regions=2");
    let is_healthy = |town: &Town| {
        let status = town.status();
        let trackers = status.pointer("/cluster/data/team_trackers")?.as_array()?;
        let state = status.pointer("/cluster/data/state/name")?;
        (state == "healthy" && trackers.len() == 2).then(|| format!("{trackers:?}"))
    };
    eventually(180, "both regions", || is_healthy(&town));
    let accounts = PROGRAMS.map(|program| {
        let member = successor(&mut town, program, &own);
        let teams = ["1", "0"].map(|primary| {
            let built = eventually(120, "the teams of a region", || {
                let built = latest(&town, member, "TeamCollectionInfo", primary)?;
                (number(&built, "CurrentServerTeams") > 0).then_some(built)
            });
            let names = ["CurrentServerTeams", "DesiredTeams", "TotalHealthyMachines"];
            names.map(|name| number(&built, name))
        });
        let trackers = eventually(90, "a healthy state", || is_healthy(&town));
        town.stop(member);
        (teams, trackers)
    });
    println!("{:?}", accounts[1]);
    assert_eq!(accounts[0], accounts[1]);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn tenants_over_their_quota_are_named() {
    let knobs = [
        "--knob_tenant_cache_storage_usage_refresh_interval",
        "3",
        "--knob_tenant_cache_storage_quota_refresh_interval",
        "3",
    ];
    let named = PROGRAMS.map(|program| {
        let mode = "single memory tenant_mode=optional_experimental";
        let mut town = Town::configured(&["unset"], &knobs, mode);
        successor(&mut town, program, &knobs);
        ["barn", "shed"].iter().for_each(|name| {
            town.console(&format!("tenant create {name} tenant_group={name}s"));
        });
        with_database(&town, async |database| {
            let tenant = NativeTenant::open(&database, Bytes::from_static(b"barn"));
            let transaction = NativeTransaction::begin_in(&database, Dialect::Native, Some(tenant));
            (0..40).for_each(|row| {
                let key = format!("sack/{row:02}");
                transaction.set(key.as_bytes(), &[b'g'; 9_000]).unwrap();
            });
            transaction.commit().await.unwrap();
        });
        let over = |town: &Town| {
            visit(town, &[0], async |bench| {
                let interface = distributor(&bench);
                let tenants: Remote<TenantsOverQuotaRequest> =
                    Remote::at(&bench.network, place(&interface.get_tenants_over_quota));
                let tenants = tenants.ask(|reply| TenantsOverQuotaRequest { reply });
                tenants.await.unwrap().tenants
            })
        };
        assert_eq!(over(&town), Vec::<i64>::new());
        town.console("quota set barns storage 100000");
        town.console("quota set sheds storage 100000");
        let named = eventually(60, "the tenant over its quota", || {
            Some(over(&town)).filter(|named| !named.is_empty())
        });
        town.console("quota set barns storage 100000000");
        eventually(60, "nobody over the quota", || {
            over(&town).is_empty().then_some(())
        });
        println!("{program:?}: {named:?}");
        named.len()
    });
    assert_eq!(named, [1, 1]);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn excluded_servers_and_sheltered_zones_are_heeded() {
    let mut town = quarters();
    let hasty = ["--knob_data_distribution_failure_reaction_time", "5"];
    let knobs = [&["--locality-zoneid", "middle"], &SMALL_SHARDS[..], &hasty].concat();
    with_database(&town, async |database| fill(&database).await);
    eventually(180, "data on every server", || spread(&town));
    let member = successor(&mut town, Program::Native, &knobs);
    let seen = |town: &Town| {
        let watched = town.events_of(member, "TotalDataInFlight").pop()?;
        Some([
            watched["UnhealthyServers"].clone(),
            watched["HighestPriority"].clone(),
        ])
    };
    let seems = |town: &Town, wanted: [&str; 2]| (seen(town)? == wanted).then_some(());
    eventually(90, "calm", || seems(&town, ["0", "140"]));
    let excluded = format!("127.0.0.1:{}", town.members[1].port);
    town.console(&format!("exclude no_wait {excluded}"));
    eventually(60, "the excluded server", || seems(&town, ["1", "700"]));
    let undesired = town
        .events_of(member, "UndesiredStorageServer")
        .pop()
        .unwrap();
    assert_eq!(undesired["Excluded"], excluded);
    town.console("include all");
    eventually(60, "calm after the exclusion", || {
        seems(&town, ["0", "140"])
    });
    town.console("maintenance on north 600");
    eventually(30, "the maintenance", || {
        town.events_of(member, "MaintenanceZoneStart").pop()
    });
    town.signal(1, "-STOP");
    sleep(Duration::from_secs(45));
    assert_eq!(seen(&town).unwrap()[0], "0", "the zone is sheltered");
    town.console("maintenance off");
    eventually(60, "the frozen server", || seems(&town, ["1", "800"]));
    town.signal(1, "-CONT");
    eventually(90, "calm after the freeze", || seems(&town, ["0", "140"]));
    println!("excluded, included, sheltered, frozen and healthy again");
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn an_exclusion_makes_the_same_teams_equally_urgent() {
    let urgencies = PROGRAMS.map(|program| {
        let mut town = quarters();
        with_database(&town, async |database| fill(&database).await);
        eventually(180, "data on every server", || spread(&town));
        let knobs = [&["--locality-zoneid", "middle"], &SMALL_SHARDS[..]].concat();
        let member = successor(&mut town, program, &knobs);
        sleep(Duration::from_secs(40));
        let excluded = format!("127.0.0.1:{}", town.members[1].port);
        town.console(&format!("exclude no_wait {excluded}"));
        eventually(60, "the changed teams", || {
            town.events_of(member, "ServerTeamPriorityChange").pop()
        });
        sleep(Duration::from_secs(3));
        let changes = town.events_of(member, "ServerTeamPriorityChange");
        let changes = changes.iter().map(|change| change["Priority"].clone());
        let urgencies: BTreeSet<String> = changes.collect();
        println!("{program:?}: {urgencies:?}");
        urgencies
    });
    assert_eq!(urgencies[0], urgencies[1]);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn changes_of_the_same_and_of_neighbouring_shards_conflict() {
    let town = quarters();
    town.keeps("some", "row");
    let outcomes = with_database(&town, async |database| {
        let mover = mover_of(&database);
        let map = RegionMap::key_servers();
        let portion = Portion {
            rows: 2_000,
            bytes: 100_000,
        };
        let changed = async |dialect, begin: &'static str, end: &'static str| {
            let transaction = mover.database().begin(dialect);
            transaction.claim(Capability::FirstInLine);
            transaction.claim(Capability::ChangeSystemKeys);
            let keys = KeyRange::new(begin.into(), end.into()).unwrap();
            let regions = map.read(&transaction, &keys, portion).await.unwrap();
            map.replace(&transaction, &regions[0], &regions[0].value);
            transaction
        };
        let tongues = [Tongue::Native, Tongue::ReadsItsWrites];
        let pairs = [
            ("b", "m", "b", "m"),
            ("b", "m", "m", "z"),
            ("m", "z", "b", "m"),
        ];
        let mut outcomes = Vec::new();
        for (begin, end, other_begin, other_end) in pairs {
            for (first, second) in tongues
                .iter()
                .flat_map(|one| tongues.map(|two| (*one, two)))
            {
                let late = changed(first, begin, end).await;
                let early = changed(second, other_begin, other_end).await;
                early.commit().await.unwrap();
                let outcome = late.commit().await.map_err(|fault| fault.code);
                println!(
                    "{first:?} {begin}-{end} after {second:?} {other_begin}-{other_end}: {outcome:?}"
                );
                outcomes.push(outcome);
            }
        }
        outcomes
    });
    let refused = Err(ErrorCode::NOT_COMMITTED);
    assert!(outcomes.iter().all(|outcome| *outcome == refused));
}
