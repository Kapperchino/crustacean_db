mod bench;
mod estate;
mod examiner;
mod load;
mod town;

use std::{
    collections::BTreeSet,
    env, fs,
    path::{Path, PathBuf},
    thread,
    time::{Duration, Instant},
};

use bench::with_database;
use bytes::Bytes;
use crustacean_backup::database::{Privilege, Row, Transaction, transact};
use crustacean_core::key::KeyRange;
use crustacean_wire::{
    interface::audit::{AuditPhase, AuditStorageState},
    packet::decode,
};
use estate::{
    CALM, PROGRAMS, ZONES, addresses, adjust, candidate, copies_per_home, is_healthy, judged,
    provinces, quarters, shards, spread, successor, successor_with, zoned,
};
use fastrand::Rng;
use load::{Load, progress, verified};
use town::{Event, Program, Town, eventually};

const KINDS: [&str; 4] = ["ha", "replica", "locationmetadata", "ssshard"];
const RUNNING: i32 = 1;
const COMPLETE: i32 = 2;
const MISMATCHED: i32 = 3;
const FAILED: i32 = 4;
const STAMP: usize = 8;
const SERVER_SIZE: usize = 17;
const RECORDS: &[u8] = b"\xff/audits/";
const PROGRESS: [&[u8]; 2] = [b"\xff/auditRanges/", b"\xff/auditServers/"];
const MARKER: &str = "marker/100";
const LAST_EQUAL_KEY: &[u8] = b"marker/099\0";
const NEIGHBOURS: u32 = 200;
const LOG_HEADER: usize = 32;
const FRAME_HEADER: usize = 24;
const SALTS: usize = 16;
const TRUE_VALUE: &str = "100: the value that both replicas were given";
const WRONG_VALUE: &str = "100: the value that one replica has instead.";
const UNKNOWN: &str = "00000000000fffff0000000000000000";
const SLOW: [&str; 2] = ["--knob_audit_storage_rate_per_server_max", "400000"];

#[derive(Clone, Debug, PartialEq, Eq)]
struct Status {
    id: String,
    keys: String,
    phase: i32,
}

fn order(town: &Town, words: &str) -> Result<String, String> {
    let answer = town.console(&format!("audit_storage {words}"));
    let after = ["Started audit: ", "Cancelled audit: "]
        .iter()
        .find_map(|mark| answer.split_once(mark));
    let id = after.map(|(_, id)| id.trim().to_owned());
    id.ok_or(answer)
}

fn whole(kind: &str) -> String {
    format!(r#"{kind} "" \xff\xff"#)
}

fn started(town: &Town, words: &str) -> String {
    eventually(120, "a started audit", || order(town, words).ok())
}

fn between<'a>(text: &'a str, before: &str, after: &str) -> Option<&'a str> {
    let rest = text.split_once(before)?.1;
    Some(rest.split_once(after).map_or(rest, |(found, _)| found))
}

fn status(line: &str) -> Option<Status> {
    let phase = between(line, "[Phase]: ", "[Error]")?;
    Some(Status {
        id: between(line, "[ID]: ", ",")?.to_owned(),
        keys: between(line, "[Range]: ", ", [Type]")?.to_owned(),
        phase: phase.trim().parse().ok()?,
    })
}

fn listed(town: &Town, words: &str) -> Vec<Status> {
    let answer = town.console(&format!("get_audit_status {words}"));
    answer.lines().filter_map(status).collect()
}

fn known(town: &Town, kind: &str, id: &str) -> Option<Status> {
    listed(town, &format!("{kind} id {id}")).pop()
}

fn ended(town: &Town, kind: &str, id: &str, seconds: u64) -> i32 {
    eventually(seconds, "the end of an audit", || {
        let status = known(town, kind, id)?;
        (status.phase != RUNNING).then_some(status.phase)
    })
}

fn stretches(town: &Town, phase: AuditPhase) -> Vec<AuditStorageState> {
    with_database(town, async move |database| {
        let mut found = Vec::new();
        for prefix in PROGRESS {
            let range = KeyRange::starting_with(Bytes::from_static(prefix));
            let rows = transact(&database, async |transaction| {
                transaction.claim(Privilege::ReadSystemKeys)?;
                transaction.claim(Privilege::ReadLockAware)?;
                transaction.scan(&range, 100_000).await?.complete()
            });
            let rows = rows.await.unwrap().into_iter();
            let rows = rows.filter(|row| row.value.len() > STAMP);
            found.extend(rows.map(|row| decode(row.value.slice(STAMP..)).unwrap()));
        }
        found.retain(|stretch: &AuditStorageState| stretch.phase == phase);
        found
    })
}

fn spread_over_regions(town: &Town) {
    let region = |id: &str, priority: i32| {
        format!(r#"{{\"datacenters\":[{{\"id\":\"{id}\",\"priority\":{priority}}}]}}"#)
    };
    let regions = [region("dc1", 1), region("dc2", -1)].join(",");
    adjust(town, &format!("configure regions=[{regions}]"));
    adjust(town, "configure usable_regions=2");
    eventually(600, "two copies in each region", || {
        (copies_per_home(town) == BTreeSet::from([(2, 2)])).then_some(())
    });
}

fn replaced(town: &mut Town, former: Option<usize>, program: Program, further: &[&str]) -> usize {
    former.into_iter().for_each(|former| town.strike(&[former]));
    successor_with(town, program, further)
}

#[test]
#[ignore = "needs the original programs"]
fn every_kind_of_audit_ends_as_with_the_original() {
    let mut town = provinces();
    let mut load = Load::begin(&town.folder, CALM);
    progress(&mut town, &[], &load, 0, 2_000);
    load.finish();
    spread_over_regions(&town);
    let mut former = None;
    let outcomes = PROGRAMS.map(|program| {
        let member = replaced(&mut town, former, program, &["--datacenter-id", "dc1"]);
        former = Some(member);
        KINDS.map(|kind| {
            let began = Instant::now();
            let id = started(&town, &whole(kind));
            let phase = ended(&town, kind, &id, 180);
            println!(
                "{program:?}: {kind} {id} ends as {phase} after {:?}",
                began.elapsed()
            );
            let answer = town.console(&format!("get_audit_status {kind} progress {id}"));
            (kind, phase, answer.contains("Already complete"))
        })
    });
    assert_eq!(outcomes[0], outcomes[1]);
    assert!(outcomes[1].iter().all(|(_, phase, _)| *phase == COMPLETE));
}

#[test]
#[ignore = "needs the original programs"]
fn records_that_disagree_are_noticed_as_by_the_original() {
    let outcomes = PROGRAMS.map(|program| {
        let mut town = quarters();
        let mut load = Load::begin(&town.folder, CALM);
        progress(&mut town, &[], &load, 0, 1_000);
        load.finish();
        eventually(240, "data on every server", || spread(&town));
        successor(&mut town, program);
        started(&town, &whole("ssshard"));
        let altered = with_database(&town, async |database| {
            let range = KeyRange::starting_with(Bytes::from_static(b"\xff/serverKeys/"));
            transact(&database, async |transaction| {
                transaction.claim(Privilege::SystemKeys)?;
                let rows = transaction.scan(&range, 100_000).await?.complete()?;
                let begin = |key: &Bytes| key.slice(range.begin().len() + SERVER_SIZE..);
                let mut held = rows.iter().filter(|row| row.value.as_ref() == b"1");
                let held = held.find(|row| !begin(&row.key).is_empty()).unwrap();
                transaction.set(&held.key, b"")?;
                Ok(begin(&held.key))
            })
            .await
            .unwrap()
        });
        let id = started(&town, &whole("locationmetadata"));
        let phase = ended(&town, "locationmetadata", &id, 180);
        let mut wrong = stretches(&town, AuditPhase::Error).into_iter();
        let is_found =
            wrong.any(|stretch| stretch.id.to_string() == id && stretch.range.contains(&altered));
        println!("{program:?}: {id} ends as {phase}, {altered:?} is found: {is_found}");
        (phase, is_found)
    });
    assert_eq!(outcomes, [(MISMATCHED, true); 2]);
}

fn data_files(folder: &Path, mark: &str) -> Vec<PathBuf> {
    let files = fs::read_dir(folder).unwrap().flatten();
    files
        .map(|file| file.path())
        .filter(|path| path.file_name().unwrap().to_string_lossy().contains(mark))
        .collect()
}

fn occurrences(content: &[u8], sought: &[u8]) -> Vec<usize> {
    let windows = content.windows(sought.len()).enumerate();
    windows
        .filter(|(_, window)| *window == sought)
        .map(|(at, _)| at)
        .collect()
}

fn altered(path: &Path) -> usize {
    let mut content = fs::read(path).unwrap();
    let places = occurrences(&content, TRUE_VALUE.as_bytes());
    places.iter().for_each(|at| {
        content[*at..*at + WRONG_VALUE.len()].copy_from_slice(WRONG_VALUE.as_bytes());
    });
    fs::write(path, content).unwrap();
    places.len()
}

fn is_live(log: &[u8], at: usize) -> bool {
    let page = u32::from_be_bytes(log[8..12].try_into().unwrap()) as usize;
    let size = FRAME_HEADER + page;
    let frame = LOG_HEADER + (at - LOG_HEADER) / size * size;
    log[frame + 8..frame + 16] == log[SALTS..SALTS + 8]
}

fn keep_marker(town: &Town) {
    with_database(town, async |database| {
        let kept = transact(&database, async |transaction| {
            (0..NEIGHBOURS).try_for_each(|number| {
                let key = Bytes::from(format!("marker/{number:03}"));
                let value = TRUE_VALUE.replace("100", &format!("{number:03}"));
                transaction.set(&key, value.as_bytes())
            })
        });
        kept.await.unwrap();
    });
}

fn marked_homes(town: &Town) -> Vec<PathBuf> {
    let shards = shards(town).into_iter();
    let holding = shards.filter(|shard| shard.begin.as_ref() <= MARKER.as_bytes());
    let sources = holding.last().unwrap().sources;
    let ports = addresses(town).into_iter();
    ports
        .filter(|(id, _)| sources.contains(id))
        .map(|(_, port)| town.folder.join(format!("data-{port}")))
        .collect()
}

fn is_settled(home: &Path) -> bool {
    let logs = data_files(home, ".fdb-wal").into_iter().map(fs::read);
    let mut logs = logs.map(Result::unwrap);
    let is_live = |log: Vec<u8>| {
        let mut places = occurrences(&log, TRUE_VALUE.as_bytes()).into_iter();
        places.any(|at| is_live(&log, at))
    };
    !logs.any(is_live) && !stores(home).is_empty()
}

fn stores(home: &Path) -> Vec<PathBuf> {
    let files = data_files(home, ".fdb").into_iter();
    let files = files.filter(|path| path.extension().is_some_and(|kind| kind == "fdb"));
    files
        .filter(|path| !occurrences(&fs::read(path).unwrap(), TRUE_VALUE.as_bytes()).is_empty())
        .collect()
}

struct Scene {
    town: Town,
    load: Load,
}

fn with_alike_replicas(further: &[&str]) -> Scene {
    let mut town = zoned(&ZONES, "double ssd-redwood-1", further);
    let load = Load::begin(&town.folder, CALM);
    progress(&mut town, &[], &load, 0, 2_000);
    eventually(240, "data on every server", || spread(&town));
    Scene { town, load }
}

fn with_an_altered_replica(further: &[&str]) -> Scene {
    let mut town = zoned(&ZONES[..2], "double ssd-1", further);
    keep_marker(&town);
    let load = Load::begin(&town.folder, CALM);
    progress(&mut town, &[], &load, 0, 2_000);
    let homes = eventually(240, "the marker in two stores and in no log", || {
        let homes = marked_homes(&town);
        let is_settled = homes.len() == 2 && homes.iter().all(|home| is_settled(home));
        is_settled.then_some(homes)
    });
    verified(&mut town, &[], &load);
    load.hold();
    let everyone: Vec<usize> = (0..town.members.len()).collect();
    town.strike(&everyone);
    let stores = stores(&homes[0]);
    let times: usize = stores.iter().map(|store| altered(store)).sum();
    println!("altered {times} times in {stores:?}");
    everyone.iter().for_each(|member| town.resume(*member));
    eventually(180, "a healthy cluster", || is_healthy(&town));
    load.release();
    Scene { town, load }
}

#[test]
#[ignore = "needs the original programs"]
fn a_replica_that_differs_is_noticed_as_by_the_original() {
    let Scene { mut town, mut load } = with_an_altered_replica(&[]);
    load.finish();
    let mut former = None;
    let outcomes = PROGRAMS.map(|program| {
        former = Some(replaced(&mut town, former, program, &[]));
        let id = started(&town, &whole("replica"));
        let phase = ended(&town, "replica", &id, 180);
        let wrong = stretches(&town, AuditPhase::Error).into_iter();
        let mut wrong = wrong.filter(|stretch| stretch.id.to_string() == id);
        let is_found = wrong.any(|stretch| stretch.range.end() == LAST_EQUAL_KEY);
        println!("{program:?}: {id} ends as {phase}, wrong up to the marker: {is_found}");
        (phase, is_found)
    });
    assert_eq!(outcomes, [(MISMATCHED, true); 2]);
}

fn masked(answer: Result<String, String>, known: &[&str]) -> String {
    let answer = answer.map_or_else(|refused| refused, |id| format!("accepted {id}"));
    known.iter().enumerate().fold(answer, |answer, (at, id)| {
        answer.replace(id, &format!("<{at}>"))
    })
}

#[test]
#[ignore = "needs the original programs"]
fn further_orders_are_answered_as_by_the_original() {
    let Scene { mut town, mut load } = with_alike_replicas(&SLOW);
    load.finish();
    let mut former = None;
    let answers = PROGRAMS.map(|program| {
        former = Some(replaced(&mut town, former, program, &[]));
        let first = started(&town, r"replica a \xff\xff");
        let running = known(&town, "replica", &first).map(|status| status.phase);
        let orders = [
            "replica".to_owned(),
            r"replica b c".to_owned(),
            whole("replica"),
            r"replica b b".to_owned(),
            format!("cancel replica {UNKNOWN}"),
            format!("cancel ha {first}"),
            format!("cancel replica {first}"),
            format!("cancel replica {first}"),
        ];
        let answers = orders.map(|words| {
            let answer = masked(order(&town, &words), &[&first]);
            println!("{program:?}: {words}: {answer}");
            answer
        });
        let phase = known(&town, "replica", &first).map(|status| status.phase);
        let engine = started(&town, r#"replica "" \xff\xff ssd-2"#);
        let skipped = ended(&town, "replica", &engine, 60);
        (0..13).for_each(|_| {
            let id = started(&town, &whole("locationmetadata"));
            ended(&town, "locationmetadata", &id, 60);
        });
        thread::sleep(Duration::from_secs(2));
        let kept = listed(&town, "locationmetadata recent 100").len();
        println!("{program:?}: {running:?} {phase:?} {skipped} {kept}");
        (answers, running, phase, skipped, kept)
    });
    assert_eq!(answers[0], answers[1]);
    assert_eq!(answers[1].1, Some(RUNNING));
    assert_eq!(answers[1].2, Some(FAILED));
}

#[test]
#[ignore = "needs the original programs"]
fn an_audit_without_its_server_never_ends_with_a_mismatch() {
    let verdicts = PROGRAMS.map(|program| {
        let Scene { mut town, mut load } = with_alike_replicas(&[]);
        load.finish();
        successor(&mut town, program);
        town.strike(&[1]);
        let home = town.folder.join(format!("data-{}", town.members[1].port));
        fs::rename(&home, home.with_extension("away")).unwrap();
        town.resume(1);
        eventually(60, "the process without its server", || {
            town.listed(&town.status(), 1).map(drop)
        });
        let began = Instant::now();
        let id = started(&town, &whole("replica"));
        let verdict = ended(&town, "replica", &id, 180);
        println!(
            "{program:?}: {id} ends as {verdict} after {:?}",
            began.elapsed()
        );
        verdict
    });
    assert!(
        verdicts
            .iter()
            .all(|verdict| [COMPLETE, FAILED].contains(verdict))
    );
}

fn audit_rows(town: &Town) -> Vec<Row> {
    with_database(town, async |database| {
        let mut found = Vec::new();
        for prefix in [RECORDS, PROGRESS[0], PROGRESS[1]] {
            let range = KeyRange::starting_with(Bytes::from_static(prefix));
            let rows = transact(&database, async |transaction| {
                transaction.claim(Privilege::ReadSystemKeys)?;
                transaction.claim(Privilege::ReadLockAware)?;
                transaction.scan(&range, 100_000).await?.complete()
            });
            found.extend(rows.await.unwrap());
        }
        found
    })
}

#[test]
#[ignore = "needs the original programs"]
fn a_distributor_frozen_in_the_middle_of_an_audit_changes_nothing_afterwards() {
    let Scene { mut town, mut load } = with_alike_replicas(&SLOW);
    load.finish();
    let member = successor(&mut town, Program::Native);
    let id = started(&town, &whole("replica"));
    let reached = eventually(60, "the first stretches", || {
        Some(stretches(&town, AuditPhase::Complete).len()).filter(|reached| *reached > 1)
    });
    town.signal(member, "-STOP");
    println!("frozen after {reached} stretches");
    assert_eq!(ended(&town, "replica", &id, 300), COMPLETE);
    let before = audit_rows(&town);
    let asked = town.events_of(member, "DDDoAuditOnStorageServerBegin");
    town.signal(member, "-CONT");
    let end = eventually(60, "the end of the frozen one", || {
        town.events_of(member, "DataDistributorDied").pop()
    });
    thread::sleep(Duration::from_secs(20));
    let asked_later = town.events_of(member, "DDDoAuditOnStorageServerBegin");
    let later = asked_later.len() - asked.len();
    println!(
        "it ended with {:?}, asked {later} times after the thaw",
        end.get("Error")
    );
    let moment = |event: &Event| event["Time"].parse::<f64>().unwrap();
    assert!(
        asked_later
            .iter()
            .all(|event| moment(event) <= moment(&end))
    );
    assert!(
        audit_rows(&town) == before,
        "the records of the audits are untouched"
    );
}

fn rounds(usual: usize) -> usize {
    env::var("CRUSTACEAN_ROUNDS").map_or(usual, |rounds| rounds.parse().unwrap())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Victims {
    Distributor,
    Servers,
    Everyone,
}

const CYCLE: [Victims; 4] = [
    Victims::Distributor,
    Victims::Servers,
    Victims::Distributor,
    Victims::Everyone,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Replicas {
    Alike,
    Altered,
}

impl Replicas {
    fn scene(self) -> Scene {
        match self {
            Self::Alike => with_alike_replicas(&SLOW),
            Self::Altered => with_an_altered_replica(&SLOW),
        }
    }

    fn verdict(self) -> i32 {
        match self {
            Self::Alike => COMPLETE,
            Self::Altered => MISMATCHED,
        }
    }
}

fn campaign(programs: &[Program], replicas: Replicas, rounds: usize) {
    let Scene { mut town, mut load } = replicas.scene();
    let first = successor(&mut town, programs[0]);
    let others = programs[1..].iter();
    let others: Vec<usize> = others
        .map(|program| candidate(&mut town, *program))
        .collect();
    let distributors = [vec![first], others].concat();
    let everyone: Vec<usize> = (0..town.members.len()).collect();
    let servers: Vec<usize> = everyone
        .iter()
        .copied()
        .filter(|member| town.members[*member].class == "storage")
        .collect();
    let mut chance = Rng::with_seed(rounds as u64);
    let (mut interrupted, mut given_up) = (0, 0);
    (0..rounds).for_each(|round| {
        let before = load.commits();
        progress(&mut town, &[], &load, before, 100);
        let id = started(&town, &whole("replica"));
        let done = |town: &Town| {
            let stretches = stretches(town, AuditPhase::Complete).into_iter();
            stretches
                .filter(|stretch| stretch.id.to_string() == id)
                .collect::<Vec<_>>()
        };
        thread::sleep(Duration::from_millis(chance.u64(..4_000)));
        let victims = CYCLE[round % CYCLE.len()];
        let status = town.status();
        let struck = match victims {
            Victims::Distributor => {
                let holds =
                    |member: &&usize| town.roles(&status, **member).contains("data_distributor");
                distributors.iter().filter(holds).copied().collect()
            }
            Victims::Servers => vec![servers[chance.usize(..servers.len())]],
            Victims::Everyone => everyone.clone(),
        };
        let (reached, phase) = (done(&town).len(), known(&town, "replica", &id));
        let hits = phase.is_some_and(|status| status.phase == RUNNING);
        town.strike(&struck);
        load.hold();
        struck.iter().for_each(|member| town.resume(*member));
        let rows = verified(&mut town, &[], &load);
        load.hold();
        let verdict = ended(&town, "replica", &id, 400);
        load.release();
        println!(
            "{programs:?} {replicas:?} round {round}: {victims:?} {struck:?} killed after {reached} stretches, running {hits}, ends as {verdict}, {rows} rows are right"
        );
        let may_give_up = victims != Victims::Distributor;
        assert!(verdict == replicas.verdict() || may_give_up && verdict == FAILED);
        given_up += usize::from(verdict == FAILED);
        eventually(180, "a healthy cluster", || is_healthy(&town));
        interrupted += usize::from(hits);
    });
    load.finish();
    println!(
        "{programs:?} {replicas:?}: {rounds} rounds, {interrupted} in the middle of an audit, {given_up} given up"
    );
    assert!(interrupted * 2 > rounds, "most kills hit an audit");
    if replicas == Replicas::Alike {
        judged(&town);
    }
}

#[test]
#[ignore = "needs the original programs"]
fn interrupted_audits_are_finished() {
    campaign(&[Program::Native], Replicas::Alike, rounds(12));
}

#[test]
#[ignore = "needs the original programs"]
fn interrupted_audits_still_find_the_difference() {
    campaign(&[Program::Native], Replicas::Altered, rounds(12));
}

#[test]
#[ignore = "needs the original programs"]
fn audits_are_handed_between_both_programs() {
    let programs = [Program::Native, Program::Original];
    campaign(&programs, Replicas::Alike, rounds(12));
}
