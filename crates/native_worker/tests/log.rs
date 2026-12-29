mod load;
mod town;

use std::{
    env, fs,
    io::Read,
    path::{Path, PathBuf},
    thread,
    time::{Duration, Instant},
};

use bytes::Bytes;
use crustacean_native_redwood::header::TreeHeader;
use crustacean_redwood_pager::{
    envelope::Envelope,
    header::{CommitHeader, Edition},
    ids::PageId,
};
use fastrand::Rng;
use load::{
    HEAVY, LIGHT, Load, REDWOOD_LOGS, Weight, awaited, founded, founded_with, progress, recruited,
    verified,
};
use town::{Event, Program, Town, eventually, eventually_seen};

const EARLY_SPILL: [&str; 4] = [
    "--knob_tlog_spill_threshold",
    "5000000",
    "--knob_reference_spill_update_storage_byte_limit",
    "1000000",
];
const QUEUE_PAGE: usize = 4096;
const SEQUENCE: std::ops::Range<usize> = 16..24;

#[derive(Clone, Copy, Debug)]
enum Victims {
    Log,
    Everyone,
}

#[derive(Clone, Copy, Debug)]
enum Heirs {
    Same,
    Alternating,
}

fn rounds(usual: usize) -> usize {
    env::var("CRUSTACEAN_ROUNDS").map_or(usual, |rounds| rounds.parse().unwrap())
}

fn other(program: Program) -> Program {
    match program {
        Program::Native => Program::Original,
        Program::Original => Program::Native,
    }
}

fn campaign(town: &mut Town, log: usize, victims: Victims, heirs: Heirs, rounds: usize) {
    let mut chance = Rng::with_seed(rounds as u64);
    let mut load = Load::begin(&town.folder, LIGHT);
    let everyone: Vec<usize> = (0..town.members.len()).collect();
    (0..rounds).for_each(|round| {
        let before = load.commits();
        progress(town, &[log], &load, before, 200);
        thread::sleep(Duration::from_millis(chance.u64(..1500)));
        let at = load.commits();
        let struck = match victims {
            Victims::Log => vec![log],
            Victims::Everyone => everyone.clone(),
        };
        town.strike(&struck);
        load.hold();
        if let Heirs::Alternating = heirs {
            town.members[log].program = other(town.members[log].program);
        }
        struck.iter().for_each(|member| town.resume(*member));
        let rows = verified(town, &[log], &load);
        println!(
            "{victims:?} {heirs:?} round {round}: killed after {at} commits, {rows} rows are right"
        );
    });
    verified(town, &[log], &load);
    load.finish();
    println!("{} commits, {:.0} per second", load.commits(), load.pace());
}

#[test]
#[ignore = "needs the original programs"]
fn an_original_cluster_recruits_a_native_log() {
    let (mut town, log) = founded();
    (0..20).for_each(|round| town.keeps(&format!("k{round}"), &format!("v{round}")));
    town.stop(log);
    town.resume(log);
    (0..20).for_each(|round| {
        let read = town.console(&format!("get k{round}"));
        assert!(read.contains(&format!("is `v{round}'")), "{read}");
    });
    town.keeps("after", "restart");
}

#[test]
#[ignore = "needs the original programs"]
fn acknowledged_commits_outlive_a_killed_log() {
    let (mut town, log) = founded();
    campaign(&mut town, log, Victims::Log, Heirs::Same, rounds(5));
}

#[test]
#[ignore = "needs the original programs"]
fn acknowledged_commits_outlive_a_killed_cluster() {
    let (mut town, log) = founded();
    campaign(&mut town, log, Victims::Everyone, Heirs::Same, rounds(5));
}

#[test]
#[ignore = "needs the original programs"]
fn original_and_native_logs_take_over_each_others_files() {
    let (mut town, log) = founded();
    campaign(
        &mut town,
        log,
        Victims::Everyone,
        Heirs::Alternating,
        rounds(6),
    );
}

fn queues(town: &Town, log: usize) -> Vec<PathBuf> {
    let folder = town.folder.join(format!("data-{}", town.members[log].port));
    let files = fs::read_dir(folder)
        .unwrap()
        .map(|file| file.unwrap().path());
    let queues = files.filter(|path| path.extension().is_some_and(|kind| kind == "fdq"));
    queues.collect()
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Page {
    sequence: u64,
    file: PathBuf,
    at: usize,
}

fn wipe_latest_pages(town: &Town, log: usize, count: usize) {
    let pages = queues(town, log).into_iter().flat_map(|file| {
        let bytes = fs::read(&file).unwrap();
        let pages = bytes.chunks_exact(QUEUE_PAGE).enumerate();
        let pages = pages.map(|(number, page)| Page {
            sequence: u64::from_le_bytes(page[SEQUENCE].try_into().unwrap()),
            file: file.clone(),
            at: number * QUEUE_PAGE,
        });
        pages.collect::<Vec<_>>()
    });
    let mut pages: Vec<Page> = pages.collect();
    pages.sort();
    let end = pages.last().unwrap().sequence;
    println!("wiping {count} pages up to {end} of {}", pages.len());
    pages.iter().rev().take(count).for_each(|page| {
        let mut bytes = fs::read(&page.file).unwrap();
        bytes[page.at..page.at + QUEUE_PAGE].fill(0);
        fs::write(&page.file, bytes).unwrap();
    });
}

fn lose_the_tail(program: Program) {
    let (mut town, log) = founded();
    let mut load = Load::begin(&town.folder, LIGHT);
    progress(&mut town, &[log], &load, 0, 2000);
    let everyone: Vec<usize> = (0..town.members.len()).collect();
    town.strike(&everyone);
    load.hold();
    let acknowledged = load.commits();
    wipe_latest_pages(&town, log, 200);
    town.members[log].program = program;
    everyone.iter().for_each(|member| town.resume(*member));
    println!("{acknowledged} commits were acknowledged before the tail was wiped");
    verified(&mut town, &[log], &load);
    load.finish();
}

#[test]
#[ignore = "needs the original programs"]
#[should_panic(expected = "lost commits")]
fn a_wiped_tail_is_noticed_with_a_native_log() {
    lose_the_tail(Program::Native);
}

#[test]
#[ignore = "needs the original programs"]
#[should_panic(expected = "lost commits")]
fn a_wiped_tail_is_noticed_with_an_original_log() {
    lose_the_tail(Program::Original);
}

#[derive(Clone, Copy, Debug)]
enum Spill {
    ByValue,
    ByReference,
}

fn restored_versions(town: &Town, log: usize) -> Vec<i64> {
    let events = town.events_of(log, "TLogPersistentStateRestore");
    events
        .iter()
        .map(|event| event["Ver"].parse().unwrap())
        .collect()
}

fn spill_and_kill(spill: Spill, rounds: usize) {
    let (kind, seed) = match spill {
        Spill::ByValue => ("1", 1),
        Spill::ByReference => ("2", 2),
    };
    let configuration = format!("{REDWOOD_LOGS} log_spill:={kind}");
    let mut town = Town::configured(&["stateless", "storage"], &[], &configuration);
    let storage = 1;
    let log = town.join_with(Program::Native, "log", &EARLY_SPILL);
    recruited(&town, log);
    let mut chance = Rng::with_seed(seed);
    let mut load = Load::begin(&town.folder, HEAVY);
    (0..rounds).for_each(|round| {
        town.signal(storage, "-STOP");
        let before = load.commits();
        progress(&mut town, &[log], &load, before, 800);
        thread::sleep(Duration::from_millis(chance.u64(..800)));
        let spilling = load.commits();
        town.strike(&[log]);
        load.hold();
        town.resume(log);
        awaited(&mut town, &[log], "end of the last commits", || {
            load.is_parked().then_some(())
        });
        town.signal(storage, "-CONT");
        let pause = chance.u64(..3000);
        thread::sleep(Duration::from_millis(pause));
        town.strike(&[log]);
        town.resume(log);
        let rows = verified(&mut town, &[log], &load);
        println!(
            "{spill:?} round {round}: killed after {spilling} commits while spilling and {pause} \
             ms after the storage server came back, {rows} rows are right"
        );
    });
    load.finish();
    println!("restored from {:?}", restored_versions(&town, log));
}

#[test]
#[ignore = "needs the original programs"]
fn acknowledged_commits_outlive_a_log_killed_while_it_spills_by_value() {
    spill_and_kill(Spill::ByValue, rounds(4));
}

#[test]
#[ignore = "needs the original programs"]
fn acknowledged_commits_outlive_a_log_killed_while_it_spills_by_reference() {
    spill_and_kill(Spill::ByReference, rounds(4));
}

#[test]
#[ignore = "needs the original programs"]
fn a_log_withdraws_until_the_cluster_keeps_its_logs_in_redwood() {
    let usual = "single storage_engine=ssd-2 log_engine=ssd-2";
    let mut town = Town::configured(&["unset", "unset"], &[], usual);
    let log = town.join(Program::Native, "log");
    let refused = eventually(60, "a refusal", || {
        let output = town.output(log);
        output
            .contains("log_engine=ssd-redwood-1")
            .then_some(output)
    });
    println!("{refused}");
    town.keeps("kept", "elsewhere");
    let told = eventually(60, "the reason in the status", || {
        let status = town.status();
        let listed = town.listed(&status, log)?;
        let messages = listed["messages"].to_string();
        messages
            .contains("log_engine_is_not_redwood")
            .then_some(messages)
    });
    println!("{told}");
    assert!(town.roles(&town.status(), log).is_empty());
    let changed = town.console("configure log_engine=ssd-redwood-1");
    println!("{changed}");
    recruited(&town, log);
    town.keeps("kept", "here");
    println!("{}", town.console("configure ssd"));
    eventually(90, "another log", || {
        let status = town.status();
        (!town.roles(&status, log).contains("log")).then_some(())
    });
    town.keeps("kept", "elsewhere-again");
}

const REPLICATED: &str = "double storage_engine=ssd-2 log_engine=ssd-redwood-1 logs=3";
const ZONES: [&str; 6] = ["z0", "z1", "z2", "z3", "z4", "z5"];

fn zone(number: usize) -> [&'static str; 2] {
    ["--locality-zoneid", ZONES[number]]
}

fn chosen(chance: &mut Rng, logs: &[usize]) -> Vec<usize> {
    let mut shuffled = logs.to_vec();
    chance.shuffle(&mut shuffled);
    shuffled.truncate(chance.usize(1..=logs.len()));
    shuffled
}

fn mixture(programs: &[Program], heirs: Heirs, rounds: usize) {
    let mut town = Town::gathering("stateless", &zone(0));
    let storages = [1, 2].map(|number| {
        town.join_with(Program::Original, "storage", &zone(number));
        number
    });
    let logs = programs.iter().enumerate().map(|(number, program)| {
        let member = town.join_with(*program, "log", &zone(3 + number));
        assert_eq!(member, 3 + number);
        member
    });
    let logs: Vec<usize> = logs.collect();
    town.create(REPLICATED);
    logs.iter().for_each(|log| recruited(&town, *log));
    let mut chance = Rng::with_seed(programs.len() as u64);
    let mut load = Load::begin(&town.folder, LIGHT);
    (0..rounds).for_each(|round| {
        let before = load.commits();
        progress(&mut town, &logs, &load, before, 200);
        thread::sleep(Duration::from_millis(chance.u64(..1500)));
        let struck = chosen(&mut chance, &logs);
        let company = match struck.len() == logs.len() {
            true => storages.to_vec(),
            false => Vec::new(),
        };
        let at = load.commits();
        town.strike(&[struck.clone(), company.clone()].concat());
        load.hold();
        let change = chance.bool() && matches!(heirs, Heirs::Alternating);
        struck.iter().filter(|_| change).for_each(|log| {
            town.members[*log].program = other(town.members[*log].program);
        });
        let late = chance.bool() && struck.len() == 1;
        let (now, later) = struck.split_at(match late {
            true => 0,
            false => struck.len(),
        });
        println!("round {round}: striking {struck:?} and {company:?}, late: {later:?}");
        now.iter()
            .chain(&company)
            .for_each(|member| town.resume(*member));
        let alive = logs.iter().copied().filter(|log| !later.contains(log));
        let alive: Vec<usize> = alive.collect();
        let rows = verified(&mut town, &alive, &load);
        let middle = load.commits();
        progress(&mut town, &alive, &load, middle, 200);
        later.iter().for_each(|member| town.resume(*member));
        let programs: Vec<Program> = logs.iter().map(|log| town.members[*log].program).collect();
        println!(
            "round {round}: struck {struck:?} and {company:?} after {at} commits, came back late: \
             {later:?}, now {programs:?}, {rows} rows are right"
        );
    });
    let before = load.commits();
    progress(&mut town, &logs, &load, before, 200);
    town.strike(&logs[..1]);
    load.hold();
    let rows = verified(&mut town, &logs[1..], &load);
    let before = load.commits();
    progress(&mut town, &logs[1..], &load, before, 1000);
    verified(&mut town, &logs[1..], &load);
    load.finish();
    println!("one log stays down: {rows} rows are right, and the cluster goes on");
}

#[test]
#[ignore = "needs the original programs"]
fn acknowledged_commits_outlive_killed_logs_of_two_natives_and_an_original() {
    mixture(
        &[Program::Native, Program::Native, Program::Original],
        Heirs::Alternating,
        rounds(8),
    );
}

#[test]
#[ignore = "needs the original programs"]
fn acknowledged_commits_outlive_killed_logs_of_three_natives() {
    mixture(&[Program::Native; 3], Heirs::Same, rounds(8));
}

#[test]
#[ignore = "needs the original programs"]
fn three_original_logs_go_through_the_same() {
    mixture(&[Program::Original; 3], Heirs::Same, rounds(8));
}

#[test]
#[ignore = "needs the original programs"]
fn an_original_log_goes_through_the_same_campaign() {
    let (mut town, log) = founded_with(Program::Original);
    campaign(&mut town, log, Victims::Everyone, Heirs::Same, rounds(5));
}

fn speed(program: Program, weight: Weight) -> f64 {
    let (town, _) = founded_with(program);
    let mut load = Load::begin(&town.folder, weight);
    thread::sleep(Duration::from_secs(5));
    let (before, began) = (load.commits(), Instant::now());
    thread::sleep(Duration::from_secs(15));
    let pace = (load.commits() - before) as f64 / began.elapsed().as_secs_f64();
    load.finish();
    pace
}

#[test]
#[ignore = "needs the original programs and a quiet machine"]
fn commits_per_second_next_to_the_original() {
    let small = Weight {
        clients: 256,
        rows: 1,
        row_bytes: 200,
        kept: 48,
    };
    let weights = [
        (
            "one client",
            Weight {
                clients: 1,
                ..small
            },
        ),
        ("256 clients", small),
        ("large rows", HEAVY),
    ];
    weights.iter().for_each(|(name, weight)| {
        let programs = [
            Program::Original,
            Program::Native,
            Program::Native,
            Program::Original,
        ];
        let paces = programs.map(|program| format!("{program:?} {:.0}", speed(program, *weight)));
        println!("{name}, commits per second: {}", paces.join(", "));
    });
}

const HEADER_PAGE: usize = 4096;

fn store(town: &Town, log: usize) -> PathBuf {
    let folder = town.folder.join(format!("data-{}", town.members[log].port));
    let files = fs::read_dir(folder).unwrap().flatten();
    let mut files = files.map(|file| file.path());
    let is_store = |path: &PathBuf| path.extension().is_some_and(|kind| kind == "redwood-v1");
    files.find(is_store).unwrap()
}

fn pending_clears(store: &Path) -> Option<i64> {
    let mut page = vec![0; HEADER_PAGE];
    fs::File::open(store).ok()?.read_exact(&mut page).ok()?;
    let envelope = Envelope::of(&page).ok()?;
    envelope.verify_header(PageId::PRIMARY_HEADER).ok()?;
    envelope.verify_payload(PageId::PRIMARY_HEADER).ok()?;
    match CommitHeader::decode(envelope.payload()).ok()? {
        Edition::Current(header) => {
            let tree = TreeHeader::parse(Bytes::from(header.record.to_vec())).ok()?;
            Some(tree.backlog.records)
        }
        Edition::Foreign(_) | Edition::Unidentified(_) => None,
    }
}

fn clear_and_kill(heirs: Heirs, rounds: usize) {
    let configuration = format!("{REDWOOD_LOGS} log_spill:=1");
    let mut town = Town::configured(&["stateless", "storage"], &[], &configuration);
    let storage = 1;
    let log = town.join_with(Program::Native, "log", &EARLY_SPILL);
    recruited(&town, log);
    let mut load = Load::begin(&town.folder, HEAVY);
    let caught = (0..rounds).filter(|round| {
        town.signal(storage, "-STOP");
        let before = load.commits();
        progress(&mut town, &[log], &load, before, 1200);
        let store = store(&town, log);
        town.signal(storage, "-CONT");
        let end = Instant::now() + Duration::from_secs(40);
        let is_pending = || pending_clears(&store).is_some_and(|records| records > 0);
        while !is_pending() && Instant::now() < end {
            thread::sleep(Duration::from_micros(500));
        }
        town.strike(&[log]);
        load.hold();
        let left = pending_clears(&store);
        let killed = town.members[log].program;
        if let Heirs::Alternating = heirs {
            town.members[log].program = other(killed);
        }
        town.resume(log);
        let rows = verified(&mut town, &[log], &load);
        println!(
            "round {round}: {killed:?} was killed with {left:?} clears pending, {:?} took over, \
             {rows} rows are right",
            town.members[log].program
        );
        left.is_some_and(|records| records > 0)
    });
    let caught = caught.count();
    load.finish();
    assert!(
        caught * 2 > rounds,
        "{caught} of {rounds} kills met pending clears"
    );
}

#[test]
#[ignore = "needs the original programs"]
fn a_log_killed_in_the_middle_of_a_large_clear_goes_on_with_it() {
    clear_and_kill(Heirs::Same, rounds(4));
}

#[test]
#[ignore = "needs the original programs"]
fn the_other_program_goes_on_with_a_large_clear() {
    clear_and_kill(Heirs::Alternating, rounds(4));
}

fn regions(first: i32, second: i32) -> String {
    let region = |center: &str, satellite: &str, priority: i32| {
        format!(
            r#"{{"datacenters":[{{"id":"{center}","priority":{priority}}},
            {{"id":"{satellite}","priority":1,"satellite":1,"satellite_logs":1}}],
            "satellite_redundancy_mode":"one_satellite_single"}}"#
        )
    };
    let regions = [region("one", "side", first), region("two", "side", second)];
    let regions: String = regions.join(",").split_whitespace().collect();
    format!("[{regions}]").replace('"', "\\\"")
}

fn arrange(town: &Town, first: i32, second: i32) {
    let regions = regions(first, second);
    changed(town, &format!("configure regions={regions}"));
}

fn changed(town: &Town, command: &str) {
    eventually_seen(
        120,
        command,
        || town.console(command),
        |said| match said.contains("Configuration changed") {
            true => Ok(()),
            false => Err(said),
        },
    );
}

fn recovered(town: &Town, center: &str) {
    eventually(120, "a recovery in the wanted region", || {
        let status = town.status();
        let state = status.pointer("/cluster/recovery_state/name")?;
        let active = status.pointer("/cluster/active_primary_dc")?;
        (state == "fully_recovered" && active == center).then_some(())
    });
}

const MOST_HELD: i64 = 500_000;

fn figure(event: &Event, name: &str) -> i64 {
    event[name].parse().unwrap()
}

fn released(town: &Town, log: usize) {
    eventually_seen(
        120,
        "a log that lets go of its data",
        || town.events_of(log, "TLogMetrics").pop().unwrap(),
        |metrics| {
            let held =
                figure(&metrics, "SharedBytesInput") - figure(&metrics, "SharedBytesDurable");
            match held < MOST_HELD {
                true => Ok(()),
                false => Err(metrics),
            }
        },
    );
}

fn located(center: &'static str, zone: &'static str) -> [&'static str; 4] {
    ["--locality-dcid", center, "--locality-zoneid", zone]
}

fn two_regions(program: Program, rounds: usize) {
    let mut town = Town::gathering("stateless", &located("one", "a"));
    town.join_with(Program::Original, "storage", &located("one", "b"));
    town.join_with(Program::Original, "stateless", &located("two", "c"));
    town.join_with(Program::Original, "storage", &located("two", "d"));
    let primary = town.join_with(program, "log", &located("one", "e"));
    let remote = town.join_with(program, "log", &located("two", "f"));
    let satellite = town.join_with(program, "log", &located("side", "g"));
    let logs = [primary, remote, satellite];
    town.create(REDWOOD_LOGS);
    eventually(90, "a first log", || {
        let status = town.status();
        let mut logs = logs.iter();
        logs.any(|log| town.roles(&status, *log).contains("log"))
            .then_some(())
    });
    arrange(&town, 1, -1);
    changed(&town, "configure usable_regions=2");
    logs.iter().for_each(|log| recruited(&town, *log));
    recovered(&town, "one");
    let mut load = Load::begin(&town.folder, LIGHT);
    let mut chance = Rng::with_seed(9);
    (0..rounds).for_each(|round| {
        let before = load.commits();
        progress(&mut town, &logs, &load, before, 200);
        thread::sleep(Duration::from_millis(chance.u64(..1500)));
        let struck = chosen(&mut chance, &logs);
        let at = load.commits();
        town.strike(&struck);
        load.hold();
        struck.iter().for_each(|log| town.resume(*log));
        let rows = verified(&mut town, &logs, &load);
        println!("round {round}: struck {struck:?} after {at} commits, {rows} rows are right");
    });
    let before = load.commits();
    progress(&mut town, &logs, &load, before, 200);
    recovered(&town, "one");
    arrange(&town, 0, 1);
    recovered(&town, "two");
    let rows = verified(&mut town, &logs, &load);
    let before = load.commits();
    progress(&mut town, &logs, &load, before, 500);
    verified(&mut town, &logs, &load);
    load.finish();
    logs.iter().for_each(|log| released(&town, *log));
    println!("the second region took over, {rows} rows are right");
}

#[test]
#[ignore = "needs the original programs"]
fn native_logs_serve_two_regions_and_a_satellite() {
    two_regions(Program::Native, rounds(6));
}

#[test]
#[ignore = "needs the original programs"]
fn original_logs_serve_two_regions_and_a_satellite() {
    two_regions(Program::Original, rounds(3));
}
