mod campaign;
mod load;
mod town;

use std::{
    collections::BTreeSet,
    fs,
    io::{Read, Write},
    path::{Path, PathBuf},
    process::Command,
    thread,
    time::{Duration, Instant},
};

use bytes::Bytes;
use campaign::{Campaign, Queue, rounds};
use crustacean_native_redwood::header::TreeHeader;
use crustacean_redwood_pager::{
    envelope::Envelope,
    header::{CommitHeader, Edition},
    ids::PageId,
};
use fastrand::Rng;
use load::{
    HEAVY, LIGHT, LOSS, Load, REDWOOD_LOGS, Speed, examined, founded, founded_with, measured,
    progress, recruited, settled, verified,
};
use town::{Event, Program, Town, eventually, eventually_seen};

const EARLY_SPILL: [&str; 4] = [
    "--knob_tlog_spill_threshold",
    "5000000",
    "--knob_reference_spill_update_storage_byte_limit",
    "1000000",
];
const LONGEST_BUILD_UP: Duration = Duration::from_secs(9);
const LONGEST_SUSPENSION: Duration = Duration::from_secs(14);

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

fn campaign(kind: &str, program: Program, victims: Victims, heirs: Heirs, rounds: usize) {
    let (town, log) = founded_with(program);
    let everyone: Vec<usize> = (0..town.members.len()).collect();
    let mut campaign = Campaign::over(town, &[log], LIGHT, kind);
    (0..rounds).for_each(|_| {
        campaign.press_on(&[log], 200, 1500);
        let struck = match victims {
            Victims::Log => vec![log],
            Victims::Everyone => everyone.clone(),
        };
        campaign.strike(&struck);
        if let Heirs::Alternating = heirs {
            campaign.swap(&[log]);
        }
        campaign.resume(&struck);
        let now = campaign.town.members[log].program;
        campaign.check(&[log], &format!("{victims:?} killed, now {now:?}"));
    });
    campaign.conclude();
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
    campaign(
        "one log killed",
        Program::Native,
        Victims::Log,
        Heirs::Same,
        rounds(5),
    );
}

#[test]
#[ignore = "needs the original programs"]
fn acknowledged_commits_outlive_a_killed_cluster() {
    campaign(
        "whole cluster killed",
        Program::Native,
        Victims::Everyone,
        Heirs::Same,
        rounds(5),
    );
}

#[test]
#[ignore = "needs the original programs"]
fn original_and_native_logs_take_over_each_others_files() {
    campaign(
        "whole cluster killed, programs swapped",
        Program::Native,
        Victims::Everyone,
        Heirs::Alternating,
        rounds(6),
    );
}

fn lose_the_tail(program: Program) {
    let (mut town, log) = founded();
    let mut load = Load::begin(&town.folder, LIGHT);
    progress(&mut town, &[log], &load, 0, 2000);
    let everyone: Vec<usize> = (0..town.members.len()).collect();
    town.strike(&everyone);
    load.hold();
    assert!(Queue::of(&data(&town, log)).wipe_tail(200).is_some());
    town.members[log].program = program;
    everyone.iter().for_each(|member| town.resume(*member));
    let seen = examined(&mut town, &[log], &load);
    load.finish();
    let complaint = seen.expect_err("THE CHECK IS BLIND: a wiped tail was not noticed");
    assert!(complaint.starts_with(LOSS), "{complaint}");
    println!("seen as it should be: {complaint}");
}

#[test]
#[ignore = "needs the original programs"]
fn a_wiped_tail_is_noticed_with_a_native_log() {
    lose_the_tail(Program::Native);
}

#[test]
#[ignore = "needs the original programs"]
fn a_wiped_tail_is_noticed_with_an_original_log() {
    lose_the_tail(Program::Original);
}

fn data(town: &Town, member: usize) -> PathBuf {
    let port = town.members[member].port;
    town.folder.join(format!("data-{port}"))
}

const STORAGE_TAG: &str = "0:0";

#[derive(Clone, Copy, Debug)]
enum Spill {
    ByValue,
    ByReference,
}

fn had_spilled(town: &Town, log: usize) -> bool {
    let events = town.events(log);
    let of = |kind: &'static str| events.iter().filter(move |event| event["Type"] == kind);
    let started = of("ProgramStart").map(moment).fold(0.0, f64::max);
    let mut restored =
        of("TLogPersistentStateRestore").filter(|restored| moment(restored) >= started);
    restored.any(|restored| {
        let (log, kept) = (&restored["LogId"], figure(restored, "Ver"));
        let mut began = of("TLogStart").filter(|began| began["ID"] == *log);
        let mut popped = of("TLogRestorePopped").filter(|popped| {
            moment(popped) >= started && popped["ID"] == *log && popped["Tag"] == STORAGE_TAG
        });
        began.any(|began| figure(began, "RecoveryTxnVersion") <= kept)
            && popped.any(|popped| figure(popped, "To") < kept)
    })
}

fn spill_and_kill(program: Program, spill: Spill, rounds: usize) {
    let (kind, setting) = match spill {
        Spill::ByValue => ("killed while spilling by value", "1"),
        Spill::ByReference => ("killed while spilling by reference", "2"),
    };
    let configuration = format!("{REDWOOD_LOGS} log_spill:={setting}");
    let mut town = Town::configured(&["stateless", "storage"], &[], &configuration);
    let storage = 1;
    let log = town.join_with(program, "log", &EARLY_SPILL);
    recruited(&town, log);
    settled(&town);
    let mut campaign = Campaign::over(town, &[log], HEAVY, kind);
    let spilled = (0..rounds).filter(|_| {
        let began = campaign.suspend(storage);
        campaign.press_on_until(800, began + LONGEST_BUILD_UP);
        let pause = campaign.chance.u64(..800);
        thread::sleep(Duration::from_millis(pause));
        campaign.strike(&[log]);
        campaign.resume(&[log]);
        campaign.wait_for_parked_until(began + LONGEST_SUSPENSION);
        let spilled = had_spilled(&campaign.town, log);
        campaign.town.signal(storage, "-CONT");
        let pause = campaign.chance.u64(..3000);
        thread::sleep(Duration::from_millis(pause));
        campaign.strike(&[log]);
        campaign.resume(&[log]);
        let what = format!(
            "killed while spilling ({}) and {pause} ms after the storage server came back",
            match spilled {
                true => "part was on disk",
                false => "nothing was on disk yet",
            }
        );
        campaign.check(&[log], &what);
        spilled
    });
    let spilled = spilled.count();
    assert!(
        spilled * 2 > rounds,
        "only {spilled} of {rounds} kills met spilled data"
    );
    println!("RESULT {spilled} of {rounds} kills met spilled data");
    campaign.conclude();
}

#[test]
#[ignore = "needs the original programs"]
fn acknowledged_commits_outlive_a_log_killed_while_it_spills_by_value() {
    spill_and_kill(Program::Native, Spill::ByValue, rounds(4));
}

#[test]
#[ignore = "needs the original programs"]
fn acknowledged_commits_outlive_a_log_killed_while_it_spills_by_reference() {
    spill_and_kill(Program::Native, Spill::ByReference, rounds(4));
}

#[test]
#[ignore = "needs the original programs"]
fn an_original_log_killed_while_it_spills_by_reference() {
    spill_and_kill(Program::Original, Spill::ByReference, rounds(4));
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

const STORAGES: [usize; 2] = [1, 2];

fn replicated(programs: &[Program]) -> (Town, Vec<usize>) {
    let mut town = Town::gathering("stateless", &zone(0));
    STORAGES.iter().for_each(|number| {
        town.join_with(Program::Original, "storage", &zone(*number));
    });
    let logs = programs.iter().enumerate();
    let logs = logs.map(|(number, program)| town.join_with(*program, "log", &zone(3 + number)));
    let logs: Vec<usize> = logs.collect();
    let count = logs.len();
    town.create(&format!(
        "double storage_engine=ssd-2 log_engine=ssd-redwood-1 logs={count}"
    ));
    logs.iter().for_each(|log| recruited(&town, *log));
    (town, logs)
}

fn mixture(kind: &str, programs: &[Program], heirs: Heirs, rounds: usize) {
    let (town, logs) = replicated(programs);
    let mut campaign = Campaign::over(town, &logs, LIGHT, kind);
    let spares = logs.len() > STORAGES.len();
    (0..rounds).for_each(|_| {
        campaign.press_on(&logs, 200, 1500);
        let struck = chosen(&mut campaign.chance, &logs);
        let company = match struck.len() == logs.len() {
            true => STORAGES.to_vec(),
            false => Vec::new(),
        };
        campaign.strike(&[struck.clone(), company.clone()].concat());
        if campaign.chance.bool() && matches!(heirs, Heirs::Alternating) {
            campaign.swap(&struck);
        }
        let is_late = campaign.chance.bool() && struck.len() == 1 && spares;
        let (now, late) = struck.split_at(match is_late {
            true => 0,
            false => struck.len(),
        });
        println!("striking logs {struck:?} and storage servers {company:?}, late: {late:?}");
        campaign.resume(&[now, &company].concat());
        let alive = logs.iter().copied().filter(|log| !late.contains(log));
        let alive: Vec<usize> = alive.collect();
        let programs = logs.iter().map(|log| campaign.town.members[*log].program);
        let what = format!("logs now {:?}", programs.collect::<Vec<Program>>());
        campaign.check(&alive, &what);
        campaign.press_on(&alive, 200, 0);
        campaign.resume(late);
    });
    if spares {
        campaign.press_on(&logs, 200, 0);
        campaign.strike(&logs[..1]);
        campaign.check(&logs[1..], "one log stays down");
        campaign.press_on(&logs[1..], 1000, 0);
        campaign.check(&logs[1..], "one log still down");
        campaign.resume(&logs[..1]);
    }
    campaign.conclude();
}

#[test]
#[ignore = "needs the original programs"]
fn acknowledged_commits_outlive_killed_logs_of_two_natives_and_an_original() {
    mixture(
        "three logs, two native and one original, programs swapped",
        &[Program::Native, Program::Native, Program::Original],
        Heirs::Alternating,
        rounds(8),
    );
}

#[test]
#[ignore = "needs the original programs"]
fn acknowledged_commits_outlive_killed_logs_of_three_natives() {
    mixture(
        "three native logs",
        &[Program::Native; 3],
        Heirs::Same,
        rounds(8),
    );
}

#[test]
#[ignore = "needs the original programs"]
fn acknowledged_commits_outlive_killed_logs_of_a_native_pair() {
    mixture(
        "two native logs",
        &[Program::Native; 2],
        Heirs::Same,
        rounds(8),
    );
}

#[test]
#[ignore = "needs the original programs"]
fn three_original_logs_go_through_the_same() {
    mixture(
        "three original logs",
        &[Program::Original; 3],
        Heirs::Same,
        rounds(8),
    );
}

#[test]
#[ignore = "needs the original programs"]
fn an_original_log_goes_through_the_same_campaign() {
    campaign(
        "whole cluster killed, original log",
        Program::Original,
        Victims::Everyone,
        Heirs::Same,
        rounds(5),
    );
}

fn sync_floor(folder: &Path) -> Speed {
    let mut file = fs::File::create(folder.join("floor")).unwrap();
    let times = (0..200).map(|_| {
        let began = Instant::now();
        file.write_all(&[7; 4096]).unwrap();
        file.sync_all().unwrap();
        began.elapsed().as_secs_f64()
    });
    Speed::of(times.collect(), 1.0)
}

fn machine_load() -> String {
    let told = Command::new("sysctl").args(["-n", "vm.loadavg"]).output();
    String::from_utf8(told.unwrap().stdout)
        .unwrap()
        .trim()
        .to_owned()
}

fn speed(program: Program, clients: usize, bytes: usize) -> Speed {
    let (town, log) = founded_with(program);
    let speed = measured(&town.folder, clients, bytes, 5.0, 15.0);
    let megabytes = town.resident_bytes(log) >> 20;
    println!(
        "  {program:?}, {clients} clients, {bytes} bytes: {speed}, log process holds {megabytes} MB"
    );
    speed
}

#[test]
#[ignore = "needs the original programs and a quiet machine"]
fn commits_per_second_and_latency_next_to_the_original() {
    let floor = sync_floor(&std::env::temp_dir());
    println!("one page written and synced to the disk itself: {floor}");
    println!(
        "load of the machine before the first run: {}",
        machine_load()
    );
    let shapes = [(1, 200), (32, 200), (256, 200), (32, 20_000)];
    shapes.iter().for_each(|(clients, bytes)| {
        let order = [
            Program::Original,
            Program::Native,
            Program::Native,
            Program::Original,
        ];
        let speeds = order.map(|program| (program, speed(program, *clients, *bytes)));
        speeds.iter().for_each(|(program, speed)| {
            assert!(
                speed.median > 0.8 * floor.median,
                "{program:?} answers faster than the disk can sync: {speed}"
            );
        });
        println!("load of the machine now: {}", machine_load());
        let mean = |wanted: Program| {
            let mine = speeds.iter().filter(|(program, _)| *program == wanted);
            mine.map(|(_, speed)| speed.per_second).sum::<f64>() / 2.0
        };
        let (original, native) = (mean(Program::Original), mean(Program::Native));
        println!(
            "RESULT {clients} clients, {bytes} bytes: original {original:.0}, native {native:.0} \
             commits per second, {:.2} times the original",
            native / original
        );
    });
}

const HEADER_PAGE: usize = 4096;

fn store(town: &Town, log: usize) -> PathBuf {
    let files = fs::read_dir(data(town, log)).unwrap().flatten();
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

fn clear_and_kill(program: Program, heirs: Heirs, rounds: usize) {
    let configuration = format!("{REDWOOD_LOGS} log_spill:=1");
    let mut town = Town::configured(&["stateless", "storage"], &[], &configuration);
    let storage = 1;
    let log = town.join_with(program, "log", &EARLY_SPILL);
    recruited(&town, log);
    settled(&town);
    let kind = format!("killed in the middle of a large clear, {program:?}, {heirs:?}");
    let mut campaign = Campaign::over(town, &[log], HEAVY, &kind);
    let caught = (0..rounds).filter(|_| {
        let began = campaign.suspend(storage);
        campaign.press_on_until(1200, began + LONGEST_BUILD_UP);
        campaign.load.hold();
        let store = store(&campaign.town, log);
        campaign.town.signal(storage, "-CONT");
        let end = Instant::now() + Duration::from_secs(40);
        let is_pending = || pending_clears(&store).is_some_and(|records| records > 0);
        while !is_pending() && Instant::now() < end {
            thread::sleep(Duration::from_micros(500));
        }
        campaign.strike(&[log]);
        let left = pending_clears(&store);
        let killed = campaign.town.members[log].program;
        if let Heirs::Alternating = heirs {
            campaign.swap(&[log]);
        }
        campaign.resume(&[log]);
        let now = campaign.town.members[log].program;
        let what = format!("{killed:?} killed with {left:?} clears pending, now {now:?}");
        campaign.check(&[log], &what);
        left.is_some_and(|records| records > 0)
    });
    let caught = caught.count();
    assert!(
        caught * 5 >= rounds,
        "only {caught} of {rounds} kills met pending clears"
    );
    println!("RESULT {caught} of {rounds} kills met pending clears");
    campaign.conclude();
}

#[test]
#[ignore = "needs the original programs"]
fn a_log_killed_in_the_middle_of_a_large_clear_goes_on_with_it() {
    clear_and_kill(Program::Native, Heirs::Same, rounds(4));
}

#[test]
#[ignore = "needs the original programs"]
fn an_original_log_killed_in_the_middle_of_a_large_clear() {
    clear_and_kill(Program::Original, Heirs::Same, rounds(4));
}

#[test]
#[ignore = "needs the original programs"]
fn the_other_program_goes_on_with_a_large_clear() {
    clear_and_kill(Program::Native, Heirs::Alternating, rounds(4));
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
    eventually(300, "a recovery in the wanted region", || {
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

fn recovered_at_rest(campaign: &Campaign, center: &str) {
    campaign.load.hold();
    recovered(&campaign.town, center);
    campaign.load.release();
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
    let kind = format!("two regions, satellite and routers, {program:?}");
    let mut campaign = Campaign::over(town, &logs, LIGHT, &kind);
    (0..rounds).for_each(|_| {
        campaign.press_on(&logs, 200, 1500);
        let struck = chosen(&mut campaign.chance, &logs);
        campaign.strike(&struck);
        campaign.resume(&struck);
        campaign.check(&logs, &format!("logs {struck:?} killed"));
    });
    campaign.press_on(&logs, 200, 0);
    recovered_at_rest(&campaign, "one");
    arrange(&campaign.town, 0, 1);
    campaign.press_on(&logs, 600, 0);
    recovered_at_rest(&campaign, "two");
    campaign.check(&logs, "the second region took over");
    campaign.press_on(&logs, 500, 0);
    campaign.check(&logs, "commits in the second region");
    campaign.load.hold();
    logs.iter().for_each(|log| released(&campaign.town, *log));
    campaign.load.release();
    println!("every log let go of its data");
    campaign.conclude();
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

fn moment(event: &Event) -> f64 {
    event["Time"].parse().unwrap()
}

fn asked_while_deleting(town: &Town, log: usize) -> bool {
    let events = town.events(log);
    let latest = |found: &dyn Fn(&Event) -> bool| {
        let found = events.iter().filter(|event| found(event));
        found.map(moment).fold(0.0, f64::max)
    };
    let is_new = |event: &Event| {
        event["Type"] == "Role"
            && event.get("As").is_some_and(|name| name == "SharedTLog")
            && event
                .get("Origination")
                .is_some_and(|origin| origin == "Recruited")
    };
    let recruited = latest(&is_new);
    let ended = events
        .iter()
        .filter(|event| event["Type"] == "TLogTerminated");
    let mut ended = ended.map(moment);
    let deleted = events
        .iter()
        .filter(|event| event["Type"] == "RedwoodShutdownComplete");
    let deleted: Vec<f64> = deleted.map(moment).collect();
    ended.any(|ended| {
        let next = deleted.iter().copied().filter(|deleted| *deleted >= ended);
        let gone = next.fold(f64::INFINITY, f64::min);
        ended <= recruited && recruited <= gone
    })
}

fn displace_and_ask(program: Program) {
    let (town, logs) = replicated(&[program; 3]);
    let kind = format!("three logs, {program:?}, asked again while deleting");
    let mut campaign = Campaign::over(town, &logs, LIGHT, &kind);
    let met = (0..rounds(6)).filter(|round| {
        let late = logs[round % logs.len()];
        let others: Vec<usize> = logs.iter().copied().filter(|log| *log != late).collect();
        campaign.press_on(&logs, 200, 0);
        campaign.strike(&[late]);
        campaign.check(&others, "one log is down");
        campaign.press_on(&others, 200, 0);
        campaign.load.hold();
        settled(&campaign.town);
        campaign.load.release();
        campaign.resume(&[late]);
        thread::sleep(Duration::from_millis(350));
        campaign.strike(&others[..1]);
        campaign.resume(&others[..1]);
        campaign.check(&logs, "the displaced log was asked again");
        campaign.press_on(&logs, 200, 0);
        asked_while_deleting(&campaign.town, late)
    });
    let met = met.count();
    println!("{met} recruitments met a log that was still deleting its files");
    assert!(
        met > 0,
        "THE TEST IS BLIND: no recruitment met a log that deletes its files"
    );
    campaign.conclude();
}

#[test]
#[ignore = "needs the original programs"]
fn a_log_that_was_just_displaced_answers_the_next_recruitment() {
    displace_and_ask(Program::Native);
}

#[test]
#[ignore = "needs the original programs"]
fn an_original_log_that_was_just_displaced_answers_the_next_recruitment() {
    displace_and_ask(Program::Original);
}

#[derive(Debug, Default, PartialEq, Eq)]
struct Work {
    fields: BTreeSet<String>,
    counted: BTreeSet<String>,
}

fn redwood_work(program: Program) -> Work {
    let configuration = format!("{REDWOOD_LOGS} log_spill:=1");
    let mut town = Town::configured(&["stateless", "storage"], &[], &configuration);
    let log = town.join_with(program, "log", &EARLY_SPILL);
    recruited(&town, log);
    settled(&town);
    let mut load = Load::begin(&town.folder, HEAVY);
    town.signal(1, "-STOP");
    progress(&mut town, &[log], &load, 0, 800);
    town.signal(1, "-CONT");
    thread::sleep(Duration::from_secs(12));
    load.finish();
    let reports = eventually(60, "five reports of Redwood", || {
        let reports = town.events_of(log, "RedwoodMetrics");
        (reports.len() >= 5).then_some(reports)
    });
    let numbers = |report: &Event| -> Vec<(String, f64)> {
        let numbers = report.iter();
        let numbers = numbers.filter_map(|(name, value)| Some((name.clone(), value.parse().ok()?)));
        numbers.collect()
    };
    let counted = reports.iter().flat_map(numbers);
    let counted = counted.filter(|(_, value)| *value != 0.0);
    Work {
        fields: reports[1].keys().cloned().collect(),
        counted: counted.map(|(name, _)| name).collect(),
    }
}

#[test]
#[ignore = "needs the original programs"]
fn the_work_of_redwood_is_told_as_the_original_tells_it() {
    let [original, native] = [Program::Original, Program::Native].map(redwood_work);
    let only = |left: &BTreeSet<String>, right: &BTreeSet<String>| {
        left.difference(right).cloned().collect::<Vec<String>>()
    };
    println!(
        "{} fields; only counted by the original: {:?}, only by the native log: {:?}",
        original.fields.len(),
        only(&original.counted, &native.counted),
        only(&native.counted, &original.counted)
    );
    assert_eq!(only(&original.fields, &native.fields), Vec::<String>::new());
    assert_eq!(only(&native.fields, &original.fields), Vec::<String>::new());
}

fn soak(program: Program) -> [u64; 2] {
    let (mut town, log) = founded_with(program);
    let mut load = Load::begin(&town.folder, HEAVY);
    let sizes = (1..=rounds(12)).map(|step| {
        thread::sleep(Duration::from_secs(15));
        let live = Queue::of(&data(&town, log)).live_pages() * 4096 >> 20;
        let files = Queue::of(&data(&town, log)).files();
        let files = files.iter().map(|file| fs::metadata(file).unwrap().len());
        let on_disk = files.sum::<u64>() >> 20;
        let held = town.resident_bytes(log) as u64 >> 20;
        println!(
            "{program:?} after {} s: {} commits, {live} MB of the queue in use, {on_disk} MB of \
             files, {held} MB of memory",
            15 * step,
            load.commits()
        );
        [live as u64, held]
    });
    let sizes: Vec<[u64; 2]> = sizes.collect();
    verified(&mut town, &[log], &load);
    load.finish();
    let later = &sizes[sizes.len() / 2..];
    [0, 1].map(|place| later.iter().map(|sizes| sizes[place]).max().unwrap())
}

#[test]
#[ignore = "needs the original programs"]
fn a_native_log_lets_go_of_disk_and_memory_like_the_original() {
    let [original, native] = [Program::Original, Program::Native].map(soak);
    println!(
        "RESULT most MB of queue and of memory in the second half: original {original:?}, native \
         {native:?}"
    );
    std::iter::zip(original, native).for_each(|(original, native)| {
        assert!(
            native < 2 * original + 200,
            "{native} MB, the original {original} MB"
        );
    });
}

fn roles_given(program: Program, class: &'static str, others: &[&'static str]) -> BTreeSet<String> {
    let mut town = Town::configured(others, &[], REDWOOD_LOGS);
    let member = town.join(program, class);
    recruited(&town, member);
    thread::sleep(Duration::from_secs(60));
    town.keeps("hello", "world");
    let refused = town.events_of(member, "RecruitmentRefused");
    assert!(
        refused.is_empty(),
        "{class} next to {others:?}: {refused:?}"
    );
    let begun = town.events_of(member, "Role");
    let begun = begun.iter().filter(|event| event["Transition"] == "Begin");
    let given = begun.map(|event| event["As"].clone()).collect();
    println!("{others:?} and {program:?} {class}: {given:?}");
    given
}

#[test]
#[ignore = "needs the original programs"]
fn the_classes_log_and_transaction_get_logs_and_nothing_else() {
    let layouts: [&[&str]; 3] = [
        &["unset", "unset"],
        &["stateless", "storage"],
        &["unset", "stateless", "storage"],
    ];
    let expected = ["SharedTLog", "TLog", "Worker"].map(str::to_owned);
    thread::scope(|scope| {
        for program in [Program::Original, Program::Native] {
            for class in ["log", "transaction"] {
                for others in layouts {
                    let expected = &expected;
                    scope.spawn(move || {
                        let given = roles_given(program, class, others);
                        assert_eq!(given, expected.iter().cloned().collect());
                    });
                }
            }
        }
    });
    println!("RESULT classes log and transaction get logs and nothing else");
}

const CONTROLLER: usize = 0;
const FROZEN: usize = 1;
const LIST_FETCH_FAILED: &str = "11";

fn latest_limit(town: &Town) -> Event {
    town.events_of(CONTROLLER, "RkUpdate").pop().unwrap()
}

fn stands_still(program: Program) {
    let configuration = format!("{REDWOOD_LOGS} log_spill:=2");
    let mut town = Town::configured(&["stateless", "storage"], &[], &configuration);
    let log = town.join_with(program, "log", &EARLY_SPILL);
    recruited(&town, log);
    settled(&town);
    let mut campaign = Campaign::over(town, &[log], HEAVY, &format!("frozen storage, {program:?}"));
    campaign.press_on(&[log], 200, 0);
    let frozen = campaign.suspend(FROZEN);
    campaign.press_on_until(600, frozen + LONGEST_BUILD_UP);
    campaign.town.strike(&[log]);
    let killed = frozen.elapsed().as_secs_f64();
    let at = campaign.load.commits();
    campaign.resume(&[log]);
    progress(&mut campaign.town, &[log], &campaign.load, at, 100);
    let served = frozen.elapsed().as_secs_f64();
    assert!(had_spilled(&campaign.town, log), "nothing had been spilled");
    let limit = eventually(60, "a ratekeeper without a list of servers", || {
        let limit = latest_limit(&campaign.town);
        (limit["TPSLimit"] == "0").then_some(limit)
    });
    let stopped = frozen.elapsed().as_secs_f64();
    assert_eq!(limit["Reason"], LIST_FETCH_FAILED, "{limit:?}");
    let later = eventually(120, "ten seconds without a commit", || {
        let before = campaign.load.commits();
        thread::sleep(Duration::from_secs(10));
        (campaign.load.commits() == before).then_some(before)
    });
    let still = frozen.elapsed().as_secs_f64();
    let limit = latest_limit(&campaign.town);
    assert_eq!(limit["TPSLimit"], "0", "{limit:?}");
    assert_eq!(limit["Reason"], LIST_FETCH_FAILED, "{limit:?}");
    campaign.town.signal(FROZEN, "-CONT");
    let thawed = Instant::now();
    progress(&mut campaign.town, &[log], &campaign.load, later, 200);
    println!(
        "RESULT {program:?} log, storage server frozen at 0 s: log killed at {killed:.1} s, 100 \
         commits after its restart by {served:.1} s, ratekeeper at 0 with reason 11 by \
         {stopped:.1} s, no commit at all in the 10 s before {still:.1} s, 200 commits {:.1} s \
         after the storage server went on",
        thawed.elapsed().as_secs_f64()
    );
    campaign.check(&[log], "after the storage server went on");
    campaign.load.finish();
}

#[test]
#[ignore = "needs the original programs"]
fn a_frozen_storage_server_stops_every_commit_with_an_original_log() {
    stands_still(Program::Original);
}

#[test]
#[ignore = "needs the original programs"]
fn a_frozen_storage_server_stops_every_commit_with_a_native_log() {
    stands_still(Program::Native);
}

const PATIENCE: Duration = Duration::from_secs(45);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Controller {
    WentOn,
    WaitedForever,
}

impl Controller {
    fn seen(load: &Load, commits: u64, end: Instant) -> Self {
        while load.commits() < commits && Instant::now() < end {
            thread::sleep(Duration::from_millis(50));
        }
        match load.commits() < commits {
            true => Self::WaitedForever,
            false => Self::WentOn,
        }
    }
}

fn restarted_while_asked(program: Program) -> Controller {
    let (mut town, logs) = replicated(&[program; 3]);
    let mut load = Load::begin(&town.folder, LIGHT);
    progress(&mut town, &logs, &load, 0, 300);
    settled(&town);
    let former = recoveries(&town);
    town.signal(logs[0], "-STOP");
    town.strike(&logs[1..2]);
    town.resume(logs[1]);
    eventually(60, "a controller that asks for logs", || {
        let state = town.events_of(CONTROLLER, "MasterRecoveryState").pop()?;
        let is_asking = state["Status"] == "initializing_transaction_servers";
        (is_asking || recoveries(&town) > former).then_some(())
    });
    town.strike(&logs[..1]);
    town.resume(logs[0]);
    let before = load.commits();
    let end = Instant::now() + PATIENCE;
    let controller = Controller::seen(&load, before + 100, end);
    if controller == Controller::WaitedForever {
        println!("  {program:?}: {}", town.mood());
        town.strike(&[CONTROLLER]);
        town.resume(CONTROLLER);
    }
    verified(&mut town, &logs, &load);
    load.finish();
    controller
}

fn count_waits(program: Program) {
    let rounds = rounds(5);
    let ends = (0..rounds).map(|_| restarted_while_asked(program));
    let waited = ends.filter(|end| *end == Controller::WaitedForever).count();
    println!(
        "RESULT {program:?} log killed and restarted while it was asked: the original controller \
         waited for more than 45 s in {waited} of {rounds} cases; restarting it helped every time, \
         no commit was lost"
    );
}

#[test]
#[ignore = "needs the original programs"]
fn an_original_log_is_restarted_while_the_controller_asks_it() {
    count_waits(Program::Original);
}

#[test]
#[ignore = "needs the original programs"]
fn a_native_log_is_restarted_while_the_controller_asks_it() {
    count_waits(Program::Native);
}

fn recoveries(town: &Town) -> usize {
    let states = town.events_of(CONTROLLER, "MasterRecoveryState");
    let accepting = states
        .iter()
        .filter(|state| state["Status"] == "accepting_commits");
    accepting.count()
}

fn frozen_with_the_former_log(program: Program) -> Controller {
    let configuration = format!("{REDWOOD_LOGS} log_spill:=2");
    let mut town = Town::configured(&["stateless", "storage"], &[], &configuration);
    let former = eventually(60, "the generation without the new log", || {
        Some(recoveries(&town)).filter(|recoveries| *recoveries > 0)
    });
    let mut load = Load::begin(&town.folder, LIGHT);
    let log = town.join_with(program, "log", &EARLY_SPILL);
    eventually(60, "a generation with the new log", || {
        (recoveries(&town) > former).then_some(())
    });
    town.signal(FROZEN, "-STOP");
    let before = load.commits();
    progress(&mut town, &[log], &load, before, 100);
    town.strike(&[log]);
    town.resume(log);
    let struck = load.commits();
    let end = Instant::now() + Duration::from_secs(12);
    let controller = Controller::seen(&load, struck + 100, end);
    let state = town.events_of(CONTROLLER, "MasterRecoveryState").pop();
    println!(
        "  {program:?}: {controller:?} in {}",
        state.unwrap()["Status"]
    );
    town.signal(FROZEN, "-CONT");
    progress(&mut town, &[log], &load, struck, 200);
    verified(&mut town, &[log], &load);
    load.finish();
    controller
}

fn count_waits_for_the_former_log(program: Program) {
    let rounds = rounds(5);
    let ends = (0..rounds).map(|_| frozen_with_the_former_log(program));
    let waited = ends.filter(|end| *end == Controller::WaitedForever).count();
    println!(
        "RESULT {program:?} log killed while the process of the former log was frozen: no \
         recovery within 12 s in {waited} of {rounds} cases, every one went on with the frozen \
         process, no commit was lost"
    );
}

#[test]
#[ignore = "needs the original programs"]
fn an_original_log_waits_for_a_frozen_former_log() {
    count_waits_for_the_former_log(Program::Original);
}

#[test]
#[ignore = "needs the original programs"]
fn a_native_log_waits_for_a_frozen_former_log() {
    count_waits_for_the_former_log(Program::Native);
}
