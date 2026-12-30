mod campaign;
mod load;
mod town;

use std::{
    env, fs,
    io::Write,
    os::unix::fs::symlink,
    path::{Path, PathBuf},
    process::Command,
    thread,
    time::{Duration, Instant},
};

use campaign::{Queue, rounds};
use load::{
    HEAVY, LIGHT, Load, REDWOOD_LOGS, founded_with, progress, recruited, settled, verified,
};
use town::{Event, Program, Town, eventually, free_port};

const PATIENCE: Duration = Duration::from_secs(60);
const TOLD: [&str; 5] = ["NextPageSeq", "Ver", "Error", "LastPoppedSeq", "PoppedSeq"];

struct Damage {
    name: &'static str,
    strike: fn(&Queue),
}

const DAMAGES: [Damage; 16] = [
    Damage {
        name: "none",
        strike: |_| {},
    },
    Damage {
        name: "the last page is torn",
        strike: |queue| queue.change(0, |page| page[40..].fill(0)),
    },
    Damage {
        name: "a payload byte of a page near the end is flipped",
        strike: |queue| queue.change(20, |page| page[1000] ^= 1),
    },
    Damage {
        name: "a payload byte of a page in the middle is flipped",
        strike: |queue| queue.change(1000, |page| page[1000] ^= 1),
    },
    Damage {
        name: "the sequence of a page near the end is changed",
        strike: |queue| queue.change(20, |page| page[17] ^= 1),
    },
    Damage {
        name: "a page in the middle is zeroed",
        strike: |queue| queue.change(700, |page| page.fill(0)),
    },
    Damage {
        name: "an old page stands at the end",
        strike: |queue| {
            let old = queue.page(300);
            queue.change(0, |page| page.copy_from_slice(&old));
        },
    },
    Damage {
        name: "the file is cut between pages",
        strike: |queue| queue.cut(50, 0),
    },
    Damage {
        name: "the file is cut within a page",
        strike: |queue| queue.cut(50, 1234),
    },
    Damage {
        name: "all but ten of the pages in use are wiped",
        strike: |queue| queue.wipe(queue.live_pages() - 10),
    },
    Damage {
        name: "exactly the pages in use are wiped",
        strike: |queue| queue.wipe(queue.live_pages()),
    },
    Damage {
        name: "one more is wiped than was in use",
        strike: |queue| queue.wipe(queue.live_pages() + 1),
    },
    Damage {
        name: "two more are wiped than were in use",
        strike: |queue| queue.wipe(queue.live_pages() + 2),
    },
    Damage {
        name: "three more are wiped than were in use",
        strike: |queue| queue.wipe(queue.live_pages() + 3),
    },
    Damage {
        name: "twenty more are wiped than were in use",
        strike: |queue| queue.wipe(queue.live_pages() + 20),
    },
    Damage {
        name: "both files are empty",
        strike: |queue| {
            queue
                .files()
                .iter()
                .for_each(|file| fs::write(file, b"").unwrap());
        },
    },
];

fn told(event: &Event) -> String {
    let details = TOLD.iter().filter_map(|name| {
        let value = event.get(*name)?;
        Some(format!("{name}={value}"))
    });
    format!(
        "{} {}",
        event["Type"],
        details.collect::<Vec<_>>().join(" ")
    )
}

fn of_the_log(event: &Event) -> bool {
    event
        .get("File0Name")
        .is_some_and(|name| name.contains("logqueue"))
}

fn starts_within_destroyed_page(events: &[Event]) -> bool {
    let latest = |kind: &str| {
        let mut events = events.iter().rev();
        events.find(|event| event["Type"] == kind && of_the_log(event))
    };
    let start = latest("DQRecStart").filter(|start| start["ReadBufPos"] != "0");
    start
        .zip(latest("DQRecInvalidPage"))
        .is_some_and(|(start, invalid)| start["NextReadLoc"] == invalid["NextReadLocation"])
}

fn decision(town: &mut Town, log: usize) -> Vec<String> {
    let is_over = |event: &Event| {
        event["Type"] == "TLogStop"
            || (event["Type"] == "TLogError" && event["Error"] != "worker_removed")
    };
    eventually(60, "a decision about the damage", || {
        let decided = town.events(log).iter().any(is_over);
        (decided || town.ended(log).is_some()).then_some(())
    });
    thread::sleep(Duration::from_millis(1500));
    let events = town.events(log);
    let told_of = events.iter().filter(|event| {
        let kind = event["Type"].as_str();
        is_over(event) || (kind == "DQRecovered" && of_the_log(event))
    });
    let mut told_of: Vec<String> = told_of.map(told).collect();
    told_of.extend(starts_within_destroyed_page(&events).then(|| DESTROYED_START.to_owned()));
    let ended = town.ended(log).map(|status| status.code());
    told_of.push(format!("ended {ended:?}"));
    told_of
}

fn released_part(town: &Town, log: usize) -> PathBuf {
    let folder = town.folder.join(format!("data-{}", town.members[log].port));
    eventually(120, "a queue with a released part", || {
        let queue = Queue::of(&folder);
        let live = queue.live_pages();
        (live > 1200 && live + 100 < queue.used_pages()).then_some(())
    });
    folder
}

const DESTROYED_START: &str = "reading starts within a destroyed page";

fn agree(original: &[String], native: &[String]) -> bool {
    let says = |decision: &[String], what: &str| decision.iter().any(|line| line.contains(what));
    let is_beyond_repair =
        says(original, DESTROYED_START) || says(original, "Error=internal_error");
    let refuses = says(native, "TLogError") && !says(native, "TLogStop");
    let trips = says(original, "Error=internal_error") && !says(original, DESTROYED_START);
    original == native || (is_beyond_repair && refuses) || trips
}

fn is_refusal(decided: &[String]) -> bool {
    decided.iter().any(|line| line.contains("TLogError"))
}

fn tells_the_operator(town: &Town, log: usize) {
    let told = town.output(log);
    let folder = town.folder.join(format!("data-{}", town.members[log].port));
    let files = Queue::of(&folder).files();
    let names = files.iter().map(|file| file.file_name().unwrap());
    let names = names.map(|name| name.to_str().unwrap().to_owned());
    let expected = names.chain(["exclude <its address>".to_owned()]);
    expected.for_each(|part| assert!(told.contains(&part), "{part} is missing in: {told}"));
    assert_eq!(town.events_of(log, "LogFilesDamaged").len(), 1);
}

fn compare(maker: Program) {
    let (mut town, log) = founded_with(maker);
    let mut load = Load::begin(&town.folder, LIGHT);
    progress(&mut town, &[log], &load, 0, 3000);
    released_part(&town, log);
    let everyone: Vec<usize> = (0..town.members.len()).collect();
    town.strike(&everyone);
    let refuge = town.twin(|_| {}, &[Program::Original, Program::Original, maker]);
    load.finish();
    drop(refuge);
    let data = format!("data-{}", town.members[log].port);
    let wanted = env::var("CRUSTACEAN_DAMAGE").unwrap_or_default();
    let damages = DAMAGES.iter().enumerate();
    let damages = damages.filter(|(place, damage)| *place == 0 || damage.name.contains(&wanted));
    let decisions = damages.map(|(_, damage)| {
        let decided = [Program::Original, Program::Native].map(|program| {
            let strike = |folder: &Path| (damage.strike)(&Queue::of(&folder.join(&data)));
            let programs = [Program::Original, Program::Original, program];
            let mut twin = town.twin(strike, &programs);
            let decided = decision(&mut twin, log);
            if program == Program::Native && is_refusal(&decided) {
                tells_the_operator(&twin, log);
            }
            decided
        });
        println!("{}: {:#?}", damage.name, decided[0]);
        (damage.name, decided)
    });
    let decisions: Vec<_> = decisions.collect();
    let (_, [undamaged, _]) = &decisions[0];
    let unseen = decisions[1..]
        .iter()
        .filter(|(_, [original, _])| original == undamaged);
    let unseen: Vec<&str> = unseen.map(|(name, _)| *name).collect();
    assert!(
        unseen.is_empty(),
        "THE CHECK IS BLIND: {unseen:?} changed nothing for the original"
    );
    let different: Vec<_> = decisions
        .iter()
        .filter(|(_, [original, native])| !agree(original, native))
        .collect();
    assert!(different.is_empty(), "{different:#?}");
    let safer = decisions
        .iter()
        .filter(|(_, [original, native])| original != native);
    let safer: Vec<_> = safer.collect();
    println!("where the original does not come back and the native log differs: {safer:#?}");
    println!(
        "RESULT {} damages to a queue of {maker:?}: each changes what is recovered, {} are decided \
         the same, in {} the original goes into a dead end or fails an assertion",
        decisions.len() - 1,
        decisions.len() - 1 - safer.len(),
        safer.len()
    );
}

#[test]
#[ignore = "needs the original programs"]
fn damage_to_an_original_queue_is_judged_like_the_original_does() {
    compare(Program::Original);
}

#[test]
#[ignore = "needs the original programs"]
fn damage_to_a_native_queue_is_judged_like_the_original_does() {
    compare(Program::Native);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Course {
    Refused,
    WentOn,
    BeyondRepair,
}

fn comes_to_rest(load: &Load, longest: Duration) -> bool {
    let end = Instant::now() + longest;
    while !load.is_parked() && Instant::now() < end {
        thread::sleep(Duration::from_millis(100));
    }
    load.is_parked()
}

fn assert_beyond_repair(town: &mut Town, log: usize, load: &Load, copy: &Path) {
    let everyone: Vec<usize> = (0..town.members.len()).collect();
    town.strike(&everyone);
    town.go_back_to(copy);
    town.members[log].program = Program::Original;
    everyone.iter().for_each(|member| town.resume(*member));
    assert!(
        !comes_to_rest(load, PATIENCE),
        "the cluster comes back with an original log on the same files, but not with a native one"
    );
}

fn go_on_after(extra: usize) -> Course {
    let (mut town, log) = founded_with(Program::Native);
    let everyone: Vec<usize> = (0..town.members.len()).collect();
    let mut load = Load::begin(&town.folder, LIGHT);
    let folder = released_part(&town, log);
    town.strike(&everyone);
    load.hold();
    let queue = Queue::of(&folder);
    queue.wipe(queue.live_pages() + extra);
    let copy = town.keep_copy();
    everyone.iter().for_each(|member| town.resume(*member));
    let decided = decision(&mut town, log);
    let is_refused = is_refusal(&decided);
    match (is_refused, !is_refused && comes_to_rest(&load, PATIENCE)) {
        (true, _) => {
            tells_the_operator(&town, log);
            load.abandon();
            fs::remove_dir_all(copy).unwrap();
            Course::Refused
        }
        (false, false) => {
            assert_beyond_repair(&mut town, log, &load, &copy);
            load.abandon();
            Course::BeyondRepair
        }
        (false, true) => {
            fs::remove_dir_all(copy).unwrap();
            load.finish();
            let cleared = town.console(r#"writemode on; clearrange "" \xff"#);
            assert!(cleared.contains("Committed"), "{cleared}");
            let mut load = Load::begin(&town.folder, LIGHT);
            (1..=3).for_each(|round| {
                progress(&mut town, &[log], &load, load.commits(), 700);
                town.strike(&everyone);
                load.hold();
                everyone.iter().for_each(|member| town.resume(*member));
                let found = verified(&mut town, &[log], &load);
                println!(
                    "  opened again {round} times, {} commits read back",
                    found.commits
                );
            });
            load.finish();
            Course::WentOn
        }
    }
}

#[test]
#[ignore = "needs the original programs"]
fn a_log_that_goes_on_after_damage_keeps_what_it_acknowledges() {
    let courses = (0..rounds(6)).map(|round| {
        let extra = [0, 1, 2, 3, 20, 40][round % 6];
        let course = go_on_after(extra);
        println!("{extra} pages more than in use were wiped: {course:?}");
        course
    });
    let courses: Vec<Course> = courses.collect();
    let [refused, went_on, beyond] = [Course::Refused, Course::WentOn, Course::BeyondRepair]
        .map(|wanted| courses.iter().filter(|course| **course == wanted).count());
    assert!(went_on > 0, "THE TEST IS BLIND: the log refused every time");
    println!(
        "RESULT after damage a native log refused {refused} times and went on {went_on} times; \
         whenever it went on, it was opened again three times with every commit. {beyond} times \
         the cluster could not come back, and not with an original log on the same files either"
    );
}

struct Volume {
    image: PathBuf,
    place: PathBuf,
}

fn told_to(program: &str, words: &[&str]) {
    let output = Command::new(program).args(words).output().unwrap();
    assert!(output.status.success(), "{program} {words:?}: {output:?}");
}

impl Volume {
    fn of(folder: &Path, megabytes: usize) -> Self {
        let volume = Self {
            image: folder.join("small.dmg"),
            place: folder.join("small"),
        };
        fs::create_dir_all(&volume.place).unwrap();
        let size = format!("{megabytes}m");
        let image = volume.image.to_str().unwrap();
        let place = volume.place.to_str().unwrap();
        let create = [
            "create", "-size", &size, "-fs", "APFS", "-volname", "small", image,
        ];
        told_to("hdiutil", &create);
        told_to(
            "hdiutil",
            &["attach", "-nobrowse", "-mountpoint", place, image],
        );
        volume
    }
}

impl Drop for Volume {
    fn drop(&mut self) {
        let place = self.place.to_str().unwrap();
        Command::new("hdiutil")
            .args(["detach", "-force", place])
            .output()
            .map(drop)
            .unwrap_or_default();
        fs::remove_file(&self.image).unwrap_or_default();
    }
}

fn fill(path: &Path) {
    let mut file = fs::File::create(path).unwrap();
    [10 << 20, 1 << 20, 4096].iter().for_each(|size| {
        let block = vec![7; *size];
        while file
            .write_all(&block)
            .and_then(|()| file.sync_data())
            .is_ok()
        {}
    });
}

fn fill_the_disk(program: Program) -> Vec<String> {
    let mut town = Town::gathering("stateless", &[]);
    let storage = town.join(Program::Original, "storage");
    let volume = Volume::of(&town.folder, 700);
    let filler = volume.place.join("filler");
    let port = free_port();
    fs::create_dir_all(volume.place.join("data")).unwrap();
    symlink(
        volume.place.join("data"),
        town.folder.join(format!("data-{port}")),
    )
    .unwrap();
    let log = town.join_at(program, "log", port);
    town.create(REDWOOD_LOGS);
    recruited(&town, log);
    settled(&town);
    let mut load = Load::begin(&town.folder, HEAVY);
    progress(&mut town, &[log], &load, 0, 200);
    town.signal(storage, "-STOP");
    fill(&filler);
    let status = eventually(120, "a log that runs out of space", || town.ended(log));
    let at = load.commits();
    load.hold();
    let mut decided: Vec<String> = town
        .events(log)
        .iter()
        .filter(|event| event["Severity"] == "40")
        .map(told)
        .collect();
    decided.dedup();
    decided.push(format!("ended {:?}", status.code()));
    fs::remove_file(&filler).unwrap();
    town.resume(log);
    town.signal(storage, "-CONT");
    let found = verified(&mut town, &[log], &load);
    load.finish();
    println!(
        "{program:?}: the disk was full after {at} commits, {} rows are right, {decided:#?}, \
         it said {:?}",
        found.rows,
        town.output(log)
    );
    drop(town);
    drop(volume);
    decided
}

#[test]
#[ignore = "needs the original programs and mounts a small disk image"]
fn a_full_disk_ends_the_log_and_loses_nothing() {
    let original = fill_the_disk(Program::Original);
    let native = fill_the_disk(Program::Native);
    let has_failed = |decided: &[String]| {
        let ended = decided.last().is_some_and(|last| last == "ended Some(1)");
        ended && decided.iter().any(|event| event.contains("Error=io_error"))
    };
    assert!(has_failed(&original), "{original:#?}");
    assert!(has_failed(&native), "{native:#?}");
    println!("RESULT a full disk ends both programs with io_error, and nothing is lost");
}
