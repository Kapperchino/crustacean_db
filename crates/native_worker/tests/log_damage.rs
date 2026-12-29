mod load;
mod town;

use std::{
    fs,
    io::Write,
    ops::Range,
    os::unix::fs::symlink,
    path::{Path, PathBuf},
    process::Command,
};

use load::{HEAVY, LIGHT, Load, REDWOOD_LOGS, founded_with, progress, recruited, verified};
use town::{Event, Program, Town, eventually, free_port};

const PAGE: usize = 4096;
const SEQUENCE: Range<usize> = 16..24;
const TOLD: [&str; 5] = ["NextPageSeq", "Ver", "Error", "LastPoppedSeq", "PoppedSeq"];

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Place {
    sequence: u64,
    file: PathBuf,
    at: usize,
}

struct Queue {
    folder: PathBuf,
    pages: Vec<Place>,
}

impl Queue {
    fn of(folder: &Path) -> Self {
        let files = fs::read_dir(folder).unwrap().flatten();
        let files = files.map(|file| file.path());
        let files = files.filter(|path| path.extension().is_some_and(|kind| kind == "fdq"));
        let pages = files.flat_map(|file| {
            let bytes = fs::read(&file).unwrap();
            let pages = bytes.chunks_exact(PAGE).enumerate();
            let pages = pages.map(|(number, page)| Place {
                sequence: u64::from_le_bytes(page[SEQUENCE].try_into().unwrap()),
                file: file.clone(),
                at: number * PAGE,
            });
            pages.collect::<Vec<_>>()
        });
        let mut pages: Vec<Place> = pages.collect();
        pages.sort();
        Self {
            folder: folder.to_owned(),
            pages,
        }
    }

    fn from_end(&self, back: usize) -> &Place {
        &self.pages[self.pages.len() - 1 - back]
    }

    fn change(&self, back: usize, change: impl FnOnce(&mut [u8])) {
        let place = self.from_end(back);
        let mut bytes = fs::read(&place.file).unwrap();
        change(&mut bytes[place.at..place.at + PAGE]);
        fs::write(&place.file, bytes).unwrap();
    }

    fn page(&self, back: usize) -> Vec<u8> {
        let place = self.from_end(back);
        fs::read(&place.file).unwrap()[place.at..place.at + PAGE].to_vec()
    }

    fn cut(&self, back: usize, more: usize) {
        let place = self.from_end(back);
        let file = fs::OpenOptions::new()
            .write(true)
            .open(&place.file)
            .unwrap();
        file.set_len((place.at + more) as u64).unwrap();
    }

    fn files(&self) -> Vec<PathBuf> {
        let files = fs::read_dir(&self.folder).unwrap().flatten();
        let files = files.map(|file| file.path());
        files
            .filter(|path| path.extension().is_some_and(|kind| kind == "fdq"))
            .collect()
    }
}

struct Damage {
    name: &'static str,
    strike: fn(&Queue),
}

const DAMAGES: [Damage; 10] = [
    Damage {
        name: "none",
        strike: |_| {},
    },
    Damage {
        name: "the last page is torn",
        strike: |queue| queue.change(0, |page| page[2048..].fill(0)),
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

fn decision(town: &mut Town, log: usize) -> Vec<String> {
    eventually(60, "a decision about the damage", || {
        let stopped = !town.events_of(log, "TLogStop").is_empty();
        (stopped || town.ended(log).is_some()).then_some(())
    });
    let events = town.events(log);
    let told_of = events.iter().filter(|event| {
        let is_severe = event["Severity"].parse::<u32>().unwrap() >= 30;
        let kind = event["Type"].as_str();
        let is_loud_only_here = matches!(kind, "KnobIgnored" | "RecruitmentRefused");
        (is_severe && !is_loud_only_here)
            || matches!(kind, "TLogStop" | "TLogError")
            || (kind == "DQRecovered" && event["File0Name"].contains("logqueue"))
    });
    let mut told_of: Vec<String> = told_of.map(told).collect();
    let ended = town.ended(log).map(|status| status.code());
    told_of.push(format!("ended {ended:?}"));
    told_of
}

fn compare(maker: Program) {
    let (mut town, log) = founded_with(maker);
    let mut load = Load::begin(&town.folder, LIGHT);
    progress(&mut town, &[log], &load, 0, 3000);
    let everyone: Vec<usize> = (0..town.members.len()).collect();
    town.strike(&everyone);
    let refuge = town.twin(|_| {}, &[Program::Original, Program::Original, maker]);
    load.finish();
    drop(refuge);
    let data = format!("data-{}", town.members[log].port);
    let decisions = DAMAGES.iter().map(|damage| {
        let decided = [Program::Original, Program::Native].map(|program| {
            let strike = |folder: &Path| (damage.strike)(&Queue::of(&folder.join(&data)));
            let programs = [Program::Original, Program::Original, program];
            let mut twin = town.twin(strike, &programs);
            decision(&mut twin, log)
        });
        println!("{}: {:#?}", damage.name, decided[0]);
        (damage.name, decided)
    });
    let different: Vec<_> = decisions
        .filter(|(_, [original, native])| original != native)
        .collect();
    assert!(different.is_empty(), "{different:#?}");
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
    let rows = verified(&mut town, &[log], &load);
    load.finish();
    println!(
        "{program:?}: the disk was full after {at} commits, {rows} rows are right, {decided:#?}, \
         it said {:?}",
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
    println!("original {original:#?}, native {native:#?}");
}
