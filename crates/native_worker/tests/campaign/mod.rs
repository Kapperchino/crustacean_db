#![allow(dead_code)]

use std::{
    env, fs,
    ops::Range,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    thread,
    time::{Duration, Instant},
};

use fastrand::Rng;

use crate::{
    load::{Findings, LOSS, Load, Weight, awaited, examined, progress, verified},
    town::{Program, Town},
};

pub const PAGE: usize = 4096;
const SEQUENCE: Range<usize> = 16..24;
const POPPED: Range<usize> = 24..32;
const WIPED_PAGES: usize = 200;
const LEAST_WIPED: usize = 10;

pub fn rounds(usual: usize) -> usize {
    env::var("CRUSTACEAN_ROUNDS").map_or(usual, |rounds| rounds.parse().unwrap())
}

fn seed() -> u64 {
    env::var("CRUSTACEAN_SEED").map_or(1, |seed| seed.parse().unwrap())
}

pub fn other(program: Program) -> Program {
    match program {
        Program::Native => Program::Original,
        Program::Original => Program::Native,
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Place {
    pub sequence: u64,
    pub file: PathBuf,
    pub at: usize,
}

pub struct Queue {
    folder: PathBuf,
    pages: Vec<Place>,
}

impl Queue {
    pub fn of(folder: &Path) -> Self {
        let mut queue = Self {
            folder: folder.to_owned(),
            pages: Vec::new(),
        };
        let pages = queue.files().into_iter().flat_map(|file| {
            let bytes = fs::read(&file).unwrap();
            let pages = bytes.chunks_exact(PAGE).enumerate();
            let pages = pages.map(|(number, page)| Place {
                sequence: u64::from_le_bytes(page[SEQUENCE].try_into().unwrap()),
                file: file.clone(),
                at: number * PAGE,
            });
            pages.collect::<Vec<_>>()
        });
        queue.pages = pages.collect();
        queue.pages.sort();
        queue
    }

    pub fn files(&self) -> Vec<PathBuf> {
        let files = fs::read_dir(&self.folder).unwrap().flatten();
        let files = files.map(|file| file.path());
        let is_log = |path: &PathBuf| {
            let name = path.file_name().unwrap().to_string_lossy();
            name.starts_with("logqueue") && name.ends_with(".fdq")
        };
        files.filter(is_log).collect()
    }

    fn from_end(&self, back: usize) -> &Place {
        &self.pages[self.pages.len() - 1 - back]
    }

    pub fn change(&self, back: usize, change: impl FnOnce(&mut [u8])) {
        let place = self.from_end(back);
        let mut bytes = fs::read(&place.file).unwrap();
        change(&mut bytes[place.at..place.at + PAGE]);
        fs::write(&place.file, bytes).unwrap();
    }

    pub fn page(&self, back: usize) -> Vec<u8> {
        let place = self.from_end(back);
        fs::read(&place.file).unwrap()[place.at..place.at + PAGE].to_vec()
    }

    pub fn cut(&self, back: usize, more: usize) {
        let place = self.from_end(back);
        let file = fs::OpenOptions::new()
            .write(true)
            .open(&place.file)
            .unwrap();
        file.set_len((place.at + more) as u64).unwrap();
    }

    pub fn live_pages(&self) -> usize {
        let last = self.page(0);
        let number = |range: Range<usize>| u64::from_le_bytes(last[range].try_into().unwrap());
        ((number(SEQUENCE) - number(POPPED)) / PAGE as u64) as usize
    }

    pub fn used_pages(&self) -> usize {
        self.pages.iter().filter(|page| page.sequence > 0).count()
    }

    pub fn wipe(&self, count: usize) {
        let wiped = &self.pages[self.pages.len() - count..];
        self.files().iter().for_each(|file| {
            let mut bytes = fs::read(file).unwrap();
            let places = wiped.iter().filter(|place| place.file == *file);
            places.for_each(|place| bytes[place.at..place.at + PAGE].fill(0));
            fs::write(file, bytes).unwrap();
        });
    }

    pub fn wipe_tail(&self, most: usize) -> Option<usize> {
        let live = match self.pages.is_empty() {
            true => 0,
            false => self.live_pages(),
        };
        let count = most.min(live / 2);
        let wiped = (count >= LEAST_WIPED).then_some(count);
        wiped.into_iter().for_each(|count| self.wipe(count));
        wiped
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct Tally {
    rounds: usize,
    log_kills: usize,
    other_kills: usize,
    findings: Findings,
}

pub struct Campaign {
    pub town: Town,
    pub logs: Vec<usize>,
    pub load: Load,
    pub chance: Rng,
    kind: String,
    tally: Tally,
}

impl Campaign {
    pub fn over(town: Town, logs: &[usize], weight: Weight, kind: &str) -> Self {
        let seed = seed();
        println!(
            "{kind}: seed {seed}, folder {}, load {weight:?}",
            town.folder.display()
        );
        Self {
            load: Load::begin(&town.folder, weight),
            town,
            logs: logs.to_vec(),
            chance: Rng::with_seed(seed),
            kind: kind.to_owned(),
            tally: Tally::default(),
        }
    }

    pub fn press_on(&mut self, alive: &[usize], commits: u64, longest_pause: u64) {
        let before = self.load.commits();
        progress(&mut self.town, alive, &self.load, before, commits);
        thread::sleep(Duration::from_millis(self.chance.u64(..=longest_pause)));
    }

    pub fn suspend(&mut self, storage: usize) -> Instant {
        self.town.signal(storage, "-STOP");
        Instant::now()
    }

    pub fn press_on_until(&mut self, commits: u64, end: Instant) {
        let before = self.load.commits();
        while self.load.commits() < before + commits && Instant::now() < end {
            thread::sleep(Duration::from_millis(20));
        }
    }

    pub fn wait_for_parked_until(&self, end: Instant) {
        while !self.load.is_parked() && Instant::now() < end {
            thread::sleep(Duration::from_millis(20));
        }
    }

    pub fn strike(&mut self, members: &[usize]) {
        self.strike_under_load(members);
        self.load.hold();
    }

    pub fn strike_under_load(&mut self, members: &[usize]) {
        self.town.strike(members);
        let (logs, others): (Vec<usize>, Vec<usize>) = members
            .iter()
            .partition(|member| self.logs.contains(member));
        self.tally.log_kills += logs.len();
        self.tally.other_kills += others.len();
    }

    pub fn resume(&mut self, members: &[usize]) {
        members.iter().for_each(|member| self.town.resume(*member));
    }

    pub fn swap(&mut self, members: &[usize]) {
        members.iter().for_each(|member| {
            let member = &mut self.town.members[*member];
            member.program = other(member.program);
        });
    }

    fn megabytes(&self, ending: &str) -> Vec<u64> {
        let of = |log: &usize| {
            let port = self.town.members[*log].port;
            let folder = self.town.folder.join(format!("data-{port}"));
            let files = fs::read_dir(folder).unwrap().flatten();
            let files = files.filter(|file| file.file_name().to_string_lossy().ends_with(ending));
            let sizes = files.filter_map(|file| Some(file.metadata().ok()?.blocks() * 512));
            sizes.sum::<u64>() >> 20
        };
        self.logs.iter().map(of).collect()
    }

    pub fn check(&mut self, alive: &[usize], what: &str) {
        let at = self.load.commits();
        let found = verified(&mut self.town, alive, &self.load);
        let tally = &mut self.tally;
        tally.findings.rows += found.rows;
        tally.findings.commits += found.commits;
        let round = tally.rounds;
        tally.rounds += 1;
        println!(
            "{} round {round}: {what}; {at} commits acknowledged, {} newly read back, {} rows \
             right; on disk {:?} MB of queue and {:?} MB of store",
            self.kind,
            found.commits,
            found.rows,
            self.megabytes(".fdq"),
            self.megabytes(".redwood-v1")
        );
    }

    fn sees_a_loss(&mut self) -> String {
        let logs = self.logs.clone();
        self.press_on(&logs, 600, 0);
        let everyone: Vec<usize> = (0..self.town.members.len()).collect();
        self.load.hold();
        awaited(&mut self.town, &logs, "end of the last commits", || {
            self.load.is_parked().then_some(())
        });
        self.town.strike(&everyone);
        let wiped = logs.iter().map(|log| {
            let port = self.town.members[*log].port;
            Queue::of(&self.town.folder.join(format!("data-{port}"))).wipe_tail(WIPED_PAGES)
        });
        let wiped: Vec<Option<usize>> = wiped.collect();
        let count = wiped.iter().flatten().count();
        assert!(
            2 * count > logs.len(),
            "too little to wipe for a control: {wiped:?} pages, {}",
            self.town.mood()
        );
        self.resume(&everyone);
        let seen = examined(&mut self.town, &logs, &self.load);
        seen.err()
            .filter(|complaint| complaint.starts_with(LOSS))
            .unwrap_or_else(|| {
                panic!(
                    "THE CHECK IS BLIND: {wiped:?} pages were wiped from the logs and no loss was \
                     found, so the rounds before prove nothing"
                )
            })
    }

    pub fn conclude(mut self) {
        let logs = self.logs.clone();
        self.check(&logs, "end of the campaign");
        let acknowledged = self.load.proven();
        let complaint = self.sees_a_loss();
        let Tally {
            rounds,
            log_kills,
            other_kills,
            findings,
        } = self.tally;
        println!("control, seen as it should be: {complaint}");
        println!(
            "RESULT {}: {log_kills} log kills and {other_kills} other kills in {} rounds, \
             {acknowledged} commits acknowledged, {} of them read back, {} rows compared, none \
             lost; the control saw its loss",
            self.kind,
            rounds - 1,
            findings.commits,
            findings.rows
        );
        self.load.finish();
    }
}
