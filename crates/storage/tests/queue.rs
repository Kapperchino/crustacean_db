#[allow(dead_code)]
mod machine;

use std::{cell::RefCell, rc::Rc};

use crustacean_runtime::fault::Fault;
use crustacean_storage::{
    checksum::Checksum,
    excerpt::{Extent, Verification},
    location::Location,
    page::{HEADER_SIZE, PAGE_SIZE, PAYLOAD_SIZE},
    queue::{DiskQueue, Recovery},
    ring::{Disposal, Health, Paths, Tuning},
};
use machine::{Dice, Disk, Machine, for_each_seed};

const PAGE: i64 = PAGE_SIZE as i64;

struct Pushed {
    start: Location,
    end: Location,
    contents: Vec<u8>,
}

#[derive(Default)]
struct Progress {
    committed: Option<Location>,
    popped: Option<Location>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Lifetime {
    NeverOpened,
    Opened,
}

struct Model {
    lifetime: Lifetime,
    pushes: Vec<Pushed>,
    requested_pop: Location,
    acknowledged: Rc<RefCell<Progress>>,
}

fn tuning() -> Tuning {
    Tuning {
        extension: 10 * PAGE,
        shrinkage: 20 * PAGE,
        longest_truncate: 40 * PAGE,
        hard_limit: 8 * PAGE,
        removal_step: 4 * PAGE,
        removal_interval: 1.0,
        alarming_size: None,
    }
}

fn paths() -> Paths {
    Paths {
        stem: "log-".to_owned(),
        extension: "fdq".to_owned(),
    }
}

fn open(machine: &Machine, checksum: Checksum) -> Rc<DiskQueue<Machine>> {
    DiskQueue::new(machine.clone(), paths(), checksum, tuning())
}

fn contents(dice: &Dice) -> Vec<u8> {
    let length = match dice.below(4) {
        0 => dice.below(16),
        1 => PAYLOAD_SIZE as u64 - 2 + dice.below(4),
        2 => dice.below(5 * PAGE as u64),
        _ => dice.below(600),
    };
    (0..length).map(|_| dice.roll() as u8).collect()
}

fn normalized(location: Location) -> Location {
    match location.within_page() {
        0 => location.plus(HEADER_SIZE as i64),
        _ => location,
    }
}

struct Recovered {
    start: Location,
    contents: Vec<u8>,
}

fn recover(machine: &Machine, queue: &Rc<DiskQueue<Machine>>) -> Result<Recovered, Fault> {
    let recovery = machine.wait_for(Box::pin(queue.clone().initialize(Location::START)))?;
    let start = queue.next_read();
    let mut contents = Vec::new();
    let mut remaining = recovery == Recovery::Underway;
    while remaining {
        let wanted = 1 + machine.dice.below(3 * PAGE as u64) as usize;
        let chunk = machine
            .wait_for(Box::pin(queue.clone().read_next(wanted)))
            .expect("the log is readable");
        remaining = chunk.len() == wanted;
        contents.extend(chunk);
    }
    Ok(Recovered { start, contents })
}

impl Model {
    fn new() -> Self {
        Self {
            lifetime: Lifetime::NeverOpened,
            pushes: Vec::new(),
            requested_pop: Location::START,
            acknowledged: Rc::default(),
        }
    }

    fn bytes_between(&self, start: Location, end: Location) -> Vec<u8> {
        self.pushes
            .iter()
            .flat_map(located_bytes)
            .filter(|(location, _)| *location >= start && *location < end)
            .map(|(_, byte)| byte)
            .collect()
    }

    fn end(&self) -> Location {
        self.pushes.last().map_or(Location::START, |push| push.end)
    }

    fn check_recovery(&mut self, start: Location, recovered: &[u8]) {
        let progress = std::mem::take(&mut *self.acknowledged.borrow_mut());
        let committed = progress.committed.unwrap_or(Location::START);
        let popped = progress.popped.unwrap_or(Location::START);
        assert!(
            start <= normalized(self.requested_pop),
            "nothing extra is popped"
        );
        assert!(start >= popped, "acknowledged pops survive");
        let expected = self.bytes_between(start, self.end());
        assert!(
            expected.starts_with(recovered),
            "recovery returns a prefix of what was pushed"
        );
        let durable = self.bytes_between(start, committed);
        assert!(
            recovered.len() >= durable.len(),
            "acknowledged pushes survive: {} of {} bytes",
            recovered.len(),
            durable.len()
        );
        self.keep(start, recovered.len());
        self.requested_pop = start;
    }

    fn keep(&mut self, start: Location, bytes: usize) {
        let (older, readable): (Vec<_>, Vec<_>) = self
            .pushes
            .iter()
            .flat_map(located_bytes)
            .partition(|(location, _)| *location < start);
        self.pushes = older
            .into_iter()
            .chain(readable.into_iter().take(bytes))
            .map(|(location, byte)| Pushed {
                start: location,
                end: location.plus(1),
                contents: vec![byte],
            })
            .collect();
    }
}

fn located_bytes(push: &Pushed) -> impl Iterator<Item = (Location, u8)> {
    let first = push.start.within_page().max(HEADER_SIZE) - HEADER_SIZE;
    let page = push.start.page_start();
    push.contents.iter().enumerate().map(move |(index, byte)| {
        let position = first + index;
        let location = page.plus(
            (position / PAYLOAD_SIZE) as i64 * PAGE
                + (HEADER_SIZE + position % PAYLOAD_SIZE) as i64,
        );
        (location, *byte)
    })
}

struct Session {
    machine: Machine,
    queue: Rc<DiskQueue<Machine>>,
    model: Model,
    popped: Option<Location>,
}

impl Session {
    fn push(&mut self) {
        let contents = contents(&self.machine.dice);
        let before = self.queue.next_push();
        let full = before.within_page() == 0;
        let end = self.queue.push(&contents);
        let start = match full {
            true => before.page_start(),
            false => before,
        };
        if !contents.is_empty() {
            self.model.pushes.push(Pushed {
                start,
                end,
                contents,
            });
        }
    }

    fn commit(&mut self) {
        let popped = self.popped;
        let end = self.queue.next_push();
        let commit = self.queue.commit();
        let acknowledged = self.model.acknowledged.clone();
        self.machine.wait_later(Box::pin(async move {
            commit.await.expect("commits succeed");
            let mut progress = acknowledged.borrow_mut();
            progress.committed = progress.committed.max(Some(end));
            progress.popped = progress.popped.max(popped);
        }));
    }

    fn pop(&mut self) {
        let boundary = self
            .model
            .pushes
            .iter()
            .map(|push| push.end)
            .nth(self.machine.dice.below(self.model.pushes.len() as u64 + 1) as usize);
        if let Some(boundary) = boundary.filter(|end| *end > self.model.requested_pop) {
            self.queue.pop(boundary);
            self.model.requested_pop = boundary;
            self.popped = Some(boundary);
        }
    }

    fn read(&self) {
        let acknowledged = self
            .model
            .acknowledged
            .borrow()
            .committed
            .unwrap_or(Location::START);
        let readable: Vec<_> = self
            .model
            .pushes
            .iter()
            .filter(|push| push.start >= self.model.requested_pop && push.end <= acknowledged)
            .collect();
        if !readable.is_empty() {
            let pick = |limit: usize| self.machine.dice.below(limit as u64) as usize;
            let first = pick(readable.len());
            let last = first + pick(readable.len() - first);
            let extent = Extent {
                start: readable[first].start,
                end: readable[last].end,
            };
            let excerpt = self
                .machine
                .wait_for(Box::pin(
                    self.queue.clone().read(extent, Verification::Full),
                ))
                .expect("committed data is readable");
            let read: Vec<u8> = excerpt.slices().flatten().copied().collect();
            assert_eq!(read.len(), excerpt.length());
            assert_eq!(read, self.model.bytes_between(extent.start, extent.end));
        }
    }
}

fn exercise(seed: u64, checksum: Checksum) {
    let dice = Dice::seeded(seed);
    let mut machine = Machine::new(dice.clone());
    let mut model = Model::new();
    for _ in 0..8 {
        if model.lifetime == Lifetime::NeverOpened && machine.file_names().len() == 1 {
            let refused = recover(&machine, &open(&machine, checksum));
            assert_eq!(refused.err(), Some(Fault::MISSING));
            machine = Machine::new(dice.clone());
        }
        let queue = open(&machine, checksum);
        let opening = queue.clone();
        machine.wait_later(Box::pin(async move {
            let _outcome = opening.initialize(Location::START).await;
        }));
        if dice.one_in(6) {
            (0..dice.below(12)).for_each(|_| {
                machine.step();
            });
            machine = machine.crash();
            continue;
        }
        machine.settle();
        let Recovered { start, contents } =
            recover(&machine, &queue).expect("an established queue opens");
        model.lifetime = Lifetime::Opened;
        model.check_recovery(start, &contents);
        let mut session = Session {
            popped: None,
            machine: machine.clone(),
            queue,
            model,
        };
        session.commit();
        for _ in 0..dice.below(60) {
            match dice.below(10) {
                0..4 => session.push(),
                4..6 => session.commit(),
                6 => session.pop(),
                7 => session.read(),
                _ => {
                    machine.step();
                }
            }
        }
        if dice.one_in(3) {
            session.queue.close(Disposal::Keep);
            machine.settle();
        }
        assert!(machine.errors().is_empty(), "{:?}", machine.errors());
        model = session.model;
        machine = machine.crash();
    }
}

#[test]
fn committed_data_survives_crashes() {
    for_each_seed(1..=400, |seed| exercise(seed, Checksum::Xxh3));
}

#[test]
fn older_page_formats_survive_crashes() {
    for_each_seed(1..=60, |seed| exercise(seed, Checksum::Crc32c));
    for_each_seed(1..=60, |seed| exercise(seed, Checksum::Lookup3));
}

#[test]
fn a_queue_popped_to_its_end_survives_losing_the_next_page() {
    exercise(29300, Checksum::Xxh3);
    exercise(8731, Checksum::Lookup3);
}

#[test]
fn a_file_that_lost_its_last_extension_ends_the_log() {
    exercise(34892, Checksum::Xxh3);
    exercise(74922, Checksum::Crc32c);
}

#[test]
fn a_disposed_queue_leaves_no_files() {
    let machine = Machine::new(Dice::seeded(5));
    let queue = open(&machine, Checksum::Xxh3);
    recover(&machine, &queue).expect("a new queue opens");
    queue.push(b"contents");
    machine
        .wait_for(Box::pin(queue.commit()))
        .expect("the commit succeeds");
    queue.close(Disposal::Delete);
    machine.settle();
    assert_eq!(machine.file_names(), Vec::<String>::new());
}

#[test]
fn a_failed_assertion_in_a_commit_fails_the_queue() {
    let machine = Machine::new(Dice::seeded(5));
    let queue = open(&machine, Checksum::Xxh3);
    recover(&machine, &queue).expect("a new queue opens");
    machine.turn(Disk::Broken);
    queue.push(b"contents");
    let first = queue.commit();
    queue.push(b"more contents");
    let second = queue.commit();
    machine.settle();
    assert_eq!(first.outcome(), Some(Err(Fault::INTERNAL)));
    assert_eq!(second.outcome(), Some(Err(Fault::INTERNAL)));
    assert!(matches!(
        queue.health().outcome(),
        Some(Ok(Health::Failed(Fault::INTERNAL)))
    ));
}
