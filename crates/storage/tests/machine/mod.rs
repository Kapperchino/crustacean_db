use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    ops::{Range, RangeInclusive},
    rc::Rc,
    sync::Mutex,
    thread,
};

use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
    promise::Promise,
    tasks::TaskId,
};
use crustacean_storage::{
    checksum::Checksum,
    host::{File, Opening, PageRun, Removal, Volume},
    location::Location,
    page::{PAGE_SIZE, Page},
};
use futures::future::LocalBoxFuture;

const WORKERS: usize = 4;
const LONGEST_STEP: u64 = 2000;
const PRIORITY: Priority = Priority::DEFAULT_DELAY;

pub fn for_each_seed(seeds: RangeInclusive<u64>, check: impl Fn(u64) + Sync) {
    let remaining = Mutex::new(seeds);
    let claim = || remaining.lock().expect("claims never panic").next();
    let work = || std::iter::from_fn(claim).for_each(&check);
    thread::scope(|scope| {
        (0..WORKERS).for_each(|_| {
            scope.spawn(work);
        });
    });
}

#[derive(Clone)]
pub struct Dice(Rc<Cell<u64>>);

impl Dice {
    pub fn seeded(seed: u64) -> Self {
        Self(Rc::new(Cell::new(
            seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1,
        )))
    }

    pub fn roll(&self) -> u64 {
        let mut state = self.0.get();
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        self.0.set(state);
        state.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    pub fn below(&self, limit: u64) -> u64 {
        (self.roll() >> 16) % limit
    }

    pub fn one_in(&self, odds: u64) -> bool {
        self.below(odds) == 0
    }
}

#[derive(Clone)]
enum Change {
    Write { page: usize, contents: Box<Page> },
    Resize { pages: usize },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Flight {
    Airborne,
    Landed,
    Durable,
}

#[derive(Clone)]
struct Pending {
    change: Change,
    ticket: u64,
    flight: Flight,
}

fn apply(pages: &mut Vec<Page>, change: Change) {
    match change {
        Change::Write { page, contents } => {
            let length = pages.len().max(page + 1);
            pages.resize(length, blank());
            pages[page] = *contents;
        }
        Change::Resize { pages: length } => pages.resize(length, blank()),
    }
}

fn blank() -> Page {
    Page::zeroed()
}

fn torn() -> Page {
    let mut page = Page::empty(Checksum::Xxh3, Location(7), Location(3));
    page.append(b"half of a write");
    page
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Naming {
    Unnamed,
    Named,
}

struct Contents {
    naming: Naming,
    current: Vec<Page>,
    settled: Vec<Page>,
    changes: Vec<Pending>,
}

type Finish = Box<dyn FnOnce(&Machine)>;

#[derive(Clone, Copy, PartialEq)]
pub enum Disk {
    Working,
    Broken,
    Full,
    Unsyncable,
    Deceitful,
    Stalled { seconds: f64 },
}

struct Alarm {
    due: f64,
    finish: Finish,
}

struct State {
    now: f64,
    alarms: Vec<Alarm>,
    files: BTreeMap<String, Rc<RefCell<Contents>>>,
    waiting: Vec<Finish>,
    tasks: Vec<TaskId>,
    tickets: u64,
    errors: Vec<Event>,
    disk: Disk,
}

#[derive(Clone)]
pub struct Machine {
    pub dice: Dice,
    state: Rc<RefCell<State>>,
}

impl Machine {
    pub fn new(dice: Dice) -> Self {
        Self {
            dice,
            state: Rc::new(RefCell::new(State {
                now: 0.0,
                alarms: Vec::new(),
                files: BTreeMap::new(),
                waiting: Vec::new(),
                tasks: Vec::new(),
                tickets: 0,
                errors: Vec::new(),
                disk: Disk::Working,
            })),
        }
    }

    fn advance(&self) {
        let elapsed = self.dice.below(LONGEST_STEP) as f64 * 1e-6;
        let mut state = self.state.borrow_mut();
        let next = state.alarms.iter().map(|alarm| alarm.due).reduce(f64::min);
        state.now = match (state.waiting.is_empty(), next) {
            (true, Some(due)) => due.max(state.now),
            _ => state.now + elapsed,
        };
        let now = state.now;
        let due: Vec<_> = state
            .alarms
            .extract_if(.., |alarm| alarm.due <= now)
            .map(|alarm| alarm.finish)
            .collect();
        state.waiting.extend(due);
    }

    pub fn step(&self) -> bool {
        self.advance();
        let finish = {
            let mut state = self.state.borrow_mut();
            let count = state.waiting.len() as u64;
            (count > 0).then(|| state.waiting.swap_remove(self.dice.below(count) as usize))
        };
        let progressed = finish.is_some();
        finish.into_iter().for_each(|finish| finish(self));
        progressed
    }

    pub fn settle(&self) {
        while self.step() {}
    }

    pub fn wait_for<T: 'static>(&self, work: LocalBoxFuture<'static, T>) -> T {
        let result = Rc::new(RefCell::new(None));
        let slot = result.clone();
        self.spawn(Box::pin(async move {
            let value = work.await;
            *slot.borrow_mut() = Some(value);
        }));
        while result.borrow().is_none() {
            assert!(self.step(), "the work is stuck");
        }
        result.take().expect("the work finished")
    }

    pub fn wait_later(&self, work: LocalBoxFuture<'static, ()>) {
        self.spawn(work);
    }

    pub fn turn(&self, disk: Disk) {
        self.state.borrow_mut().disk = disk;
    }

    fn disk(&self) -> Disk {
        self.state.borrow().disk
    }

    pub fn errors(&self) -> Vec<Event> {
        self.state.borrow().errors.clone()
    }

    pub fn file_names(&self) -> Vec<String> {
        self.state.borrow().files.keys().cloned().collect()
    }

    pub fn crash(&self) -> Self {
        let (tasks, files) = {
            let mut state = self.state.borrow_mut();
            state.waiting.clear();
            state.alarms.clear();
            (
                std::mem::take(&mut state.tasks),
                std::mem::take(&mut state.files),
            )
        };
        tasks.into_iter().for_each(TaskId::cancel);
        let survivor = Self::new(self.dice.clone());
        survivor.state.borrow_mut().files = files
            .into_iter()
            .map(|(name, contents)| {
                let surviving = self.surviving(&contents.borrow());
                (name, Rc::new(RefCell::new(surviving)))
            })
            .collect();
        survivor
    }

    fn surviving(&self, contents: &Contents) -> Contents {
        let mut pages = contents.settled.clone();
        contents.changes.iter().for_each(|pending| {
            let luck = match pending.flight {
                Flight::Durable => 3,
                Flight::Airborne | Flight::Landed => self.dice.below(4),
            };
            match (luck, &pending.change) {
                (0, _) | (1, Change::Resize { .. }) => {}
                (1, Change::Write { page, .. }) => apply(
                    &mut pages,
                    Change::Write {
                        page: *page,
                        contents: Box::new(torn()),
                    },
                ),
                (_, change) => apply(&mut pages, change.clone()),
            }
        });
        Contents {
            naming: Naming::Named,
            current: pages.clone(),
            settled: pages,
            changes: Vec::new(),
        }
    }

    fn ticket(&self) -> u64 {
        let mut state = self.state.borrow_mut();
        state.tickets += 1;
        state.tickets
    }

    fn later<T: Clone + 'static>(
        &self,
        effect: impl FnOnce(&Self) -> Result<T, Fault> + 'static,
    ) -> Operation<T> {
        let promise = Promise::default();
        let promised = promise.promised();
        self.state
            .borrow_mut()
            .waiting
            .push(Box::new(move |machine| {
                let outcome = effect(machine);
                promise.settle(outcome);
            }));
        Box::pin(promised)
    }
}

#[derive(Clone)]
pub struct MemoryFile {
    machine: Machine,
    path: String,
    contents: Rc<RefCell<Contents>>,
}

impl MemoryFile {
    fn change(&self, changes: Vec<Change>) -> Operation<()> {
        let ticket = self.machine.ticket();
        {
            let mut contents = self.contents.borrow_mut();
            changes.into_iter().for_each(|change| {
                apply(&mut contents.current, change.clone());
                contents.changes.push(Pending {
                    change,
                    ticket,
                    flight: Flight::Airborne,
                });
            });
        }
        let contents = self.contents.clone();
        self.machine.later(move |_| {
            contents
                .borrow_mut()
                .changes
                .iter_mut()
                .filter(|pending| pending.ticket == ticket)
                .for_each(|pending| pending.flight = Flight::Landed);
            Ok(())
        })
    }
}

fn page_index(offset: i64) -> usize {
    assert_eq!(offset % PAGE_SIZE as i64, 0);
    offset as usize / PAGE_SIZE
}

impl File for MemoryFile {
    fn size(&self) -> Operation<i64> {
        let contents = self.contents.clone();
        self.machine
            .later(move |_| Ok((contents.borrow().current.len() * PAGE_SIZE) as i64))
    }

    fn read(&self, offset: i64, pages: usize) -> Operation<Vec<Page>> {
        let contents = self.contents.clone();
        self.machine.later(move |_| {
            Ok(contents
                .borrow()
                .current
                .iter()
                .skip(page_index(offset))
                .take(pages)
                .cloned()
                .collect())
        })
    }

    fn write(&self, offset: i64, pages: PageRun) -> Operation<()> {
        let changes = pages
            .as_slice()
            .iter()
            .enumerate()
            .map(|(index, contents)| Change::Write {
                page: page_index(offset) + index,
                contents: Box::new(contents.clone()),
            })
            .collect();
        match self.machine.disk() {
            Disk::Broken => panic!("the disk takes writes"),
            Disk::Full => self.machine.later(|_| Err(Fault::IO)),
            Disk::Working | Disk::Unsyncable | Disk::Deceitful | Disk::Stalled { .. } => {
                self.change(changes)
            }
        }
    }

    fn zero(&self, offset: i64, length: i64) -> Operation<()> {
        self.change(
            (0..page_index(length))
                .map(|index| Change::Write {
                    page: page_index(offset) + index,
                    contents: Box::new(blank()),
                })
                .collect(),
        )
    }

    fn truncate(&self, size: i64) -> Operation<()> {
        self.change(vec![Change::Resize {
            pages: page_index(size),
        }])
    }

    fn sync(&self) -> Operation<()> {
        match self.machine.disk() {
            Disk::Working | Disk::Broken | Disk::Full => self.settle_changes(),
            Disk::Unsyncable => self.machine.later(|_| Err(Fault::IO)),
            Disk::Deceitful if self.is_named() => self.machine.later(|_| Ok(())),
            Disk::Deceitful => self.settle_changes(),
            Disk::Stalled { seconds } => {
                let (stalled, settled) = (self.machine.pause(seconds, PRIORITY), self.clone());
                Box::pin(async move {
                    stalled.await?;
                    settled.settle_changes().await
                })
            }
        }
    }
}

impl MemoryFile {
    fn is_named(&self) -> bool {
        self.contents.borrow().naming == Naming::Named
    }

    fn settle_changes(&self) -> Operation<()> {
        let contents = self.contents.clone();
        let covered: Vec<u64> = contents
            .borrow()
            .changes
            .iter()
            .filter(|pending| pending.flight == Flight::Landed)
            .map(|pending| pending.ticket)
            .collect();
        let (path, installed) = (self.path.clone(), self.contents.clone());
        self.machine.later(move |machine| {
            let mut contents = contents.borrow_mut();
            if contents.naming == Naming::Unnamed {
                machine.state.borrow_mut().files.insert(path, installed);
                contents.naming = Naming::Named;
            }
            contents
                .changes
                .iter_mut()
                .filter(|pending| covered.contains(&pending.ticket))
                .for_each(|pending| pending.flight = Flight::Durable);
            let ready = contents
                .changes
                .iter()
                .take_while(|pending| pending.flight == Flight::Durable)
                .count();
            let settling: Vec<_> = contents.changes.drain(..ready).collect();
            settling
                .into_iter()
                .for_each(|pending| apply(&mut contents.settled, pending.change));
            Ok(())
        })
    }
}

impl Host for Machine {
    fn setting(&self) -> Setting {
        Setting::Simulated
    }

    fn spawn(&self, task: LocalBoxFuture<'static, ()>) {
        let id = TaskId::detach(task);
        self.state.borrow_mut().tasks.push(id);
    }

    fn priority(&self) -> Priority {
        Priority::DEFAULT_DELAY
    }

    fn set_priority(&self, _priority: Priority) {}

    fn pause(&self, seconds: f64, _priority: Priority) -> Operation<()> {
        let promise = Promise::default();
        let promised = promise.promised();
        let mut state = self.state.borrow_mut();
        let due = state.now + seconds;
        state.alarms.push(Alarm {
            due,
            finish: Box::new(move |_| promise.settle(Ok(()))),
        });
        Box::pin(promised)
    }

    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()> {
        self.pause(seconds, priority)
    }

    fn hand_over(&self, priority: Priority) -> Operation<()> {
        self.pause(0.0, priority)
    }

    fn breathe(&self) -> Option<Operation<()>> {
        self.dice
            .one_in(4)
            .then(|| self.pause(0.0, self.priority()))
    }

    fn give_way(&self, _priority: Priority) -> Option<Operation<()>> {
        self.breathe()
    }

    fn now(&self) -> f64 {
        self.state.borrow().now
    }

    fn misbehaves(&self, _site: Site, odds: Odds) -> bool {
        self.dice.one_in(match odds {
            Odds::Chance(chance) if chance < 0.5 => 4,
            Odds::Chance(_) | Odds::Usual => 2,
        })
    }

    fn uniform(&self) -> f64 {
        self.dice.below(1 << 20) as f64 / (1 << 20) as f64
    }

    fn between(&self, range: Range<i64>) -> i64 {
        range.start + self.dice.below((range.end - range.start) as u64) as i64
    }

    fn skewed(&self, range: Range<i64>) -> i64 {
        1 << self.dice.below(u64::from(range.end.ilog2()))
    }

    fn report(&self, event: Event) {
        if event.severity == Severity::Error {
            self.state.borrow_mut().errors.push(event);
        }
    }
}

impl Volume for Machine {
    type File = MemoryFile;

    fn open(&self, path: &str, opening: Opening) -> Operation<MemoryFile> {
        let path = path.to_owned();
        self.later(move |machine| {
            let contents = match opening {
                Opening::Existing => machine
                    .state
                    .borrow()
                    .files
                    .get(&path)
                    .cloned()
                    .ok_or(Fault::MISSING)?,
                Opening::Creating | Opening::Replacing => Rc::new(RefCell::new(Contents {
                    naming: Naming::Unnamed,
                    current: Vec::new(),
                    settled: Vec::new(),
                    changes: Vec::new(),
                })),
            };
            Ok(MemoryFile {
                machine: machine.clone(),
                path,
                contents,
            })
        })
    }

    fn remove(&self, path: &str, _removal: Removal) -> Operation<()> {
        let path = path.to_owned();
        self.later(move |machine| {
            machine.state.borrow_mut().files.remove(&path);
            Ok(())
        })
    }
}
