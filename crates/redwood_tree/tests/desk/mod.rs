use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, HashMap, VecDeque},
    ops::Range,
    panic::Location,
    rc::Rc,
};

use crustacean_core::version::Version;
use crustacean_redwood_tree::{
    decoded::DecodeCache,
    link::{Link, PageId},
    pager::{
        Backlog, Decoding, Domain, Domains, Draft, Keyring, Observation, Page, Pager, Purpose,
        Reading, Retired, Root, Snapshot, Territory,
    },
};
use crustacean_runtime::{
    assertion::{Surroundings, install},
    event::Event,
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
    promise::{Promise, Promised},
    tasks::TaskId,
};
use futures::future::LocalBoxFuture;

use crate::dice::Dice;

const DOMAIN_PREFIX: usize = 1;
const DEFAULT_DOMAIN: Domain = Domain(-1);
const PAGE_OVERHEAD: usize = 40;

thread_local! {
    static VIOLATIONS: RefCell<Vec<String>> = RefCell::default();
}

fn call(work: &mut dyn FnMut()) -> Result<(), Fault> {
    work();
    Ok(())
}

fn note_violation(expectation: &str, _place: &Location<'_>) {
    VIOLATIONS.with_borrow_mut(|violations| violations.push(expectation.to_owned()));
}

fn watch_violations() {
    install(Surroundings {
        catcher: call,
        witness: note_violation,
    });
}

pub fn violations() -> Vec<String> {
    VIOLATIONS.take()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sharing {
    Shared,
    ByPrefix,
}

type Finish = Box<dyn FnOnce()>;

struct Leafed {
    bytes: Box<[u8]>,
    domain: Option<Domain>,
    decoding: RefCell<Kept>,
}

#[derive(Clone, Default)]
enum Kept {
    #[default]
    Unchecked,
    Checked,
    Decoded(Rc<DecodeCache>),
}

#[derive(Clone)]
pub struct Sheet(Rc<Leafed>);

pub struct Scratch(Leafed);

impl Page for Sheet {
    fn bytes(&self) -> &[u8] {
        &self.0.bytes
    }

    fn domain(&self) -> Option<Domain> {
        self.0.domain
    }

    fn decoding(&self) -> Decoding {
        match &*self.0.decoding.borrow() {
            Kept::Unchecked => Decoding::Unchecked,
            Kept::Checked => Decoding::Checked,
            Kept::Decoded(cache) => Decoding::Kept(cache.clone()),
        }
    }

    fn keep_checked(&self) {
        self.0.decoding.replace(Kept::Checked);
    }

    fn keep_decoding(&self, cache: &Rc<DecodeCache>) {
        self.0.decoding.replace(Kept::Decoded(cache.clone()));
    }
}

impl Draft for Scratch {
    fn bytes(&self) -> &[u8] {
        &self.0.bytes
    }

    fn bytes_mut(&mut self) -> &mut [u8] {
        &mut self.0.bytes
    }
}

#[derive(Clone)]
struct Checkpoint {
    root: Root,
    backlog: VecDeque<Retired>,
    freed: Vec<PageId>,
    live: i64,
}

#[derive(Default)]
struct Disk {
    pages: HashMap<PageId, BTreeMap<Version, Sheet>>,
    replaced: HashMap<PageId, Version>,
    roots: BTreeMap<Version, Checkpoint>,
    backlog: VecDeque<Retired>,
    freed: Vec<PageId>,
    live: i64,
    allocated: u32,
    committed: i64,
    oldest: i64,
    waiting: Vec<Finish>,
    faults: Vec<Fault>,
    root_health: Health,
    writing_health: Health,
    reads_until_fault: Option<usize>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Health {
    #[default]
    Sound,
    Broken,
}

#[derive(Clone)]
pub struct Desk {
    pub dice: Rc<Dice>,
    disk: Rc<RefCell<Disk>>,
    block: usize,
    sharing: Sharing,
}

pub struct View {
    desk: Desk,
    version: Version,
}

impl Desk {
    pub fn new(dice: Rc<Dice>, block: usize, sharing: Sharing) -> Self {
        watch_violations();
        Self {
            dice,
            disk: Rc::default(),
            block,
            sharing,
        }
    }

    pub fn step(&self) -> bool {
        let finish = {
            let mut disk = self.disk.borrow_mut();
            let count = disk.waiting.len();
            (count > 0).then(|| disk.waiting.swap_remove(self.dice.below(count)))
        };
        finish.map(|finish| finish()).is_some()
    }

    pub fn wait_for<T: 'static>(&self, work: impl Future<Output = T> + 'static) -> T {
        let result = Rc::new(Cell::new(None));
        let slot = result.clone();
        TaskId::detach(Box::pin(async move {
            slot.set(Some(work.await));
        }));
        let mut finished = result.take();
        while finished.is_none() {
            assert!(self.step(), "the work is stuck");
            finished = result.take();
        }
        finished.expect("the work finished")
    }

    pub fn faults(&self) -> Vec<Fault> {
        self.disk.borrow().faults.clone()
    }

    pub fn allocated(&self) -> u32 {
        self.disk.borrow().allocated
    }

    pub fn lose_root_link(&self) {
        self.disk.borrow_mut().root_health = Health::Broken;
    }

    pub fn refuse_writes(&self) {
        self.disk.borrow_mut().writing_health = Health::Broken;
    }

    pub fn stall_until_fault(&self, reads: usize) {
        self.disk.borrow_mut().reads_until_fault = Some(reads);
    }

    fn arriving(&self, sheet: Sheet) -> Operation<Sheet> {
        let mut disk = self.disk.borrow_mut();
        let left = disk.reads_until_fault;
        disk.reads_until_fault = left.map(|left| left.saturating_sub(1));
        drop(disk);
        match left {
            None => self.later(sheet),
            Some(1) => Box::pin(std::future::ready(Err(Fault::IO))),
            Some(_) => Box::pin(Promised::never()),
        }
    }

    fn accepted(&self) -> Result<(), Fault> {
        match self.disk.borrow().writing_health {
            Health::Sound => Ok(()),
            Health::Broken => Err(Fault::IO),
        }
    }

    pub fn damage(&self, damage: impl Fn(&mut [u8])) {
        let mut disk = self.disk.borrow_mut();
        let sheets = disk.pages.values_mut().flat_map(BTreeMap::values_mut);
        sheets.for_each(|sheet| {
            let mut bytes = sheet.0.bytes.clone();
            damage(&mut bytes);
            *sheet = Sheet(Rc::new(Leafed {
                bytes,
                domain: sheet.0.domain,
                decoding: RefCell::default(),
            }));
        });
    }

    pub fn committed_version(&self) -> i64 {
        self.disk.borrow().committed
    }

    pub fn evict(&self) {
        let disk = self.disk.borrow();
        let sheets = disk.pages.values().flat_map(BTreeMap::values);
        sheets.for_each(|sheet| drop(sheet.0.decoding.take()));
    }

    pub fn crash(&self) {
        let waiting = std::mem::take(&mut self.disk.borrow_mut().waiting);
        drop(waiting);
        self.evict();
        let mut disk = self.disk.borrow_mut();
        let committed = disk.roots.last_key_value();
        if let Some(checkpoint) = committed.map(|(_, checkpoint)| checkpoint.clone()) {
            disk.backlog = checkpoint.backlog;
            disk.freed = checkpoint.freed;
            disk.live = checkpoint.live;
        }
    }

    fn later<T: Clone + 'static>(&self, value: T) -> Operation<T> {
        match self.dice.below(3) {
            0 => Box::pin(std::future::ready(Ok(value))),
            _ => {
                let promise = Promise::default();
                let promised = promise.promised();
                self.disk
                    .borrow_mut()
                    .waiting
                    .push(Box::new(move || promise.settle(Ok(value))));
                Box::pin(promised)
            }
        }
    }

    fn put(&self, id: PageId, version: Version, draft: Scratch) {
        self.disk
            .borrow_mut()
            .pages
            .entry(id)
            .or_default()
            .insert(version, Sheet(Rc::new(draft.0)));
    }

    fn next_id(&self) -> PageId {
        let mut disk = self.disk.borrow_mut();
        disk.live += 1;
        disk.allocated += 1;
        PageId(disk.allocated)
    }
}

impl Host for Desk {
    fn setting(&self) -> Setting {
        Setting::Simulated
    }

    fn spawn(&self, task: LocalBoxFuture<'static, ()>) {
        TaskId::detach(task);
    }

    fn now(&self) -> f64 {
        0.0
    }

    fn priority(&self) -> Priority {
        Priority::DEFAULT_YIELD
    }

    fn set_priority(&self, _priority: Priority) {}

    fn pause(&self, _seconds: f64, _priority: Priority) -> Operation<()> {
        self.later(())
    }

    fn pause_about(&self, _seconds: f64, _priority: Priority) -> Operation<()> {
        self.later(())
    }

    fn hand_over(&self, _priority: Priority) -> Operation<()> {
        self.later(())
    }

    fn give_way(&self, _priority: Priority) -> Option<Operation<()>> {
        self.dice.maybe(()).map(|()| self.later(()))
    }

    fn breathe(&self) -> Option<Operation<()>> {
        None
    }

    fn misbehaves(&self, _site: Site, _odds: Odds) -> bool {
        self.dice.below(4) == 0
    }

    fn uniform(&self) -> f64 {
        self.dice.below(1 << 20) as f64 / f64::from(1 << 20)
    }

    fn between(&self, range: Range<i64>) -> i64 {
        range.start + self.dice.below((range.end - range.start) as usize) as i64
    }

    fn skewed(&self, range: Range<i64>) -> i64 {
        self.between(range)
    }

    fn report(&self, _event: Event) {}
}

impl Keyring for Desk {
    fn domains(&self) -> Domains {
        match self.sharing {
            Sharing::Shared => Domains::Shared,
            Sharing::ByPrefix => Domains::Separate,
        }
    }

    fn default_domain(&self) -> Domain {
        DEFAULT_DOMAIN
    }

    fn territory(&self, key: &[u8]) -> Territory {
        match key {
            [first @ b'a'..=b'c', ..] => Territory {
                domain: Domain(i64::from(*first)),
                prefix: DOMAIN_PREFIX,
            },
            _ => Territory {
                domain: DEFAULT_DOMAIN,
                prefix: 0,
            },
        }
    }
}

impl Backlog for Desk {
    fn pop(&self) -> Operation<Option<Retired>> {
        let retired = {
            let mut disk = self.disk.borrow_mut();
            let committed = Version(disk.committed);
            let is_ready = disk
                .backlog
                .front()
                .is_some_and(|retired| retired.version <= committed);
            is_ready.then(|| disk.backlog.pop_front()).flatten()
        };
        self.later(retired)
    }

    fn push_back(&self, retired: &Retired) -> Result<(), Fault> {
        self.disk.borrow_mut().backlog.push_back(retired.clone());
        Ok(())
    }

    fn push_front(&self, retired: &Retired) -> Result<(), Fault> {
        self.disk.borrow_mut().backlog.push_front(retired.clone());
        Ok(())
    }

    fn flush(&self) -> Operation<()> {
        self.later(())
    }
}

impl Snapshot for View {
    type Page = Sheet;

    fn version(&self) -> Version {
        self.version
    }

    fn root(&self) -> Result<Option<Link>, Fault> {
        let disk = self.desk.disk.borrow();
        let checkpoint = disk.roots.get(&self.version);
        Ok(checkpoint.map(|checkpoint| checkpoint.root.link.clone()))
    }

    fn read(&self, link: &Link, _reading: Reading) -> Operation<Sheet> {
        let sheet = {
            let disk = self.desk.disk.borrow();
            let (_, sheet) = disk.pages[&link.first()]
                .range(..=self.version)
                .next_back()
                .expect("a read page exists");
            sheet.clone()
        };
        assert_eq!(
            sheet.0.bytes.len() + PAGE_OVERHEAD,
            link.blocks() * self.desk.block
        );
        self.desk.arriving(sheet)
    }

    fn preload(&self, link: &Link) -> Result<(), Fault> {
        assert!(self.desk.disk.borrow().pages.contains_key(&link.first()));
        Ok(())
    }
}

impl Pager for Desk {
    type Page = Sheet;
    type Draft = Scratch;
    type Snapshot = View;

    fn recover(&self) -> Operation<()> {
        self.later(())
    }

    fn restore(&self) -> Result<Option<Root>, Fault> {
        let disk = self.disk.borrow();
        let stored = disk.roots.last_key_value();
        stored
            .map(|(_, Checkpoint { root, .. })| match disk.root_health {
                Health::Sound => Root::stored(root.height, root.link.ids().to_vec()),
                Health::Broken => Root::stored(root.height, Vec::new()),
            })
            .transpose()
    }

    fn start_backlog(&self, _page: PageId) -> Result<(), Fault> {
        Ok(())
    }

    fn opened(&self) {}

    fn fail(&self, fault: Fault) {
        self.disk.borrow_mut().faults.push(fault);
    }

    fn observe(&self, _observation: Observation) {}

    fn audit(&self) -> Operation<()> {
        let disk = self.disk.borrow();
        assert!(disk.backlog.is_empty(), "the backlog is finished");
        assert_eq!(disk.live, 2, "only the root and the backlog are left");
        Box::pin(std::future::ready(Ok(())))
    }

    fn block_size(&self) -> usize {
        self.block
    }

    fn usable_size(&self) -> usize {
        self.block - PAGE_OVERHEAD
    }

    fn committed(&self) -> Version {
        Version(self.disk.borrow().committed)
    }

    fn oldest(&self) -> Version {
        Version(self.disk.borrow().oldest)
    }

    fn retain_from(&self, version: Version) -> Result<(), Fault> {
        self.disk.borrow_mut().oldest = version.0;
        Ok(())
    }

    fn snapshot(&self, version: Version) -> Result<View, Fault> {
        Ok(View {
            desk: self.clone(),
            version,
        })
    }

    fn commit(&self, version: Version, root: &Root) -> Operation<()> {
        let mut disk = self.disk.borrow_mut();
        let checkpoint = Checkpoint {
            root: root.clone(),
            backlog: disk.backlog.clone(),
            freed: disk.freed.clone(),
            live: disk.live,
        };
        disk.roots.insert(version, checkpoint);
        disk.replaced.clear();
        disk.committed = version.0;
        drop(disk);
        self.later(())
    }

    fn draft(&self, blocks: usize, _height: u8) -> Scratch {
        Scratch(Leafed {
            bytes: vec![0xdb; blocks * self.block - PAGE_OVERHEAD].into(),
            domain: None,
            decoding: RefCell::default(),
        })
    }

    fn copy(&self, page: &Sheet) -> Scratch {
        Scratch(Leafed {
            bytes: page.0.bytes.clone(),
            domain: page.0.domain,
            decoding: page.0.decoding.clone(),
        })
    }

    fn seal(&self, draft: &mut Scratch, domain: Option<Domain>) -> Operation<()> {
        draft.0.domain = match self.sharing {
            Sharing::Shared => None,
            Sharing::ByPrefix => domain.or(Some(DEFAULT_DOMAIN)),
        };
        self.later(())
    }

    fn allocate(&self) -> Operation<PageId> {
        let id = self.next_id();
        self.later(id)
    }

    fn write(
        &self,
        _purpose: Purpose,
        _height: u8,
        link: &Link,
        _parent: PageId,
        draft: Scratch,
    ) -> Result<(), Fault> {
        self.accepted()
            .inspect(|()| self.put(link.first(), Version(i64::MIN), draft))
    }

    fn replace(
        &self,
        _height: u8,
        id: PageId,
        _parent: PageId,
        draft: Scratch,
        version: Version,
    ) -> Operation<PageId> {
        match self.accepted() {
            Err(fault) => Box::pin(std::future::ready(Err(fault))),
            Ok(()) => {
                self.put(id, version, draft);
                self.disk.borrow_mut().replaced.insert(id, version);
                self.later(id)
            }
        }
    }

    fn free(&self, id: PageId, _version: Version) -> Result<(), Fault> {
        let mut disk = self.disk.borrow_mut();
        assert!(!disk.freed.contains(&id), "{id:?} was freed twice");
        disk.freed.push(id);
        disk.live -= 1;
        Ok(())
    }

    fn detach(&self, id: PageId, version: Version) -> Result<Option<PageId>, Fault> {
        let is_replaced = self.disk.borrow().replaced.get(&id) == Some(&version);
        let detach = || {
            let detached = self.next_id();
            self.free(id, version)?;
            let mut disk = self.disk.borrow_mut();
            let sheet = disk.pages[&id][&version].clone();
            disk.pages
                .entry(detached)
                .or_default()
                .insert(Version(i64::MIN), sheet);
            Ok(detached)
        };
        is_replaced.then(detach).transpose()
    }
}
