use std::{cell::RefCell, collections::VecDeque, ffi::CStr, rc::Rc};

use futures::future::{OptionFuture, join, join_all, try_join, try_join_all};

use crate::{
    halves::{Half, Halves, Place, Side, continues, first_location},
    host::{File, Mischief, Opening, PageRun, Removal, Volume},
    location::Location,
    page::{PAGE_SIZE, Page},
    syncs::SyncQueue,
};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    activity::Activity,
    assertion::asserting,
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::Operation,
    last_first::{gathered, settled},
    priority::Priority,
    promise::{Promise, Promised},
};

const PAGE: i64 = PAGE_SIZE as i64;
const POPPED_UNOPENED: i64 = -2;
const READ_AHEAD: i64 = 1 << 20;
const MISCHIEVOUS_PAGES: std::ops::Range<i64> = 1..10 << 10;
const MISCHIEVOUS_REPLACEMENT: f64 = 0.3;

#[derive(Clone, Copy, Debug)]
pub struct Tuning {
    pub extension: i64,
    pub shrinkage: i64,
    pub longest_truncate: i64,
    pub hard_limit: i64,
    pub removal_step: i64,
    pub removal_interval: f64,
    pub alarming_size: Option<i64>,
}

impl Tuning {
    fn disturbed_by<H: Volume>(self, host: &H) -> Self {
        let disturb = |mischief: Mischief, normal| match mischief.strikes(host) {
            true => PAGE * host.skewed(MISCHIEVOUS_PAGES),
            false => normal,
        };
        let extension = disturb(Mischief::SmallExtension, self.extension);
        let shrinkage = disturb(Mischief::SmallShrink, self.shrinkage);
        Self {
            extension,
            shrinkage,
            ..self
        }
    }

    fn largest_idle_file(&self, active: i64) -> i64 {
        let volume = Location(active + self.extension + self.shrinkage).page_end();
        Location(volume.0.max(self.hard_limit * 2)).page_end().0
    }
}

#[derive(Clone, Debug)]
pub struct Paths {
    pub stem: String,
    pub extension: String,
}

impl Paths {
    fn numbered(&self, index: usize) -> String {
        format!("{}{}.{}", self.stem, index, self.extension)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Disposal {
    Keep,
    Delete,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Health {
    Failed(Fault),
    Retired,
}

enum Cursor {
    Unopened,
    Reading { next: Place, buffer: VecDeque<Page> },
    Writing { position: i64 },
}

struct Layout<H: Volume> {
    halves: Option<Halves<H>>,
    cursor: Cursor,
    beginning: Location,
}

impl<H: Volume> Layout<H> {
    fn halves(&self) -> &Halves<H> {
        self.halves.as_ref().expect("the queue files are open")
    }

    fn halves_mut(&mut self) -> &mut Halves<H> {
        self.halves.as_mut().expect("the queue files are open")
    }

    fn position(&self) -> i64 {
        match self.cursor {
            Cursor::Writing { position } => position,
            Cursor::Unopened | Cursor::Reading { .. } => panic!("the queue is not writable yet"),
        }
    }
}

enum Room {
    Enough,
    Wrap,
    Extend(i64),
}

enum Shrink {
    Unneeded,
    Truncate(i64),
    Replace { size: i64, elided: i64 },
}

enum Fetch<H: Volume> {
    Buffered,
    Exhausted,
    Read {
        file: H::File,
        offset: i64,
        pages: i64,
    },
}

struct Turns {
    ready: Promised<()>,
    last: Promised<()>,
    pipelining: Pipelining,
}

#[derive(Clone, Copy)]
enum Pipelining {
    AfterFirstCommit,
    Always,
}

struct Turn {
    ready: Promised<()>,
    previous: Promised<()>,
    pushing: Promise<()>,
    committed: Promise<()>,
}

struct Pushed<H: Volume> {
    writes: Vec<Operation<()>>,
    syncs: Vec<Rc<SyncQueue<H>>>,
}

pub struct Ring<H: Volume> {
    host: H,
    paths: Paths,
    tuning: Tuning,
    layout: RefCell<Layout<H>>,
    turns: RefCell<Turns>,
    activity: Activity,
    health: Promise<Health>,
    stopped: Promise<()>,
}

impl<H: Volume> Ring<H> {
    pub fn new(host: H, paths: Paths, tuning: Tuning) -> Rc<Self> {
        let done = Promised::settled(Ok(()));
        Rc::new(Self {
            tuning: tuning.disturbed_by(&host),
            host,
            paths,
            layout: RefCell::new(Layout {
                halves: None,
                cursor: Cursor::Unopened,
                beginning: Location::START,
            }),
            turns: RefCell::new(Turns {
                ready: done.clone(),
                last: done,
                pipelining: Pipelining::AfterFirstCommit,
            }),
            activity: Activity::default(),
            health: Promise::default(),
            stopped: Promise::default(),
        })
    }

    pub fn health(&self) -> Promised<Health> {
        self.health.promised()
    }

    pub fn stopped(&self) -> Promised<()> {
        self.stopped.promised()
    }

    pub fn older_name(&self) -> String {
        self.layout.borrow().halves.as_ref().map_or_else(
            || self.paths.numbered(0),
            |halves| halves.older.name.clone(),
        )
    }

    pub fn stored(&self) -> i64 {
        self.layout
            .borrow()
            .halves
            .as_ref()
            .map_or(0, |halves| halves.older.size + halves.newer.size)
    }

    pub fn durably_popped(&self) -> Location {
        let layout = self.layout.borrow();
        let popped = layout.halves.as_ref().map_or(POPPED_UNOPENED, |halves| {
            halves.older.popped + halves.newer.popped
        });
        layout.beginning.plus(popped)
    }

    pub fn first_pages(&self) -> [Option<Location>; 2] {
        self.layout
            .borrow()
            .halves
            .as_ref()
            .map_or([None, None], |halves| {
                [halves.older.first, halves.newer.first]
            })
    }

    pub fn locate(&self, location: Location) -> Option<Place> {
        self.layout.borrow().halves().locate(location)
    }

    pub fn older_pages(&self) -> i64 {
        self.layout.borrow().halves().older_pages()
    }

    pub fn start_reading(&self, next: Place) {
        self.host.report(
            self.named(
                Event::info(c"RDQSetStart")
                    .detail(c"FileNum", next.side.index())
                    .detail(c"PageNum", next.page),
            ),
        );
        self.layout.borrow_mut().cursor = Cursor::Reading {
            next,
            buffer: VecDeque::new(),
        };
    }

    pub fn last_commit(&self) -> Promised<()> {
        self.turns.borrow().last.clone()
    }

    pub fn stall(&self) {
        let mut turns = self.turns.borrow_mut();
        turns.ready = turns.last.clone();
    }

    pub fn last_page(self: &Rc<Self>) -> Promised<Option<Rc<Page>>> {
        let ring = self.clone();
        Promised::launch(&self.host, async move {
            let _presence = ring.activity.enter();
            ring.noting(c"RDQReadFirstAndLastPagesError", ring.find_last_page())
                .await
        })
    }

    pub fn next_page(self: &Rc<Self>) -> Promised<Option<Rc<Page>>> {
        let ring = self.clone();
        Promised::launch(&self.host, async move {
            let _presence = ring.activity.enter();
            ring.noting(c"RDQReadNextPageError", ring.take_page()).await
        })
    }

    pub fn read(self: &Rc<Self>, place: Place, pages: i64) -> Promised<Rc<Vec<Page>>> {
        let ring = self.clone();
        Promised::launch(&self.host, async move {
            let _presence = ring.activity.enter();
            ring.file(place.side)
                .read(place.offset(), pages as usize)
                .await
                .map(Rc::new)
        })
    }

    pub fn commit(self: &Rc<Self>, pages: Vec<Page>, popped_pages: i64) -> Promised<()> {
        let ring = self.clone();
        Promised::launch(&self.host, async move {
            let turn = ring.take_turn();
            let name = ring.older_name();
            let written = ring.write_and_sync(&turn, PageRun::from(pages), popped_pages);
            let outcome = asserting(written).await;
            if let Err(fault) = outcome {
                ring.host.report(
                    Event::error(c"RDQPushAndCommitError")
                        .because(fault)
                        .detail(c"InitialFilename0", name),
                );
                ring.health.settle(Ok(Health::Failed(fault)));
                turn.pushing.settle(Err(fault));
            }
            turn.committed.settle(outcome);
            outcome
        })
    }

    pub async fn truncate_before_last_read_page(self: &Rc<Self>) -> Result<(), Fault> {
        self.noting(
            c"RDQTruncateBeforeLastReadPageError",
            self.discard_unreadable_pages(),
        )
        .await
    }

    pub async fn set_popped(
        self: &Rc<Self>,
        place: Place,
        location: Location,
    ) -> Result<(), Fault> {
        {
            let mut layout = self.layout.borrow_mut();
            let halves = layout.halves_mut();
            halves.side_mut(place.side).popped = place.offset();
            match place.side {
                Side::Newer => halves.older.popped = halves.older.size,
                Side::Older => halves.newer.popped = 0,
            }
            let popped = halves.older.popped + halves.newer.popped;
            layout.beginning = location.plus(-popped);
        }
        match place.side {
            Side::Newer => self.truncate(Side::Older, 0).await,
            Side::Older => Ok(()),
        }
    }

    pub fn shut_down(self: &Rc<Self>, disposal: Disposal) {
        let ring = self.clone();
        self.host.spawn(Box::pin(async move {
            let closed = asserting(ring.finish(disposal)).await;
            if let Err(fault) = closed {
                let reason = match fault.code {
                    ErrorCode::PLATFORM_ERROR => "could not delete database",
                    _ => "unknown",
                };
                ring.host.report(
                    Event::error(c"DiskQueueShutdownError")
                        .because(fault)
                        .detail(c"Reason", reason.to_owned()),
                );
            }
            ring.stopped.settle(Ok(()));
            ring.health.settle(Ok(Health::Retired));
            let halves = ring.layout.borrow_mut().halves.take();
            drop(halves);
        }));
    }

    async fn finish(&self, disposal: Disposal) -> Result<(), Fault> {
        let _outcome = self.last_commit().await;
        self.activity.idle().await?;
        let [first, second] = [0, 1].map(|index| self.paths.numbered(index));
        match disposal {
            Disposal::Keep => {}
            Disposal::Delete => {
                self.host.report(
                    Event::info(c"DiskQueueShutdownDeleting")
                        .detail(c"File0", first.clone())
                        .detail(c"File1", second.clone()),
                );
                self.host.remove(&first, Removal::Eventual).await?;
                self.host.remove(&second, Removal::Durable).await?;
            }
        }
        self.host.report(
            Event::info(c"DiskQueueShutdownComplete")
                .detail(c"DeleteFiles", i64::from(disposal == Disposal::Delete))
                .detail(c"File0", first),
        );
        Ok(())
    }

    fn named(&self, event: Event) -> Event {
        event.detail(c"File0Name", self.older_name())
    }

    async fn noting<T>(
        &self,
        kind: &'static CStr,
        work: impl Future<Output = Result<T, Fault>>,
    ) -> Result<T, Fault> {
        asserting(work).await.inspect_err(|fault| {
            let severity = match fault.is_missing_file() {
                true => Severity::Info,
                false => Severity::Error,
            };
            self.host
                .report(self.named(Event::new(severity, kind).because(*fault)));
            self.health.settle(Ok(Health::Failed(*fault)));
        })
    }

    async fn open_files(&self) -> Result<[H::File; 2], Fault> {
        let names = [0, 1].map(|index| self.paths.numbered(index));
        let open = |opening| {
            let [first, second] = names.each_ref().map(|name| self.host.open(name, opening));
            (first, second)
        };
        let (first, second) = open(Opening::Existing);
        let files = match join(first, second).await {
            (Ok(first), Ok(second)) => (first, second),
            (Err(first), Err(second)) if first.is_missing_file() && second.is_missing_file() => {
                self.host.report(
                    Event::info(c"DiskQueueCreate")
                        .by(Reporter::Nobody)
                        .detail(c"File0", self.paths.numbered(0)),
                );
                let (first, second) = open(Opening::Creating);
                try_join(first, second).await?
            }
            (Ok(_), Err(second)) => Err(second)?,
            (Err(_), Err(second)) if !second.is_missing_file() => Err(second)?,
            (Err(first), _) => Err(first)?,
        };
        try_join(files.0.sync(), files.1.sync()).await?;
        Ok([files.0, files.1])
    }

    async fn open_halves(&self) -> Result<Halves<H>, Fault> {
        let files = self.open_files().await?;
        let [first, second] = files.each_ref().map(File::size);
        let sizes = try_join(first, second).await?;
        let sizes = [sizes.0, sizes.1].map(|size| Location(size).page_start().0);
        let reads: Vec<_> = files
            .iter()
            .zip(sizes)
            .map(|(file, size)| OptionFuture::from((size > 0).then(|| file.read(0, 1))))
            .collect();
        let firsts = join_all(reads)
            .await
            .into_iter()
            .map(Option::transpose)
            .collect::<Result<Vec<_>, Fault>>()?;
        let [first, second] = std::array::from_fn(|index| Half {
            size: sizes[index],
            first: firsts[index]
                .as_ref()
                .and_then(|pages| pages.first())
                .and_then(first_location),
            ..Half::new(&self.host, files[index].clone(), self.paths.numbered(index))
        });
        Ok(Halves::ordered(first, second))
    }

    async fn find_last_page(self: &Rc<Self>) -> Result<Option<Rc<Page>>, Fault> {
        let halves = self.open_halves().await?;
        let newest = halves.newer.first;
        self.layout.borrow_mut().halves = Some(halves);
        match newest {
            Some(first) => self.search_last_page(first).await.map(Some),
            None => self.start_empty().await.map(|()| None),
        }
    }

    async fn start_empty(self: &Rc<Self>) -> Result<(), Fault> {
        let truncates: Vec<_> = [Side::Older, Side::Newer]
            .into_iter()
            .filter(|side| self.size(*side) > 0)
            .map(|side| self.truncate(side, 0))
            .collect();
        try_join_all(truncates).await?;
        let mut layout = self.layout.borrow_mut();
        let halves = layout.halves_mut();
        halves.older.popped = halves.older.size;
        halves.newer.popped = 0;
        layout.cursor = Cursor::Writing { position: 0 };
        Ok(())
    }

    async fn search_last_page(&self, first: Location) -> Result<Rc<Page>, Fault> {
        let mut valid = 0;
        let mut invalid = self.size(Side::Newer) / PAGE;
        while valid + 1 != invalid {
            let middle = (valid + invalid) / 2;
            let page = self.probe(middle).await?;
            let continued = continues(Some(first), page.as_ref().and_then(first_location));
            self.host.report(
                self.named(
                    Event::info(c"RDQBS")
                        .detail(c"Begin", valid)
                        .detail(c"End", invalid)
                        .detail(c"Middle", middle)
                        .detail(c"Valid", i64::from(continued)),
                ),
            );
            match continued {
                true => valid = middle,
                false => invalid = middle,
            }
        }
        let beyond = self.probe(valid + 1).await?;
        let last = self.probe(valid).await?;
        self.host.report(
            self.named(Event::info(c"RDQEndFound"))
                .detail(c"Pos", valid)
                .detail(c"FileSize", self.size(Side::Newer)),
        );
        let is_continued = |page: &Page| continues(Some(first), first_location(page));
        beyond
            .is_none_or(|page| !is_continued(&page))
            .then_some(last)
            .flatten()
            .filter(is_continued)
            .map(Rc::new)
            .ok_or_else(|| Fault::violated("the last page was found"))
    }

    async fn probe(&self, page: i64) -> Result<Option<Page>, Fault> {
        self.file(Side::Newer)
            .read(page * PAGE, 1)
            .await
            .map(|pages| pages.into_iter().next())
    }

    fn size(&self, side: Side) -> i64 {
        self.layout.borrow().halves().side(side).size
    }

    fn file(&self, side: Side) -> H::File {
        self.layout.borrow().halves().side(side).file.clone()
    }

    async fn take_page(&self) -> Result<Option<Rc<Page>>, Fault> {
        match self.plan_fetch() {
            Fetch::Buffered => {}
            Fetch::Exhausted => {
                let mut layout = self.layout.borrow_mut();
                let position = layout.halves().newer.size;
                layout.cursor = Cursor::Writing { position };
            }
            Fetch::Read {
                file,
                offset,
                pages,
            } => {
                let read = file.read(offset, pages as usize).await?;
                let complete = Some(read)
                    .filter(|read| read.len() as i64 == pages)
                    .ok_or_else(|| Fault::violated("the file holds the pages it should"))?;
                match &mut self.layout.borrow_mut().cursor {
                    Cursor::Reading { buffer, .. } => buffer.extend(complete),
                    Cursor::Unopened | Cursor::Writing { .. } => {
                        panic!("the queue is still being read")
                    }
                }
            }
        }
        Ok(self.pop_buffered())
    }

    fn pop_buffered(&self) -> Option<Rc<Page>> {
        match &mut self.layout.borrow_mut().cursor {
            Cursor::Reading { buffer, .. } => buffer.pop_front().map(Rc::new),
            Cursor::Unopened | Cursor::Writing { .. } => None,
        }
    }

    fn plan_fetch(&self) -> Fetch<H> {
        let mut layout = self.layout.borrow_mut();
        let Layout { halves, cursor, .. } = &mut *layout;
        let halves = halves.as_ref().expect("the queue files are open");
        match cursor {
            Cursor::Reading { next, buffer } if buffer.is_empty() => {
                let start = match (next.offset() >= halves.side(next.side).size, next.side) {
                    (false, _) => Some(*next),
                    (true, Side::Older) => Some(Place {
                        side: Side::Newer,
                        page: 0,
                    }),
                    (true, Side::Newer) => None,
                };
                start.map_or(Fetch::Exhausted, |start| {
                    let half = halves.side(start.side);
                    let limit = match Mischief::ShortReads.strikes(&self.host) {
                        true => self.host.between(1..4),
                        false => READ_AHEAD / PAGE,
                    };
                    let pages = (half.size / PAGE - start.page).min(limit);
                    *next = Place {
                        page: start.page + pages,
                        ..start
                    };
                    Fetch::Read {
                        file: half.file.clone(),
                        offset: start.offset(),
                        pages,
                    }
                })
            }
            Cursor::Reading { .. } => Fetch::Buffered,
            Cursor::Unopened | Cursor::Writing { .. } => panic!("the queue is not being read"),
        }
    }

    fn truncate(self: &Rc<Self>, side: Side, position: i64) -> Promised<()> {
        let ring = self.clone();
        Promised::launch(&self.host, async move {
            let _presence = ring.activity.enter();
            ring.host.report(
                ring.named(
                    Event::info(c"DQTruncateFile")
                        .detail(c"File", side.index())
                        .detail(c"Pos", position),
                ),
            );
            let (length, syncs) = {
                let mut layout = ring.layout.borrow_mut();
                let half = layout.halves_mut().side_mut(side);
                half.first = half.first.filter(|_| position > 0);
                (half.size - position, half.syncs.clone())
            };
            ring.file(side).zero(position, length).await?;
            syncs.request().await
        })
    }

    async fn discard_unreadable_pages(self: &Rc<Self>) -> Result<(), Fault> {
        let bad = {
            let mut layout = self.layout.borrow_mut();
            let bad = match &layout.cursor {
                Cursor::Reading { next, buffer } => Place {
                    page: next.page - buffer.len() as i64 - 1,
                    ..*next
                },
                Cursor::Unopened | Cursor::Writing { .. } => panic!("the queue is not being read"),
            };
            layout.cursor = Cursor::Writing {
                position: bad.offset(),
            };
            bad
        };
        let whole = match bad.side {
            Side::Older => Some(Side::Newer),
            Side::Newer => None,
        };
        let truncates: Vec<_> = std::iter::once((bad.side, bad.offset()))
            .chain(whole.map(|side| (side, 0)))
            .map(|(side, position)| self.truncate(side, position))
            .collect();
        gathered(truncates).await?;
        match bad.side {
            Side::Newer => {}
            Side::Older => {
                let mut layout = self.layout.borrow_mut();
                let halves = layout.halves_mut();
                halves.swap();
                halves.older.popped = halves.older.size;
            }
        }
        Ok(())
    }

    fn take_turn(&self) -> Turn {
        let (pushing, committed) = (Promise::default(), Promise::default());
        let mut turns = self.turns.borrow_mut();
        let ready = match turns.pipelining {
            Pipelining::AfterFirstCommit => committed.promised(),
            Pipelining::Always => pushing.promised(),
        };
        turns.pipelining = Pipelining::Always;
        Turn {
            ready: std::mem::replace(&mut turns.ready, ready),
            previous: std::mem::replace(&mut turns.last, committed.promised()),
            pushing,
            committed,
        }
    }

    async fn write_and_sync(
        self: &Rc<Self>,
        turn: &Turn,
        pages: PageRun,
        popped_pages: i64,
    ) -> Result<(), Fault> {
        turn.ready.clone().await?;
        let pushed = self.push(pages).await?;
        turn.pushing.settle(Ok(()));
        settled(pushed.writes)
            .await
            .into_iter()
            .collect::<Result<(), Fault>>()?;
        let syncs: Vec<_> = pushed.syncs.iter().map(|syncs| syncs.request()).collect();
        try_join_all(syncs).await?;
        turn.previous.clone().await?;
        if let Some(breath) = self.host.breathe() {
            breath.await?;
        }
        self.layout
            .borrow_mut()
            .halves_mut()
            .pop(popped_pages * PAGE);
        Ok(())
    }

    async fn push(self: &Rc<Self>, pages: PageRun) -> Result<Pushed<H>, Fault> {
        let mut pushed = Pushed {
            writes: Vec::new(),
            syncs: Vec::new(),
        };
        let room = self.room_for(pages.bytes());
        let rest = match room {
            Room::Enough => pages,
            Room::Wrap => self.wrap(pages, &mut pushed).await?,
            Room::Extend(size) => {
                self.extend(size, &mut pushed);
                pages
            }
        };
        self.write(rest, &mut pushed);
        Ok(pushed)
    }

    fn room_for(&self, bytes: i64) -> Room {
        let layout = self.layout.borrow();
        let Halves { older, newer } = layout.halves();
        let shortage = layout.position() + bytes - newer.size;
        match (shortage > 0, older.is_drained()) {
            (false, _) => Room::Enough,
            (true, true) => Room::Wrap,
            (true, false) => Room::Extend(
                newer.size
                    + self
                        .tuning
                        .extension
                        .max(shortage)
                        .min(older.size + newer.size + shortage),
            ),
        }
    }

    fn write(&self, pages: PageRun, pushed: &mut Pushed<H>) {
        let position = {
            let mut layout = self.layout.borrow_mut();
            let position = layout.position();
            let end = position + pages.bytes();
            let newer = &mut layout.halves_mut().newer;
            newer.first = match position {
                0 => pages.as_slice().first().map(Page::sequence),
                _ => newer.first,
            };
            newer.size = newer.size.max(end);
            pushed.syncs.push(newer.syncs.clone());
            layout.cursor = Cursor::Writing { position: end };
            position
        };
        pushed
            .writes
            .push(self.file(Side::Newer).write(position, pages));
    }

    fn resize(&self, size: i64, pushed: &mut Pushed<H>) {
        self.layout.borrow_mut().halves_mut().newer.size = size;
        pushed.writes.push(self.file(Side::Newer).truncate(size));
    }

    fn extend(&self, size: i64, pushed: &mut Pushed<H>) {
        self.resize(size, pushed);
        if self.tuning.alarming_size.is_some_and(|limit| size > limit) {
            self.host.report(
                Event::new(Severity::Alarm, c"DiskQueueFileTooLarge")
                    .once_per_second()
                    .detail(c"Filename", self.paths.numbered(1))
                    .detail(c"Size", size),
            );
        }
    }

    async fn wrap(&self, pages: PageRun, pushed: &mut Pushed<H>) -> Result<PageRun, Fault> {
        let (filler, rest) = {
            let layout = self.layout.borrow();
            let remaining = layout.halves().newer.size - layout.position();
            pages.split_at((remaining / PAGE) as usize)
        };
        if filler.bytes() > 0 {
            self.write(filler, pushed);
        }
        let shrink = {
            let mut layout = self.layout.borrow_mut();
            let retired = layout.halves().older.size;
            layout.beginning = layout.beginning.plus(retired);
            layout.halves_mut().swap();
            layout.halves_mut().newer.popped = 0;
            layout.halves_mut().newer.first = rest.as_slice().first().map(Page::sequence);
            layout.cursor = Cursor::Writing { position: 0 };
            self.plan_shrink(layout.halves())
        };
        match shrink {
            Shrink::Unneeded => {}
            Shrink::Truncate(size) => {
                self.report_resize(c"DiskQueueTruncate", c"NewFileSize", size);
                self.resize(size, pushed);
            }
            Shrink::Replace { size, elided } => {
                self.report_resize(c"DiskQueueReplaceFile", c"ElidedTruncateSize", elided);
                let file = self.replace_newer_file().await?;
                self.layout
                    .borrow_mut()
                    .halves_mut()
                    .newer
                    .replace_file(&self.host, file);
                self.resize(size, pushed);
            }
        }
        Ok(rest)
    }

    fn report_resize(&self, kind: &'static CStr, measure: &'static CStr, size: i64) {
        let layout = self.layout.borrow();
        let newer = &layout.halves().newer;
        self.host.report(
            Event::info(kind)
                .detail(c"Filename", newer.name.clone())
                .detail(c"OldFileSize", newer.size)
                .detail(measure, size),
        );
    }

    fn plan_shrink(&self, halves: &Halves<H>) -> Shrink {
        let Halves { older, newer } = halves;
        let desired = self.tuning.largest_idle_file(older.size - older.popped);
        let frivolous = Mischief::FrivolousTruncate.strikes(&self.host);
        let excess = Location((newer.size - desired).max(self.tuning.shrinkage))
            .page_start()
            .0;
        let shrunk = (newer.size - excess).max(0).max(self.tuning.extension);
        let replace = Shrink::Replace {
            size: self.tuning.extension,
            elided: excess,
        };
        match (
            newer.size > desired || frivolous,
            excess > self.tuning.longest_truncate,
        ) {
            (false, _) => Shrink::Unneeded,
            (true, true) => replace,
            (true, false) if frivolous && self.host.uniform() < MISCHIEVOUS_REPLACEMENT => replace,
            (true, false) => Shrink::Truncate(shrunk),
        }
    }

    async fn replace_newer_file(&self) -> Result<H::File, Fault> {
        let (old, name) = {
            let layout = self.layout.borrow();
            let newer = &layout.halves().newer;
            (newer.file.clone(), newer.name.clone())
        };
        self.host.spawn(Box::pin(dismantle(
            self.host.clone(),
            old,
            name.clone(),
            self.tuning,
        )));
        let replacement = self.host.open(&name, Opening::Replacing).await?;
        replacement.sync().await?;
        Ok(replacement)
    }
}

async fn dismantle<H: Volume>(host: H, file: H::File, name: String, tuning: Tuning) {
    let _outcome = truncate_gradually(&host, file, name, tuning).await;
}

async fn truncate_gradually<H: Volume>(
    host: &H,
    file: H::File,
    name: String,
    tuning: Tuning,
) -> Result<(), Fault> {
    let mut remaining = file.size().await?;
    while remaining > 0 {
        file.truncate(remaining).await?;
        file.sync().await?;
        host.pause(tuning.removal_interval, Priority::DEFAULT_DELAY)
            .await?;
        remaining -= tuning.removal_step;
    }
    host.report(
        Event::info(c"DiskQueueReplaceTruncateEnded")
            .by(Reporter::Nobody)
            .detail(c"Filename", name),
    );
    Ok(())
}
