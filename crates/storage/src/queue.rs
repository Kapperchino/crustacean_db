use std::{cell::RefCell, rc::Rc};

use futures::future::try_join;

use crate::{
    checksum::Checksum,
    excerpt::{Excerpt, Extent, Pages, Verification},
    halves::{Place, Side, first_location},
    host::Volume,
    location::Location,
    log::Log,
    page::{HEADER_SIZE, PAGE_SIZE, PAYLOAD_SIZE, Page},
    ring::{Disposal, Health, Paths, Ring, Tuning},
};
use crustacean_runtime::{
    activity::Activity,
    event::{Event, Severity},
    fault::Fault,
    host::{Operation, Setting},
    promise::Promised,
};

const ALARMING_BACKLOG: usize = 8000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recovery {
    Underway,
    Complete,
}

enum Stage {
    Unread,
    Recovering {
        page: Option<Rc<Page>>,
        offset: usize,
    },
    Recovered,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Pops {
    Committed,
    Pending,
}

enum Progress {
    Filled,
    Starved,
    Ended,
}

enum Arrival {
    Expected,
    Displaced,
    PastTheEnd,
}

struct Sealed {
    pages: Vec<Page>,
    popped_pages: i64,
}

struct Ledger {
    stage: Stage,
    backlog: Vec<Page>,
    next_page: Location,
    next_read: Location,
    popped: Location,
    committed_pop: Location,
    pops: Pops,
    requested_pop: Location,
    acknowledged: Location,
    backlog_alarm: Severity,
}

impl Ledger {
    fn end(&self) -> Location {
        self.backlog.last().map_or(self.next_page, Page::end)
    }

    fn overhead(&self) -> usize {
        match (self.backlog.last(), self.pops) {
            (Some(page), _) => page.room(),
            (None, Pops::Pending) => PAYLOAD_SIZE,
            (None, Pops::Committed) => 0,
        }
    }

    fn pop_acknowledged(&mut self) {
        self.pop(self.requested_pop.min(self.acknowledged));
    }

    fn pop(&mut self, to: Location) {
        if to > self.popped {
            self.popped = to;
            self.pops = Pops::Pending;
        }
    }

    fn add_page(&mut self, checksum: Checksum) {
        self.backlog.iter_mut().next_back().map(Page::seal);
        self.backlog
            .push(Page::empty(checksum, self.next_page, self.popped));
        self.next_page = self.next_page.next_page();
    }

    fn load(&mut self, loaded: Rc<Page>) {
        self.committed_pop = loaded.popped();
        match &mut self.stage {
            Stage::Recovering { page, .. } => *page = Some(loaded),
            Stage::Unread | Stage::Recovered => panic!("the queue is not being recovered"),
        }
    }

    fn drain(&mut self, output: &mut Vec<u8>, wanted: usize) -> Progress {
        let Self {
            stage, next_read, ..
        } = self;
        match stage {
            Stage::Recovering {
                page: buffered,
                offset,
            } => match buffered.take() {
                None => Progress::Starved,
                Some(page) => {
                    let available = page.payload().get(*offset..).unwrap_or_default();
                    let taken = available.len().min(wanted - output.len());
                    output.extend_from_slice(&available[..taken]);
                    *offset += taken;
                    *next_read = next_read.plus(taken as i64);
                    match output.len() == wanted {
                        true => {
                            *buffered = Some(page);
                            Progress::Filled
                        }
                        false => {
                            *next_read = next_read.plus((PAGE_SIZE - *offset) as i64);
                            *offset = 0;
                            Progress::Starved
                        }
                    }
                }
            },
            Stage::Unread | Stage::Recovered => panic!("the queue is not being recovered"),
        }
    }
}

pub struct DiskQueue<H: Volume> {
    host: H,
    ring: Rc<Ring<H>>,
    checksum: Checksum,
    activity: Activity,
    ledger: RefCell<Ledger>,
}

impl<H: Volume> DiskQueue<H> {
    pub fn new(host: H, paths: Paths, checksum: Checksum, tuning: Tuning) -> Rc<Self> {
        Rc::new(Self {
            ring: Ring::new(host.clone(), paths, tuning),
            host,
            checksum,
            activity: Activity::default(),
            ledger: RefCell::new(Ledger {
                stage: Stage::Unread,
                backlog: Vec::new(),
                next_page: Location::START,
                next_read: Location::UNKNOWN,
                popped: Location::START,
                committed_pop: Location::START,
                pops: Pops::Committed,
                requested_pop: Location::START,
                acknowledged: Location::START,
                backlog_alarm: Severity::Alarm,
            }),
        })
    }

    pub fn health(&self) -> Promised<Health> {
        self.ring.health()
    }

    pub fn stopped(&self) -> Promised<()> {
        self.ring.stopped()
    }

    pub fn stored(&self) -> i64 {
        self.ring.stored()
    }

    pub fn next_read(&self) -> Location {
        self.ledger.borrow().next_read
    }

    pub fn next_push(&self) -> Location {
        self.ledger.borrow().end()
    }

    pub fn commit_overhead(&self) -> usize {
        let ledger = self.ledger.borrow();
        let deferred = match ledger.requested_pop > ledger.acknowledged {
            true => PAYLOAD_SIZE,
            false => 0,
        };
        ledger.overhead() + deferred
    }

    pub fn push(&self, contents: &[u8]) -> Location {
        let mut ledger = self.ledger.borrow_mut();
        assert!(
            matches!(ledger.stage, Stage::Recovered),
            "the queue accepts pushes once recovered"
        );
        let mut rest = contents;
        while !rest.is_empty() {
            if ledger.overhead() == 0 || ledger.backlog.is_empty() {
                self.add_page(&mut ledger);
            }
            rest = ledger
                .backlog
                .last_mut()
                .expect("a page with room was added")
                .append(rest);
        }
        ledger.end()
    }

    pub fn pop(&self, to: Location) {
        let mut ledger = self.ledger.borrow_mut();
        ledger.requested_pop = ledger.requested_pop.max(to);
        ledger.pop_acknowledged();
    }

    pub fn commit(self: &Rc<Self>) -> Promised<()> {
        self.ledger.borrow_mut().pop_acknowledged();
        let commit = self.commit_backlog();
        let deferred = {
            let ledger = self.ledger.borrow();
            Some(ledger.requested_pop).filter(|requested| *requested > ledger.acknowledged)
        };
        match deferred {
            None => commit,
            Some(requested) => {
                assert!(requested <= self.next_push(), "only pushed data is popped");
                self.ring.stall();
                self.ledger.borrow_mut().pop(requested);
                let finish = try_join(commit, self.commit_backlog());
                Promised::launch(&self.host, async move { finish.await.map(|_| ()) })
            }
        }
    }

    pub async fn initialize(self: Rc<Self>, recover_at: Location) -> Result<Recovery, Fault> {
        self.start_recovery(recover_at).await
    }

    pub async fn read_next(self: Rc<Self>, wanted: usize) -> Result<Vec<u8>, Fault> {
        let mut output = Vec::with_capacity(wanted);
        let mut progress = match self.start_recovery(Location::START).await? {
            Recovery::Complete => Progress::Filled,
            Recovery::Underway => self.drain(&mut output, wanted),
        };
        while let Progress::Starved = progress {
            progress = match self.accept_page().await? {
                Recovery::Complete => Progress::Ended,
                Recovery::Underway => self.drain(&mut output, wanted),
            };
        }
        match progress {
            Progress::Ended => self.finish_recovery().await?,
            Progress::Filled | Progress::Starved => {}
        }
        Ok(output)
    }

    pub async fn read(
        self: Rc<Self>,
        extent: Extent,
        verification: Verification,
    ) -> Result<Excerpt, Fault> {
        let _presence = self.activity.enter();
        let pages = self.read_pages(&extent).await?;
        Excerpt::new(pages, extent, verification)
    }

    pub fn close(self: &Rc<Self>, disposal: Disposal) {
        let (closing, closed) = match disposal {
            Disposal::Keep => (c"DQClose", c"DQCloseDone"),
            Disposal::Delete => (c"DQDestroy", c"DQDestroyDone"),
        };
        {
            let ledger = self.ledger.borrow();
            let event = Event::info(closing)
                .detail(c"LastPoppedSeq", ledger.committed_pop)
                .detail(c"PoppedSeq", ledger.popped)
                .detail(c"NextPageSeq", ledger.next_page);
            self.report(match disposal {
                Disposal::Keep => event.detail(c"PoppedCommitted", self.ring.durably_popped()),
                Disposal::Delete => event,
            });
        }
        let queue = self.clone();
        self.host.spawn(Box::pin(async move {
            let _outcome = queue.activity.idle().await;
            queue.report(Event::info(closed));
            queue.ring.shut_down(disposal);
        }));
    }

    fn report(&self, event: Event) {
        self.host
            .report(event.detail(c"File0Name", self.ring.older_name()));
    }

    fn drain(&self, output: &mut Vec<u8>, wanted: usize) -> Progress {
        self.ledger.borrow_mut().drain(output, wanted)
    }

    fn add_page(&self, ledger: &mut Ledger) {
        ledger.add_page(self.checksum);
        if ledger.backlog.len() == ALARMING_BACKLOG {
            self.report(
                Event::info(c"DiskQueueHighPageCount")
                    .detail(c"PushedPages", ledger.backlog.len())
                    .detail(c"NextPageSeq", ledger.next_page),
            );
        }
    }

    fn commit_backlog(self: &Rc<Self>) -> Promised<()> {
        let end = self.next_push();
        let commit = match self.seal_backlog() {
            Some(sealed) => self.ring.commit(sealed.pages, sealed.popped_pages),
            None => self.ring.last_commit(),
        };
        let queue = self.clone();
        Promised::launch(&self.host, async move {
            commit.await?;
            let mut ledger = queue.ledger.borrow_mut();
            ledger.acknowledged = ledger.acknowledged.max(end);
            Ok(())
        })
    }

    fn seal_backlog(&self) -> Option<Sealed> {
        let mut ledger = self.ledger.borrow_mut();
        assert!(
            matches!(ledger.stage, Stage::Recovered),
            "the queue commits once recovered"
        );
        if matches!(
            (ledger.backlog.is_empty(), ledger.pops),
            (true, Pops::Pending)
        ) {
            self.add_page(&mut ledger);
        }
        let popped = ledger.popped;
        self.warn_about_backlog(&mut ledger);
        let mut pages = std::mem::take(&mut ledger.backlog);
        pages.last_mut().map(|page| page.seal_popped(popped))?;
        let popped_pages = popped.page_number() - ledger.committed_pop.page_number();
        ledger.pops = Pops::Committed;
        ledger.committed_pop = popped;
        Some(Sealed {
            pages,
            popped_pages,
        })
    }

    fn warn_about_backlog(&self, ledger: &mut Ledger) {
        if ledger.backlog.len() >= ALARMING_BACKLOG {
            self.report(
                Event::new(ledger.backlog_alarm, c"DiskQueueMemoryWarning")
                    .once_per_second()
                    .detail(c"PushedPages", ledger.backlog.len())
                    .detail(c"NextPageSeq", ledger.next_page)
                    .detail(c"Details", format!("{} pages", ledger.backlog.len())),
            );
            ledger.backlog_alarm = match self.host.setting() {
                Setting::Simulated => Severity::Warning,
                Setting::Real => ledger.backlog_alarm,
            };
        }
    }

    async fn start_recovery(&self, recover_at: Location) -> Result<Recovery, Fault> {
        let known = match self.ledger.borrow().stage {
            Stage::Unread => None,
            Stage::Recovering { .. } => Some(Recovery::Underway),
            Stage::Recovered => Some(Recovery::Complete),
        };
        match known {
            Some(recovery) => Ok(recovery),
            None => match self.ring.last_page().await? {
                None => {
                    let mut ledger = self.ledger.borrow_mut();
                    ledger.next_read = Location::START;
                    ledger.stage = Stage::Recovered;
                    Ok(Recovery::Complete)
                }
                Some(last) => self.start_reading(&last, recover_at),
            },
        }
    }

    fn start_reading(&self, last: &Page, recover_at: Location) -> Result<Recovery, Fault> {
        let popped = last.popped();
        let start = recover_at.max(popped);
        let place = self.locate(start, "FirstReadLocation")?;
        let offset = start.within_page().max(HEADER_SIZE) - HEADER_SIZE;
        let next_read = start.page_start().plus((HEADER_SIZE + offset) as i64);
        let retained = self.ring.first_pages().into_iter().flatten().min();
        retained
            .filter(|oldest| popped.page_start() < *oldest)
            .map_or(Ok(()), |oldest| {
                self.report_misplaced(c"DQRecReleasedPageMissing", oldest, popped);
                Err(Fault::IO)
            })?;
        self.ring.start_reading(place);
        self.report(
            Event::info(c"DQRecStart")
                .detail(c"ReadBufPos", offset)
                .detail(c"NextReadLoc", next_read)
                .detail(c"Popped", popped)
                .detail(c"MinRecoverAt", recover_at.in_epoch_zero()),
        );
        let mut ledger = self.ledger.borrow_mut();
        ledger.popped = popped;
        ledger.committed_pop = retained.unwrap_or(popped);
        ledger.next_read = next_read;
        ledger.stage = Stage::Recovering { page: None, offset };
        Ok(Recovery::Underway)
    }

    async fn accept_page(&self) -> Result<Recovery, Fault> {
        let expected = self.next_read().page_start();
        match self.ring.next_page().await? {
            None => {
                self.report(Event::info(c"DQRecEOF").detail(c"NextReadLocation", self.next_read()));
                Ok(Recovery::Complete)
            }
            Some(page) => match self.judge(&page, expected) {
                Arrival::Expected => {
                    self.ledger.borrow_mut().load(page);
                    Ok(Recovery::Underway)
                }
                Arrival::Displaced => {
                    self.report_misplaced(c"DQRecMissingPage", page.sequence(), expected);
                    Err(Fault::violated("no page is missing before a later one"))
                }
                Arrival::PastTheEnd => {
                    self.report(
                        Event::info(c"DQRecInvalidPage")
                            .detail(c"NextReadLocation", self.next_read())
                            .detail(c"HashCheck", i64::from(page.is_intact()))
                            .detail(c"Seq", page.sequence())
                            .detail(c"Expect", expected),
                    );
                    self.ring.truncate_before_last_read_page().await?;
                    Ok(Recovery::Complete)
                }
            },
        }
    }

    fn judge(&self, page: &Page, expected: Location) -> Arrival {
        let [_, newer_file] = self.ring.first_pages();
        match first_location(page) {
            Some(found) if found == expected => Arrival::Expected,
            Some(found) if found > expected && newer_file != Some(found) => Arrival::Displaced,
            Some(_) | None => Arrival::PastTheEnd,
        }
    }

    async fn finish_recovery(&self) -> Result<(), Fault> {
        let durable_pop = self.ledger.borrow().committed_pop;
        let place = self.locate(durable_pop, "lastPoppedSeq")?;
        self.ring
            .set_popped(place, durable_pop.page_start())
            .await?;
        let mut ledger = self.ledger.borrow_mut();
        ledger.next_page = ledger.next_read.page_start();
        ledger.acknowledged = ledger.next_page;
        ledger.stage = Stage::Recovered;
        self.report(
            Event::info(c"DQRecovered")
                .detail(c"LastPoppedSeq", ledger.committed_pop)
                .detail(c"PoppedSeq", ledger.popped)
                .detail(c"NextPageSeq", ledger.next_page),
        );
        Some(())
            .filter(|()| ledger.next_read.within_page() == HEADER_SIZE)
            .ok_or(Fault::IO)
    }

    async fn read_pages(&self, extent: &Extent) -> Result<Pages, Fault> {
        let first = self.locate(extent.start, "")?;
        let last = self.locate(extent.end.plus(-1), "")?;
        let runs = match (first.side, last.side) {
            (Side::Older, Side::Newer) => {
                let rest = Place {
                    side: Side::Newer,
                    page: 0,
                };
                let older = self.ring.read(first, self.ring.older_pages() - first.page);
                let newer = self.ring.read(rest, last.page + 1);
                let (older, newer) = try_join(older, newer).await?;
                vec![older, newer]
            }
            (Side::Older, Side::Older) | (Side::Newer, _) => {
                vec![self.ring.read(first, last.page - first.page + 1).await?]
            }
        };
        self.ring.locate(extent.start).ok_or(Fault::IO)?;
        Pages::covering(extent, runs).ok_or_else(|| {
            self.report_misplaced(c"DQReadUnexpectedPages", extent.start, extent.end);
            Fault::violated("the pages read are those asked for")
        })
    }

    fn report_misplaced(&self, kind: &'static std::ffi::CStr, found: Location, expected: Location) {
        self.report(
            Event::error(kind)
                .detail(c"Seq", found)
                .detail(c"Expect", expected),
        );
    }

    fn locate(&self, location: Location, purpose: &str) -> Result<Place, Fault> {
        let place = self.ring.locate(location);
        let firsts = self.ring.first_pages();
        let [older, newer] =
            firsts.map(|first| first.map_or(u64::MAX, |first| first.0 as u64).to_string());
        let [older_valid, newer_valid] = firsts.map(|first| i64::from(first.is_some()));
        let describe = |event: Event| {
            event
                .detail(c"Page0Valid", older_valid)
                .detail(c"Page0Seq", older.clone())
                .detail(c"Page1Valid", newer_valid)
                .detail(c"Page1Seq", newer.clone())
                .detail(c"Location", location)
                .detail(c"Context", purpose.to_owned())
        };
        if !purpose.is_empty() {
            self.report(describe(Event::info(c"FindPhysicalLocation")));
        }
        match (place, purpose.is_empty()) {
            (Some(Place { side, page }), false) => self.report(
                Event::info(c"FoundPhysicalLocation")
                    .detail(c"PageIndex", side.index())
                    .detail(c"PageLocation", page)
                    .detail(c"SizeofPage", PAGE_SIZE)
                    .detail(
                        c"PageSequence",
                        match side {
                            Side::Older => older.clone(),
                            Side::Newer => newer.clone(),
                        },
                    )
                    .detail(c"Location", location)
                    .detail(c"Context", purpose.to_owned()),
            ),
            (Some(_), true) => {}
            (None, _) => self.report(describe(Event::error(c"DiskQueueLocationError"))),
        }
        place.ok_or_else(|| Fault::violated("the location is in the queue"))
    }
}

impl<H: Volume> Log for DiskQueue<H> {
    fn read_next(self: Rc<Self>, bytes: usize) -> Operation<Vec<u8>> {
        Box::pin(Self::read_next(self, bytes))
    }

    fn next_read(&self) -> Location {
        Self::next_read(self)
    }

    fn push(&self, contents: &[u8]) -> Location {
        Self::push(self, contents)
    }

    fn pop(&self, to: Location) {
        Self::pop(self, to);
    }

    fn commit(self: Rc<Self>) -> Promised<()> {
        Self::commit(&self)
    }

    fn commit_overhead(&self) -> usize {
        Self::commit_overhead(self)
    }
}
