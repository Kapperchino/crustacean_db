use std::{
    cell::{Cell, RefCell},
    convert::Infallible,
    rc::Rc,
};

use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::Operation,
    notified::Notified,
    priority::Priority,
    promise::Promise,
};
use futures::{FutureExt, TryFutureExt, future::try_join3};

use crate::{
    cursor::Shared,
    faults::{END_OF_STREAM, OPERATION_OBSOLETE, TIMED_OUT},
    launched::{Launched, either, first},
    ledger::{Excerpt, Ledger, Popped, Removal, Routed, Shape, Standing},
    message::Page,
    network::{Emptiness, Identity, LogNetwork, Request, Signal, Turn},
    position::Position,
    reader::{Known, Reply, Spill},
    tracker::{Continuation, Expiry, Mark, Trackers},
};

const LONG_DELAY: f64 = 60.0;
const ALARMING_MISSES: u32 = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Source {
    Primary,
    Satellite,
}

impl Source {
    fn other(self) -> Self {
        match self {
            Self::Primary => Self::Satellite,
            Self::Satellite => Self::Primary,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fetching {
    Immediate,
    Blocked,
}

pub trait Upstream: 'static {
    type Page: Page;
    type Signal: Signal;

    fn next_change(&self) -> Self::Signal;
    fn peek(&self, begin: Version, source: Source) -> Result<Option<Shared<Self::Page>>, Fault>;
    fn pop(&self, to: Version) -> Result<(), Fault>;
    fn destinations(&self, tags: &[[u8; Tag::ENCODED_SIZE]]) -> Result<Vec<u16>, Fault>;
    fn note_location(&self, location: Option<Identity>);
    fn note_fetch(&self, fetching: Fetching);
    fn note_fetched(&self, seconds: f64);
    fn note_held_back(&self, seconds: f64);
}

pub trait Answer: 'static {
    fn send(&self, reply: Reply<Vec<u8>>) -> Result<(), Fault>;
    fn fail(&self, fault: Fault);
}

pub trait Outlet: Answer {
    fn ready(&self) -> Operation<()>;
    fn peer(&self) -> String;
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Batching {
    Disabled,
    Within(f64),
}

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub shape: Shape,
    pub readable_versions: i64,
    pub versions_in_flight: i64,
    pub parallel_requests: i32,
    pub tracker_expiration: f64,
    pub peek_delay: f64,
    pub switch_patience: f64,
    pub batching: Batching,
    pub source: Source,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pops {
    Withheld,
    Allowed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Epoch {
    Open,
    Ended,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Status {
    pub version: Version,
    pub min_popped: Version,
    pub known_committed: Version,
    pub popped: Version,
    pub epoch: Epoch,
    pub streams: usize,
}

struct Batch<P> {
    version: Version,
    messages: Vec<Routed<P>>,
}

enum News {
    More,
    Changed,
    Stuck,
}

enum Admission {
    Waiting,
    Granted,
}

enum Search {
    Continuing,
    Found(Excerpt),
    Popped,
}

pub struct Router<H: LogNetwork, U: Upstream> {
    host: H,
    upstream: U,
    limits: Limits,
    start: Version,
    version: Notified<Version>,
    min_popped: Notified<Version>,
    known_committed: Cell<Version>,
    popped: Cell<Version>,
    epoch: Cell<Epoch>,
    pops: Cell<Pops>,
    streams: Cell<usize>,
    ledger: RefCell<Ledger>,
    trackers: RefCell<Trackers>,
    changed: RefCell<Option<U::Signal>>,
}

struct Letterbox(Promise<Reply<Vec<u8>>>);

impl Answer for Letterbox {
    fn send(&self, reply: Reply<Vec<u8>>) -> Result<(), Fault> {
        self.0.settle(Ok(reply));
        Ok(())
    }

    fn fail(&self, fault: Fault) {
        self.0.settle(Err(fault));
    }
}

struct Session<'a, H: LogNetwork, U: Upstream, O: Outlet> {
    router: &'a Router<H, U>,
    outlet: &'a O,
    tag: Tag,
    end: Fault,
}

impl<'a, H: LogNetwork, U: Upstream, O: Outlet> Session<'a, H, U, O> {
    fn open(router: &'a Router<H, U>, tag: Tag, outlet: &'a O) -> Self {
        router.streams.set(router.streams.get() + 1);
        Self {
            router,
            outlet,
            tag,
            end: Fault::CANCELLED,
        }
    }

    fn end(mut self, fault: Fault) {
        self.end = fault;
    }
}

impl<H: LogNetwork, U: Upstream, O: Outlet> Drop for Session<'_, H, U, O> {
    fn drop(&mut self) {
        let peer = self.outlet.peer();
        self.router.streams.set(self.router.streams.get() - 1);
        self.router.host.report(
            Event::new(Severity::Debug, c"LogRouterPeekStreamEnd")
                .because(self.end)
                .detail(c"Tag", self.tag.to_string())
                .detail(c"PeerAddr", peer.clone())
                .detail(c"PeerAddress", peer),
        );
    }
}

impl<H: LogNetwork, U: Upstream> Router<H, U> {
    pub fn new(host: H, upstream: U, limits: Limits, start: Version, tags: u16) -> Rc<Self> {
        Rc::new(Self {
            host,
            upstream,
            limits,
            start,
            version: Notified::new(Version(start.0 - 1)),
            min_popped: Notified::new(Version(0)),
            known_committed: Cell::new(Version(0)),
            popped: Cell::new(Version(0)),
            epoch: Cell::new(Epoch::Open),
            pops: Cell::new(Pops::Withheld),
            streams: Cell::new(0),
            ledger: RefCell::new(Ledger::new(limits.shape, tags)),
            trackers: RefCell::new(Trackers::new(
                limits.parallel_requests,
                limits.tracker_expiration,
            )),
            changed: RefCell::new(None),
        })
    }

    pub fn allow(&self, pops: Pops) {
        self.pops.set(pops);
    }

    pub fn status(&self) -> Status {
        Status {
            version: self.version.get(),
            min_popped: self.min_popped.get(),
            known_committed: self.known_committed.get(),
            popped: self.popped.get(),
            epoch: self.epoch.get(),
            streams: self.streams.get(),
        }
    }

    pub async fn pull(self: Rc<Self>) -> Result<(), Fault> {
        let mut source = None;
        let mut begin = Version(self.version.get().0 + 1);
        loop {
            let cursor = self.fetch(source.clone(), begin).await?;
            source = Some(cursor.clone());
            self.known_committed
                .set(self.known_committed.get().max(cursor.known().committed));
            self.absorb(&cursor).await?;
            begin = cursor
                .position()
                .version()
                .version
                .max(Version(self.version.get().0 + 1));
        }
    }

    async fn fetch(
        &self,
        source: Option<Shared<U::Page>>,
        begin: Version,
    ) -> Result<Shared<U::Page>, Fault> {
        let mut cursor = source;
        let mut source = self.limits.source;
        let mut misses = 0;
        let mut started = self.host.now();
        let mut news = self.next_news(cursor.as_ref()).await?;
        while let News::Changed | News::Stuck = news {
            match news {
                News::Stuck => {
                    source = source.other();
                    self.report_slow_peek(source);
                    let location = self.look_from(source, begin, &mut cursor)?;
                    misses = self.count_misses(misses, location);
                }
                News::Changed | News::More => {
                    self.look_from(source, begin, &mut cursor)?;
                    let changed = self.upstream.next_change();
                    let _elapsed = self.changed.replace(Some(changed));
                }
            }
            started = self.host.now();
            news = self.next_news(cursor.as_ref()).await?;
        }
        self.upstream.note_fetched(self.host.now() - started);
        cursor.ok_or_else(|| Fault::violated("only a cursor brings more"))
    }

    fn look_from(
        &self,
        source: Source,
        begin: Version,
        cursor: &mut Option<Shared<U::Page>>,
    ) -> Result<Option<Identity>, Fault> {
        *cursor = self.upstream.peek(begin, source)?;
        Ok(cursor.as_ref().and_then(|cursor| {
            let location = cursor.preferred_server();
            self.upstream.note_location(location);
            location
        }))
    }

    async fn next_news(&self, cursor: Option<&Shared<U::Page>>) -> Result<News, Fault> {
        let more = cursor.map(|cursor| self.request_more(cursor));
        let changed = self.changed.borrow().as_ref().map(Signal::wait);
        let changed = match changed {
            Some(changed) => changed.map_ok(|()| News::Changed).boxed_local(),
            None => std::future::ready(Ok(News::Changed)).boxed_local(),
        };
        match more {
            None => changed.await,
            Some(more) => {
                let host = self.host.clone();
                let patience = self.limits.switch_patience;
                let stuck = move || {
                    host.pause(patience, Priority::DEFAULT_DELAY)
                        .map_ok(|()| News::Stuck)
                        .boxed_local()
                };
                either(more.map_ok(|()| News::More).boxed_local(), || {
                    either(changed, stuck).boxed_local()
                })
                .await
            }
        }
    }

    fn request_more(&self, cursor: &Shared<U::Page>) -> Launched<()> {
        let more = cursor.more(Priority::TLOG_COMMIT);
        self.upstream.note_fetch(match more.is_ready() {
            true => Fetching::Immediate,
            false => Fetching::Blocked,
        });
        more
    }

    fn report_slow_peek(&self, source: Source) {
        let is_satellite = i64::from(source == Source::Satellite);
        self.host.report(
            Event::new(Severity::Alarm, c"LogRouterSlowPeek")
                .detail(c"NextTrySatellite", is_satellite),
        );
    }

    fn count_misses(&self, misses: u32, location: Option<Identity>) -> u32 {
        let misses = location.map_or(misses + 1, |_| 0);
        if misses.is_multiple_of(ALARMING_MISSES) {
            self.host
                .report(Event::new(Severity::Alarm, c"NoPrimaryPeekLocationForLR"));
        }
        misses
    }

    async fn absorb(self: &Rc<Self>, cursor: &Shared<U::Page>) -> Result<(), Fault> {
        let mut batch: Option<Batch<U::Page>> = None;
        while let Position::Message(next) = cursor.position() {
            let mut current = self.continue_batch(batch, next.version).await?;
            let message = cursor
                .message()
                .ok_or_else(|| Fault::violated("the cursor has a message"))?;
            let destinations = self.upstream.destinations(message.encoded_tags())?;
            current.messages.push(Routed {
                message,
                destinations,
            });
            batch = Some(current);
            cursor.advance();
        }
        self.commit(batch).await?;
        let covered = Version(cursor.position().version().version.0 - 1);
        if covered > self.version.get() && covered >= cursor.popped() {
            self.admit(covered).await?;
            self.publish(covered).await?;
        }
        Ok(())
    }

    async fn continue_batch(
        self: &Rc<Self>,
        batch: Option<Batch<U::Page>>,
        version: Version,
    ) -> Result<Batch<U::Page>, Fault> {
        match batch {
            Some(batch) if batch.version == version => Ok(batch),
            Some(batch) if batch.version > version => {
                Err(Fault::violated("versions arrive in order"))
            }
            finished => {
                self.commit(finished).await?;
                Ok(Batch {
                    version,
                    messages: Vec::new(),
                })
            }
        }
    }

    async fn commit(self: &Rc<Self>, batch: Option<Batch<U::Page>>) -> Result<(), Fault> {
        if let Some(batch) = batch {
            self.admit(batch.version).await?;
            let oversized = self
                .ledger
                .borrow_mut()
                .commit(batch.version, &batch.messages);
            oversized.into_iter().for_each(|size| {
                self.host.report(
                    Event::new(Severity::Alarm, c"LargeMessage")
                        .by(Reporter::Nobody)
                        .detail(c"Size", size),
                );
            });
            self.publish(batch.version).await?;
        }
        Ok(())
    }

    async fn publish(&self, version: Version) -> Result<(), Fault> {
        self.version.set(version);
        self.give_way(Priority::TLOG_COMMIT).await
    }

    async fn give_way(&self, priority: Priority) -> Result<(), Fault> {
        match self.host.give_way(priority) {
            Some(turn) => turn.await,
            None => Ok(()),
        }
    }

    async fn admit(self: &Rc<Self>, version: Version) -> Result<(), Fault> {
        let admitted = Launched::start(self.clone().make_room_for(version));
        let mut admission = Admission::Waiting;
        while let Admission::Waiting = admission {
            let granted = admitted.promised().map_ok(|()| Admission::Granted);
            admission = either(granted.boxed_local(), || {
                self.host
                    .pause(LONG_DELAY, Priority::DEFAULT_DELAY)
                    .map_ok(|()| Admission::Waiting)
                    .boxed_local()
            })
            .await?;
            if let Admission::Waiting = admission {
                self.report_long_delay(version);
            }
        }
        Ok(())
    }

    fn report_long_delay(&self, version: Version) {
        self.host.report(
            Event::info(c"LogRouterWaitForVersionLongDelay")
                .detail(c"WaitForVersion", version.0)
                .detail(c"StartVersion", self.start.0)
                .detail(c"Version", self.version.get().0)
                .detail(c"MinPopped", self.min_popped.get().0)
                .detail(
                    c"FoundEpochEnd",
                    i64::from(self.epoch.get() == Epoch::Ended),
                ),
        );
    }

    async fn make_room_for(self: Rc<Self>, version: Version) -> Result<(), Fault> {
        let started = self.host.now();
        match (self.version.get() < self.start, version > self.start) {
            (true, false) => {}
            (true, true) => {
                self.version.set(self.start);
                self.min_popped.at_least(self.version.get()).await?;
            }
            (false, _) => {
                self.hold_back(version).await?;
                if version.0 >= self.start.0 + self.limits.versions_in_flight {
                    self.epoch.set(Epoch::Ended);
                }
            }
        }
        self.upstream.note_held_back(self.host.now() - started);
        Ok(())
    }

    async fn hold_back(&self, version: Version) -> Result<(), Fault> {
        match self.epoch.get() {
            Epoch::Open => {
                let oldest = Version(version.0 - self.limits.readable_versions);
                let limit = oldest.min(self.version.get());
                self.min_popped.at_least(limit).await
            }
            Epoch::Ended => {
                while self.readable_end() < version {
                    self.move_towards(self.readable_end()).await?;
                }
                Ok(())
            }
        }
    }

    fn readable_end(&self) -> Version {
        Version(self.min_popped.get().0 + self.limits.readable_versions)
    }

    async fn move_towards(&self, end: Version) -> Result<(), Fault> {
        match end > self.version.get() {
            true => self.publish(end).await,
            false => {
                let next = Version(self.min_popped.get().0 + 1);
                self.min_popped.at_least(next).await
            }
        }
    }

    pub async fn expire_trackers(self: Rc<Self>) -> Result<(), Fault> {
        loop {
            let Expiry { expired, next } = self.trackers.borrow_mut().expire(self.host.now());
            expired
                .into_iter()
                .for_each(|mark| mark.settle(Err(Fault::genuine(TIMED_OUT))));
            self.host.pause(next, Priority::DEFAULT_DELAY).await?;
        }
    }

    pub async fn pop(
        self: Rc<Self>,
        tag: Tag,
        popped: Popped,
        acknowledge: impl FnOnce(),
    ) -> Result<(), Fault> {
        let shelf = shelf_of(tag)?;
        let standing = self.ledger.borrow_mut().raise(shelf, popped);
        if let Standing::Raised = standing {
            self.forget(|ledger| ledger.forget_version_before(shelf, popped.version))
                .await?;
        }
        let everywhere = self.ledger.borrow().popped_everywhere();
        self.forget(|ledger| ledger.forget_block_before(everywhere.version))
            .await?;
        self.popped
            .set(everywhere.durable.min(self.known_committed.get()));
        if let Pops::Allowed = self.pops.get() {
            self.upstream.pop(self.popped.get())?;
        }
        acknowledge();
        self.min_popped
            .set(everywhere.version.max(self.min_popped.get()));
        Ok(())
    }

    async fn forget(&self, step: impl Fn(&mut Ledger) -> Removal) -> Result<(), Fault> {
        while let Removal::Removed = self.step_ledger(&step) {
            self.give_way(Priority::TLOG_POP).await?;
        }
        Ok(())
    }

    fn step_ledger(&self, step: impl Fn(&mut Ledger) -> Removal) -> Removal {
        step(&mut self.ledger.borrow_mut())
    }

    pub async fn serve(self: Rc<Self>, request: Request, answer: impl Answer) -> Result<(), Fault> {
        match self.find_begin(request).await {
            Ok(mark) => self.serve_from(mark, request, &answer).await,
            Err(fault) if [TIMED_OUT, OPERATION_OBSOLETE].contains(&fault.code) => {
                answer.fail(fault);
                Ok(())
            }
            Err(fault) => Err(fault),
        }
    }

    async fn find_begin(&self, request: Request) -> Result<Mark, Fault> {
        let mark = Mark {
            begin: request.begin,
            spill: request.spill,
        };
        match request.turn {
            None => Ok(mark),
            Some(turn) => {
                let retired = self.trackers.borrow_mut().retire(turn, mark)?;
                retired
                    .into_iter()
                    .for_each(|mark| mark.settle(Err(Fault::genuine(OPERATION_OBSOLETE))));
                let now = self.host.now();
                let promised = self.trackers.borrow_mut().await_turn(turn, now)?;
                let mark = promised.await?;
                self.give_way(Priority::DEFAULT_YIELD).await?;
                Ok(mark)
            }
        }
    }

    async fn serve_from(
        &self,
        mark: Mark,
        request: Request,
        answer: &impl Answer,
    ) -> Result<(), Fault> {
        match (request.emptiness, self.version.get() < mark.begin) {
            (Emptiness::Reported, true) => {
                answer.fail(Fault::genuine(END_OF_STREAM));
                if let Some(turn) = request.turn {
                    self.continue_with(turn, mark);
                }
                Ok(())
            }
            (Emptiness::Awaited, true) => {
                self.version.at_least(mark.begin).await?;
                self.host
                    .pause(self.limits.peek_delay, self.host.priority())
                    .await?;
                self.search(mark, request, answer).await
            }
            (_, false) => self.search(mark, request, answer).await,
        }
    }

    fn continue_with(&self, turn: Turn, mark: Mark) -> Continuation {
        let next = self.trackers.borrow_mut().following(turn);
        mark.follow(&next)
    }

    async fn search(
        &self,
        mark: Mark,
        request: Request,
        answer: &impl Answer,
    ) -> Result<(), Fault> {
        let started = self.host.now();
        let shelf = shelf_of(request.tag)?;
        let mut search = Search::Continuing;
        while let Search::Continuing = search {
            search = self.look(shelf, mark.begin, started).await?;
        }
        match search {
            Search::Found(excerpt) => self.reply(mark, request.turn, excerpt, answer),
            Search::Popped | Search::Continuing => {
                self.report_popped(mark, request, shelf);
                answer.fail(Fault::genuine(OPERATION_OBSOLETE));
                Ok(())
            }
        }
    }

    async fn look(&self, shelf: u16, begin: Version, started: f64) -> Result<Search, Fault> {
        let popped = self.ledger.borrow().popped(shelf);
        match popped > begin || begin < self.start {
            true => Ok(Search::Popped),
            false => {
                let next = Version(self.version.get().0 + 1);
                let excerpt = self.ledger.borrow().excerpt(shelf, begin, next);
                match self.patience(&excerpt, started) {
                    Batching::Disabled => Ok(Search::Found(excerpt)),
                    Batching::Within(seconds) => {
                        let grown = self.version.at_least(next).boxed_local();
                        let elapsed = self.host.pause(seconds, Priority::DEFAULT_DELAY);
                        first(vec![grown, elapsed]).await?;
                        Ok(match self.version.get() < next {
                            true => Search::Found(excerpt),
                            false => Search::Continuing,
                        })
                    }
                }
            }
        }
    }

    fn patience(&self, excerpt: &Excerpt, started: f64) -> Batching {
        let elapsed = self.host.now() - started;
        match self.limits.batching {
            Batching::Within(interval) if excerpt.contents.is_empty() && elapsed <= interval => {
                Batching::Within(interval - elapsed)
            }
            Batching::Within(_) | Batching::Disabled => Batching::Disabled,
        }
    }

    fn report_popped(&self, mark: Mark, request: Request, shelf: u16) {
        let turn = request.turn;
        self.host.report(
            Event::new(Severity::Alarm, c"LogRouterPeekPopped")
                .detail(c"Begin", mark.begin.0)
                .detail(c"Popped", self.ledger.borrow().popped(shelf).0)
                .detail(c"Tag", request.tag.to_string())
                .detail(c"Seq", turn.map_or(-1, |turn| i64::from(turn.sequence)))
                .detail(
                    c"SeqCursor",
                    turn.map_or_else(Identity::default, |turn| turn.cursor),
                )
                .detail(c"Start", self.start.0),
        );
    }

    fn reply(
        &self,
        mark: Mark,
        turn: Option<Turn>,
        excerpt: Excerpt,
        answer: &impl Answer,
    ) -> Result<(), Fault> {
        let min_popped = self.min_popped.get();
        let reply = Reply {
            page: excerpt.contents,
            begin: turn.map(|_| mark.begin),
            end: excerpt.end,
            popped: Some(match min_popped >= self.start {
                true => min_popped,
                false => Version(0),
            }),
            known: Known {
                latest: self.version.get(),
                committed: self.popped.get(),
            },
            spill: Spill::Partial,
        };
        let next = Mark {
            begin: reply.end,
            spill: reply.spill,
        };
        let continuation = turn.map_or(Continuation::Agreed, |turn| {
            self.trackers.borrow_mut().touch(turn, self.host.now());
            self.continue_with(turn, next)
        });
        match continuation {
            Continuation::Agreed => answer.send(reply),
            Continuation::Contradicted => {
                answer.fail(Fault::genuine(OPERATION_OBSOLETE));
                Ok(())
            }
        }
    }

    pub async fn stream(
        self: Rc<Self>,
        request: Request,
        outlet: impl Outlet,
    ) -> Result<(), Fault> {
        let session = Session::open(&self, request.tag, &outlet);
        let Err(fault) = self.clone().keep_streaming(request, &outlet).await;
        session.end(fault);
        match [END_OF_STREAM, OPERATION_OBSOLETE].contains(&fault.code) {
            true => {
                outlet.fail(fault);
                Ok(())
            }
            false => Err(fault),
        }
    }

    async fn keep_streaming(
        self: Rc<Self>,
        request: Request,
        outlet: &impl Outlet,
    ) -> Result<Infallible, Fault> {
        let mut request = request;
        loop {
            let ready = outlet.ready();
            let promise = Promise::default();
            let arriving = promise.promised();
            let served = Launched::start(self.clone().serve(request, Letterbox(promise)));
            let (_, reply, _) = try_join3(ready, arriving, served.promised()).await?;
            let next = Request {
                begin: reply.end,
                spill: reply.spill,
                ..request
            };
            outlet.send(Reply {
                begin: Some(request.begin),
                ..reply
            })?;
            request = next;
            let seconds = match request.begin > self.version.get() {
                true => self.limits.peek_delay,
                false => 0.0,
            };
            self.host.pause(seconds, self.host.priority()).await?;
        }
    }
}

fn shelf_of(tag: Tag) -> Result<u16, Fault> {
    match tag.locality {
        Locality::REMOTE_LOG => Ok(tag.id),
        _ => Err(Fault::violated("a log router only serves remote logs")),
    }
}
