use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_runtime::{event::Event, fault::Fault, host::Operation, priority::Priority};
use futures::{FutureExt, TryFutureExt};

use crate::{
    cursor::{Cursor, Shared},
    faults::{
        BROKEN_PROMISE, CONNECTION_FAILED, END_OF_STREAM, OPERATION_OBSOLETE,
        REQUEST_MAYBE_DELIVERED, TIMED_OUT,
    },
    launched::{First, Launched, Underway, first, first_of},
    message::Message,
    network::{
        Door, Eagerness, Emptiness, Health, Identity, LogNetwork, LogServer, Request, Settings,
        Signal, Stream, Transport, Turn,
    },
    pace::Pace,
    position::{LogVersion, Position},
    reader::{Known, Protocol, Reader, Reply, Spill},
    still::StillCursor,
};

const HARMLESS_EXPIRATION: f64 = 10.0;

type PageOf<N> = <N as LogNetwork>::Page;
type ServerOf<N> = <N as LogNetwork>::Server;
type StreamOf<N> = <ServerOf<N> as LogServer>::Stream;
type SignalOf<N> = <ServerOf<N> as LogServer>::Signal;

#[derive(Clone, Copy, Debug)]
pub struct Stretch {
    pub tag: Tag,
    pub begin: Version,
    pub end: Version,
}

#[derive(Clone, Copy, Debug)]
pub struct Manner {
    pub emptiness: Emptiness,
    pub eagerness: Eagerness,
}

enum Route {
    OneByOne,
    InSequence,
    Streamed,
}

enum Supply {
    Unneeded,
    Ordered,
}

enum Progress {
    Waiting,
    Settled,
}

enum News<P> {
    Reply(Reply<P>),
    Changed,
    Recovered,
}

struct Feed<N: LogNetwork> {
    network: N,
    server: N::Server,
    settings: Rc<Settings>,
    tag: Tag,
    manner: Manner,
    pace: Rc<Pace<N>>,
    reader: RefCell<Reader<PageOf<N>>>,
    spill: Cell<Spill>,
    sequence: Cell<i32>,
    replies: RefCell<VecDeque<Launched<Reply<PageOf<N>>>>>,
    changed: RefCell<Option<SignalOf<N>>>,
    stream: RefCell<Option<StreamOf<N>>>,
}

pub struct ServerCursor<N: LogNetwork> {
    more: Underway,
    feed: Rc<Feed<N>>,
}

impl<N: LogNetwork> Feed<N> {
    fn position(&self) -> Position {
        self.reader.borrow().position()
    }

    fn is_exhausted(&self) -> bool {
        self.reader.borrow().is_exhausted()
    }

    fn accept(&self, reply: Reply<PageOf<N>>) {
        self.spill.set(reply.spill);
        self.reader.borrow_mut().accept(reply);
    }

    fn start(self: &Rc<Self>, priority: Priority) -> Launched<()> {
        match (self.is_exhausted(), self.position()) {
            (true, Position::Message(_)) => Launched::settled(Ok(())),
            (true, Position::Clear(_)) => {
                self.close_stream();
                Launched::never()
            }
            (false, _) => {
                let feed = self.clone();
                match self.route() {
                    Route::OneByOne => Launched::start(feed.ask(priority)),
                    Route::InSequence => Launched::start(feed.ask_in_sequence(priority)),
                    Route::Streamed => Launched::start(feed.follow_stream(priority)),
                }
            }
        }
    }

    fn route(&self) -> Route {
        let is_streamed = matches!(
            self.tag.locality,
            Locality(0..) | Locality::LOG_ROUTER | Locality::REMOTE_LOG
        );
        let has_replies = !self.replies.borrow().is_empty();
        match (
            self.settings.transport,
            self.manner.eagerness,
            self.spill.get(),
        ) {
            (Transport::Streams, _, _) if is_streamed => Route::Streamed,
            (_, Eagerness::Parallel, _) | (_, _, Spill::Only) => Route::InSequence,
            (_, Eagerness::OnDemand, Spill::Partial) if has_replies => Route::InSequence,
            (_, Eagerness::OnDemand, Spill::Partial) => Route::OneByOne,
        }
    }

    fn request(&self, turn: Option<Turn>) -> Request {
        Request {
            begin: self.position().version().version,
            tag: self.tag,
            emptiness: self.manner.emptiness,
            spill: self.spill.get(),
            turn,
        }
    }

    async fn ask(self: Rc<Self>, priority: Priority) -> Result<(), Fault> {
        let mut progress = Progress::Waiting;
        while let Progress::Waiting = progress {
            progress = match self.next_reply(priority).await {
                Ok(News::Reply(reply)) => {
                    self.accept(reply);
                    Progress::Settled
                }
                Ok(News::Changed | News::Recovered) => {
                    self.spill.set(Spill::Partial);
                    Progress::Waiting
                }
                Err(Fault {
                    code: END_OF_STREAM,
                    ..
                }) => self.finish(),
                Err(fault) => Err(fault)?,
            };
        }
        Ok(())
    }

    async fn next_reply(&self, priority: Priority) -> Result<News<PageOf<N>>, Fault> {
        let asked = self
            .server
            .identity()
            .map(|_| self.server.request(self.request(None), priority));
        let reply = async move {
            match asked {
                None => std::future::pending().await,
                Some(asked) => match asked.await {
                    Err(Fault {
                        code: BROKEN_PROMISE,
                        ..
                    }) => std::future::pending().await,
                    settled => settled.map(News::Reply),
                },
            }
        };
        first(vec![reply.boxed_local(), self.next_change()]).await
    }

    fn next_change(&self) -> Operation<News<PageOf<N>>> {
        let changed = self.server.next_change().wait();
        changed.map_ok(|()| News::Changed).boxed_local()
    }

    fn finish(&self) -> Progress {
        self.reader.borrow_mut().finish_here();
        Progress::Settled
    }

    async fn ask_in_sequence(self: Rc<Self>, priority: Priority) -> Result<(), Fault> {
        self.watch_for_changes();
        let mut progress = Progress::Waiting;
        while let Progress::Waiting = progress {
            progress = match self.next_in_sequence(priority).await {
                Ok(progress) => progress,
                Err(fault) => self.recover_sequence(fault)?,
            };
        }
        Ok(())
    }

    fn watch_for_changes(&self) {
        let is_unwatched = self.changed.borrow().is_none();
        if is_unwatched {
            self.watch_next_change();
        }
    }

    fn watch_next_change(&self) {
        let changed = self.server.next_change();
        let _previous = self.changed.replace(Some(changed));
    }

    async fn next_in_sequence(&self, priority: Priority) -> Result<Progress, Fault> {
        let expected = self.position().version().version;
        match (self.order_replies(priority)?, self.position()) {
            (Supply::Unneeded, _) | (_, Position::Message(_)) => Ok(Progress::Settled),
            (Supply::Ordered, Position::Clear(_)) => {
                let news = vec![
                    self.front_reply().map_ok(News::Reply).boxed_local(),
                    self.watched_change()
                        .map_ok(|()| News::Changed)
                        .boxed_local(),
                ];
                let First {
                    outcome,
                    unfinished,
                } = first_of(news).await?;
                match outcome {
                    News::Reply(reply) => {
                        self.accept_from(expected, reply, || {
                            let _accepted = self.replies.borrow_mut().pop_front();
                        })?;
                        Ok(Progress::Settled)
                    }
                    News::Changed | News::Recovered => {
                        self.restart_sequence();
                        self.spill.set(Spill::Partial);
                        drop(unfinished);
                        Ok(Progress::Waiting)
                    }
                }
            }
        }
    }

    fn order_replies(&self, priority: Priority) -> Result<Supply, Fault> {
        match (self.manner.eagerness, self.spill.get()) {
            (Eagerness::OnDemand, Spill::Partial) => match self.replies.borrow().is_empty() {
                true => Ok(Supply::Unneeded),
                false => Ok(Supply::Ordered),
            },
            (Eagerness::Parallel, _) | (Eagerness::OnDemand, Spill::Only) => {
                while self.has_room_for_replies() {
                    let reply = self.order_reply(priority)?;
                    self.replies.borrow_mut().push_back(reply);
                }
                match self.sequence.get() {
                    i32::MAX => Err(Fault::genuine(OPERATION_OBSOLETE)),
                    _ => Ok(Supply::Ordered),
                }
            }
        }
    }

    fn has_room_for_replies(&self) -> bool {
        self.replies.borrow().len() < self.settings.parallel_requests
            && self.server.identity().is_some()
    }

    fn order_reply(&self, priority: Priority) -> Result<Launched<Reply<PageOf<N>>>, Fault> {
        let address = self.server.address(Door::Requests)?;
        let sequence = self.sequence.get();
        self.sequence.set(sequence + 1);
        let request = self.request(Some(Turn {
            cursor: self.pace.source(),
            sequence,
        }));
        let reply = self.server.request(request, priority);
        Ok(self.pace.clock(address, reply))
    }

    fn front_reply(&self) -> Launched<Reply<PageOf<N>>> {
        self.server
            .identity()
            .and_then(|_| self.replies.borrow().front().cloned())
            .unwrap_or_else(Launched::never)
    }

    fn watched_change(&self) -> Operation<()> {
        self.changed
            .borrow()
            .as_ref()
            .map(Signal::wait)
            .expect("a sequence watches its server")
    }

    fn accept_from(
        &self,
        expected: Version,
        reply: Reply<PageOf<N>>,
        acknowledge: impl FnOnce(),
    ) -> Result<(), Fault> {
        reply
            .begin
            .filter(|begin| *begin == expected)
            .ok_or(Fault::genuine(OPERATION_OBSOLETE))?;
        acknowledge();
        self.accept(reply);
        Ok(())
    }

    fn restart_sequence(&self) {
        self.watch_next_change();
        self.pace.rename(self.network.random_identity());
        self.sequence.set(0);
        let _abandoned = self.replies.take();
    }

    fn recover_sequence(&self, fault: Fault) -> Result<Progress, Fault> {
        match fault.code {
            END_OF_STREAM => Ok(self.finish()),
            TIMED_OUT | OPERATION_OBSOLETE => {
                self.assert_plausible(fault);
                let source = self.pace.source();
                self.restart_sequence();
                self.network.report(
                    Event::info(c"PeekCursorTimedOut")
                        .by(source.into())
                        .because(fault)
                        .detail(c"Tag", self.tag.to_string())
                        .detail(c"Begin", self.position().version().version.0)
                        .detail(c"NewID", self.pace.source())
                        .detail(c"Interf", self.server.identity().unwrap_or_default()),
                );
                Ok(Progress::Waiting)
            }
            _ => Err(fault),
        }
    }

    fn assert_plausible(&self, fault: Fault) {
        let expiration = self.settings.tracker_expiration;
        let is_undisturbed = self.network.now() >= self.network.partitions_end() + expiration;
        let is_excused = fault.code == OPERATION_OBSOLETE || expiration < HARMLESS_EXPIRATION;
        assert!(
            is_excused || !is_undisturbed,
            "a peek expired without network partitions"
        );
    }

    async fn follow_stream(self: Rc<Self>, priority: Priority) -> Result<(), Fault> {
        let mut progress = Progress::Waiting;
        while let Progress::Waiting = progress {
            progress = match self.next_in_stream(priority).await {
                Ok(progress) => progress,
                Err(fault) => self.recover_stream(fault).await?,
            };
        }
        Ok(())
    }

    async fn next_in_stream(&self, priority: Priority) -> Result<Progress, Fault> {
        let upcoming = self.stream.borrow().as_ref().map(Stream::next);
        match upcoming {
            Some(upcoming) => self.receive(upcoming, priority).await,
            None => self.establish_stream().await,
        }
    }

    async fn establish_stream(&self) -> Result<Progress, Fault> {
        let recovered = match self.server.identity() {
            Some(_) => self
                .server
                .becomes(Door::Streams, Health::Available)
                .map_ok(|()| News::Recovered)
                .boxed_local(),
            None => std::future::pending().boxed_local(),
        };
        match first(vec![recovered, self.next_change()]).await? {
            News::Changed => self.abandon_stream(),
            News::Recovered | News::Reply(_) => {
                let stream = self.server.open_stream(self.request(None))?;
                self.stream.replace(Some(stream));
            }
        }
        Ok(Progress::Waiting)
    }

    async fn receive(
        &self,
        upcoming: Operation<Reply<PageOf<N>>>,
        priority: Priority,
    ) -> Result<Progress, Fault> {
        let expected = self.position().version().version;
        let changed = self.next_change();
        let underway = self
            .pace
            .clock(self.server.address(Door::Streams)?, upcoming);
        let arrival = underway.promised().map_ok(News::Reply).boxed_local();
        match first(vec![changed, arrival]).await? {
            News::Reply(reply) => {
                self.accept_from(expected, reply, || {})?;
                self.network.pause(0.0, priority).await?;
                Ok(Progress::Settled)
            }
            News::Changed | News::Recovered => {
                self.abandon_stream();
                Ok(Progress::Waiting)
            }
        }
    }

    fn abandon_stream(&self) {
        self.spill.set(Spill::Partial);
        self.close_stream();
    }

    async fn recover_stream(&self, fault: Fault) -> Result<Progress, Fault> {
        match fault.code {
            CONNECTION_FAILED | OPERATION_OBSOLETE | REQUEST_MAYBE_DELIVERED => {
                self.close_stream();
                self.network.pause(0.0, Priority::DEFAULT_DELAY).await?;
                Ok(Progress::Waiting)
            }
            END_OF_STREAM => {
                self.close_stream();
                Ok(self.finish())
            }
            _ => Err(fault),
        }
    }

    fn close_stream(&self) {
        let _closed = self.stream.take();
    }
}

async fn wait_for_failure<S: LogServer>(server: S) -> Result<(), Fault> {
    let mut progress = Progress::Waiting;
    while let Progress::Waiting = progress {
        let failures = [Door::Requests, Door::Streams].map(|door| {
            match server.identity() {
                Some(_) => server.becomes(door, Health::Failed),
                None => std::future::pending().boxed_local(),
            }
            .map_ok(|()| Progress::Settled)
            .boxed_local()
        });
        let changed = server.next_change().wait();
        let changed = changed.map_ok(|()| Progress::Waiting).boxed_local();
        progress = first(failures.into_iter().chain([changed]).collect()).await?;
    }
    Ok(())
}

impl<N: LogNetwork> ServerCursor<N> {
    pub fn new(
        network: N,
        server: N::Server,
        settings: Rc<Settings>,
        stretch: Stretch,
        manner: Manner,
    ) -> Rc<Self> {
        let source = network.random_identity();
        Rc::new(Self {
            more: Underway::default(),
            feed: Rc::new(Feed {
                server,
                tag: stretch.tag,
                manner,
                pace: Pace::new(network.clone(), settings.clone(), source),
                reader: RefCell::new(Reader::new(stretch.begin, stretch.end)),
                spill: Cell::new(Spill::Partial),
                sequence: Cell::new(0),
                replies: RefCell::default(),
                changed: RefCell::new(None),
                stream: RefCell::new(None),
                network,
                settings,
            }),
        })
    }
}

impl<N: LogNetwork> Drop for ServerCursor<N> {
    fn drop(&mut self) {
        self.release();
    }
}

impl<N: LogNetwork> Cursor<PageOf<N>> for ServerCursor<N> {
    fn position(&self) -> Position {
        self.feed.position()
    }

    fn message(&self) -> Option<Message<PageOf<N>>> {
        self.feed.reader.borrow().message()
    }

    fn protocol(&self) -> Protocol {
        self.feed.reader.borrow().protocol()
    }

    fn set_protocol(&self, protocol: Protocol) {
        self.feed.reader.borrow_mut().set_protocol(protocol);
    }

    fn advance(&self) {
        self.feed.reader.borrow_mut().advance();
    }

    fn advance_to(&self, target: LogVersion) {
        self.feed.reader.borrow_mut().advance_to(target);
    }

    fn more(&self, priority: Priority) -> Launched<()> {
        match (self.feed.manner.eagerness, self.position()) {
            (Eagerness::OnDemand, Position::Message(_)) => Launched::settled(Ok(())),
            (Eagerness::Parallel, _) | (_, Position::Clear(_)) => {
                self.more.pending().unwrap_or_else(|| {
                    let launched = self.feed.start(priority);
                    self.more.replace(launched)
                })
            }
        }
    }

    fn failure(&self) -> Launched<()> {
        Launched::start(wait_for_failure(self.feed.server.clone()))
    }

    fn is_active(&self) -> bool {
        let server = &self.feed.server;
        server.identity().is_some()
            && !self.is_exhausted()
            && [Door::Requests, Door::Streams]
                .into_iter()
                .all(|door| server.health(door) == Health::Available)
    }

    fn is_exhausted(&self) -> bool {
        self.feed.is_exhausted()
    }

    fn popped(&self) -> Version {
        self.feed.reader.borrow().popped()
    }

    fn known(&self) -> Known {
        self.feed.reader.borrow().known()
    }

    fn preferred_server(&self) -> Option<Identity> {
        self.feed.server.identity()
    }

    fn current_server(&self) -> Option<Identity> {
        self.preferred_server()
    }

    fn release(&self) {
        self.feed.close_stream();
        drop(self.feed.replies.take());
        self.more.give_up();
    }

    fn snapshot(&self) -> Shared<PageOf<N>> {
        StillCursor::new(
            self.feed.network.clone(),
            self.feed.reader.borrow().snapshot(),
        )
    }
}
