use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    ops::Range,
    rc::Rc,
};

use crustacean_core::{tag::Tag, version::Version};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    priority::Priority,
};
use futures::{FutureExt, TryFutureExt, future::try_join_all};

use crate::{
    cursor::{Cursor, Shared},
    launched::{Launched, Underway, first},
    message::{Message, Page},
    network::{Eagerness, Emptiness, Identity, LogNetwork, Settings},
    position::{LogVersion, Position},
    reader::{Known, Protocol},
    server::{Manner, ServerCursor, Stretch},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sources {
    Disjoint,
    Overlapping,
    Split,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PoppedData {
    Kept,
    Discarded,
}

#[derive(Clone, Debug)]
pub struct Intake {
    pub span: Range<Version>,
    pub sources: Sources,
    pub popped_data: PoppedData,
}

#[derive(Clone)]
struct Buffered<P> {
    version: LogVersion,
    message: Message<P>,
}

struct Batch<P> {
    messages: Vec<Buffered<P>>,
    next: usize,
    covered: LogVersion,
}

struct Buffer<N: LogNetwork> {
    network: N,
    settings: Rc<Settings>,
    identity: Identity,
    cursors: Vec<Shared<N::Page>>,
    queues: RefCell<Vec<VecDeque<Buffered<N::Page>>>>,
    batch: RefCell<Batch<N::Page>>,
    sources: Sources,
    end: Version,
    longest_queue: usize,
    committed: Cell<Version>,
    popped: Cell<Version>,
    initially_popped: Cell<Version>,
    popped_data: Cell<PoppedData>,
}

pub struct BufferedCursor<N: LogNetwork> {
    more: Underway,
    buffer: Rc<Buffer<N>>,
}

enum Loading {
    Underway,
    Stalled,
    Loaded(Version),
}

impl<P: Page> Batch<P> {
    fn current(&self) -> Option<&Buffered<P>> {
        self.messages.get(self.next)
    }

    fn position(&self) -> Position {
        self.current()
            .map_or(Position::Clear(self.covered), |next| {
                Position::Message(next.version)
            })
    }

    fn arrange(&mut self, sources: Sources) {
        self.messages.sort_by_key(|buffered| buffered.version);
        if let Sources::Overlapping = sources {
            self.messages.dedup_by_key(|buffered| buffered.version);
        }
        self.unite(sources);
    }

    fn advance(&mut self, sources: Sources) {
        self.next += 1;
        self.unite(sources);
    }

    fn unite(&mut self, sources: Sources) {
        if let (Sources::Split, Some(first)) = (sources, self.current()) {
            let version = first.version;
            let parts: Vec<&Buffered<P>> = self.messages[self.next..]
                .iter()
                .take_while(|buffered| buffered.version == version)
                .collect();
            let tags: Vec<Tag> = parts
                .iter()
                .filter_map(|part| part.message.tags().next())
                .collect();
            let last = self.next + parts.len() - 1;
            let message =
                Message::compose(version.sub, &tags, parts[parts.len() - 1].message.body());
            self.messages[last].message = message;
            self.next = last;
        }
    }
}

impl<N: LogNetwork> Buffer<N> {
    async fn gather(self: Rc<Self>, priority: Priority) -> Result<(), Fault> {
        self.batch.borrow_mut().messages.clear();
        let loaders: Vec<Launched<()>> = (0..self.cursors.len())
            .map(|index| Launched::start(self.clone().load(index, priority)))
            .collect();
        let complete = self.load_enough(&loaders, priority).await?;
        self.pause_briefly().await?;
        self.release(complete);
        self.pause_briefly().await?;
        self.discard_popped();
        Ok(())
    }

    async fn load(self: Rc<Self>, index: usize, priority: Priority) -> Result<(), Fault> {
        let cursor = &self.cursors[index];
        self.pause_briefly().await?;
        while self.wants_more_from(index) {
            cursor.more(priority).await?;
            self.note_progress_of(cursor);
            if !self.is_finished(cursor) {
                self.drain(index);
                self.pause_briefly().await?;
            }
        }
        Ok(())
    }

    async fn pause_briefly(&self) -> Result<(), Fault> {
        if let Some(pause) = self.network.give_way(Priority::DEFAULT_YIELD) {
            pause.await?;
        }
        Ok(())
    }

    fn is_finished(&self, cursor: &Shared<N::Page>) -> bool {
        cursor.position().version().version >= self.end
    }

    fn wants_more_from(&self, index: usize) -> bool {
        !self.is_finished(&self.cursors[index])
            && self.queues.borrow()[index].len() <= self.longest_queue
    }

    fn note_progress_of(&self, cursor: &Shared<N::Page>) {
        let popped = cursor.popped();
        self.popped.set(self.popped.get().max(popped));
        self.committed
            .set(self.committed.get().max(cursor.known().committed));
        if let PoppedData::Discarded = self.popped_data.get() {
            self.initially_popped
                .set(self.initially_popped.get().max(popped));
        }
    }

    fn drain(&self, index: usize) {
        let cursor = &self.cursors[index];
        let messages = std::iter::from_fn(|| {
            let message = cursor.message()?;
            let version = cursor.position().version();
            cursor.advance();
            Some(Buffered { version, message })
        });
        self.queues.borrow_mut()[index].extend(messages);
    }

    async fn load_enough(
        &self,
        loaders: &[Launched<()>],
        priority: Priority,
    ) -> Result<Version, Fault> {
        let mut loading = Loading::Underway;
        while let Loading::Underway = loading {
            let loaded = try_join_all(loaders.iter().map(Launched::promised));
            let patience = self.network.pause(self.settings.gathering_delay, priority);
            first(vec![loaded.map_ok(|_| ()).boxed_local(), patience]).await?;
            loading = self.take_stock(loaders);
        }
        match loading {
            Loading::Loaded(version) => Ok(version),
            Loading::Stalled | Loading::Underway => std::future::pending().await,
        }
    }

    fn take_stock(&self, loaders: &[Launched<()>]) -> Loading {
        (0..self.cursors.len()).for_each(|index| self.drain(index));
        let complete = self
            .cursors
            .iter()
            .map(|cursor| cursor.position().version().version)
            .fold(self.end, Version::min);
        let covered = self.batch.borrow().covered.version;
        match (complete > covered, loaders.iter().all(Launched::is_ready)) {
            (true, _) => Loading::Loaded(complete),
            (false, true) => Loading::Stalled,
            (false, false) => Loading::Underway,
        }
    }

    fn release(&self, complete: Version) {
        let mut batch = self.batch.borrow_mut();
        self.queues.borrow_mut().iter_mut().for_each(|queue| {
            let ready = std::iter::from_fn(|| {
                queue.pop_front_if(|buffered| buffered.version.version < complete)
            });
            batch.messages.extend(ready);
        });
        batch.covered = LogVersion::start_of(complete);
        batch.next = 0;
        batch.arrange(self.sources);
    }

    fn discard_popped(&self) {
        let reached = self.batch.borrow().position().version().version;
        let popped = self.popped.get();
        match self.popped_data.get() {
            PoppedData::Discarded if popped > reached => {
                self.report_discarding(reached, popped);
                self.skip_to(LogVersion::start_of(popped));
            }
            PoppedData::Discarded | PoppedData::Kept => {}
        }
        if self.batch.borrow().position().has_message() {
            self.popped_data.set(PoppedData::Kept);
        }
    }

    fn skip_to(&self, popped: LogVersion) {
        let covered = self.batch.borrow().covered.max(popped);
        self.cursors
            .iter()
            .for_each(|cursor| cursor.advance_to(covered));
        let mut batch = self.batch.borrow_mut();
        batch.covered = covered;
        batch.next = batch
            .messages
            .partition_point(|buffered| buffered.version < popped);
    }

    fn report_discarding(&self, reached: Version, popped: Version) {
        self.network.report(
            Event::new(Severity::Warning, c"DiscardingPoppedData")
                .by(self.identity.into())
                .detail(c"Version", reached.0)
                .detail(c"Popped", popped.0),
        );
    }
}

impl<N: LogNetwork> Drop for Buffer<N> {
    fn drop(&mut self) {
        while self.cursors.pop().is_some() {}
    }
}

impl<N: LogNetwork> BufferedCursor<N> {
    pub fn over_servers(
        network: N,
        settings: Rc<Settings>,
        servers: Vec<N::Server>,
        stretch: Stretch,
        eagerness: Eagerness,
    ) -> Rc<Self> {
        let identity = network.random_identity();
        let manner = Manner {
            emptiness: Emptiness::Awaited,
            eagerness,
        };
        let cursors = servers
            .into_iter()
            .map(|server| -> Shared<N::Page> {
                ServerCursor::new(network.clone(), server, settings.clone(), stretch, manner)
            })
            .collect();
        let intake = Intake {
            span: stretch.begin..stretch.end,
            sources: Sources::Disjoint,
            popped_data: PoppedData::Kept,
        };
        Self::identified(network, settings, identity, cursors, intake)
    }

    pub fn over_cursors(
        network: N,
        settings: Rc<Settings>,
        cursors: Vec<Shared<N::Page>>,
        intake: Intake,
    ) -> Rc<Self> {
        let identity = network.random_identity();
        Self::identified(network, settings, identity, cursors, intake)
    }

    fn identified(
        network: N,
        settings: Rc<Settings>,
        identity: Identity,
        cursors: Vec<Shared<N::Page>>,
        intake: Intake,
    ) -> Rc<Self> {
        Rc::new(Self {
            more: Underway::default(),
            buffer: Rc::new(Buffer {
                network,
                identity,
                queues: RefCell::new(cursors.iter().map(|_| VecDeque::new()).collect()),
                batch: RefCell::new(Batch {
                    messages: Vec::new(),
                    next: 0,
                    covered: LogVersion::start_of(intake.span.start),
                }),
                sources: intake.sources,
                end: intake.span.end,
                longest_queue: settings
                    .outstanding_messages
                    .checked_div(cursors.len())
                    .unwrap_or_default(),
                cursors,
                settings,
                committed: Cell::new(Version(0)),
                popped: Cell::new(Version(0)),
                initially_popped: Cell::new(Version(0)),
                popped_data: Cell::new(intake.popped_data),
            }),
        })
    }

    fn is_finished(&self) -> bool {
        self.buffer.batch.borrow().covered.version >= self.buffer.end
    }
}

impl<N: LogNetwork> Cursor<N::Page> for BufferedCursor<N> {
    fn position(&self) -> Position {
        self.buffer.batch.borrow().position()
    }

    fn message(&self) -> Option<Message<N::Page>> {
        let batch = self.buffer.batch.borrow();
        batch.current().map(|buffered| buffered.message.clone())
    }

    fn protocol(&self) -> Protocol {
        Protocol::default()
    }

    fn set_protocol(&self, protocol: Protocol) {
        self.buffer
            .cursors
            .iter()
            .for_each(|cursor| cursor.set_protocol(protocol));
    }

    fn advance(&self) {
        let sources = self.buffer.sources;
        self.buffer.batch.borrow_mut().advance(sources);
    }

    fn advance_to(&self, _target: LogVersion) {
        unreachable!("a buffered cursor only moves message by message")
    }

    fn more(&self, priority: Priority) -> Launched<()> {
        match self.position() {
            Position::Message(_) => Launched::settled(Ok(())),
            Position::Clear(_) => self.more.pending().unwrap_or_else(|| {
                let gathering = match self.is_finished() {
                    true => Launched::never(),
                    false => Launched::start(self.buffer.clone().gather(priority)),
                };
                self.more.replace(gathering)
            }),
        }
    }

    fn failure(&self) -> Launched<()> {
        unreachable!("only single servers fail")
    }

    fn is_active(&self) -> bool {
        unreachable!("only single servers are active")
    }

    fn is_exhausted(&self) -> bool {
        unreachable!("a buffered cursor waits at its end")
    }

    fn popped(&self) -> Version {
        let popped = self.buffer.popped.get();
        match popped == self.buffer.initially_popped.get() {
            true => Version(0),
            false => popped,
        }
    }

    fn known(&self) -> Known {
        Known {
            latest: Version(0),
            committed: self.buffer.committed.get(),
        }
    }

    fn preferred_server(&self) -> Option<Identity> {
        None
    }

    fn current_server(&self) -> Option<Identity> {
        None
    }

    fn snapshot(&self) -> Shared<N::Page> {
        unreachable!("a buffered cursor is never cloned")
    }
}
