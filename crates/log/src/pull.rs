use std::{future::pending, pin::pin, rc::Rc, task::Poll};

use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::{
    FutureExt,
    future::{Either, select},
    poll,
};

use crate::{edition::Wording, generation::Generation, packet::Packet, station::Milestone};

pub struct Arrival {
    pub version: Version,
    pub messages: Bytes,
}

pub trait Cursor {
    fn more(&self) -> Operation<()>;
    fn next_arrival(&self) -> Result<Option<Arrival>, Fault>;
    fn version(&self) -> Version;
    fn popped(&self) -> Version;
    fn least_known_committed(&self) -> Version;
}

pub trait Source {
    fn changed(&self) -> Operation<()>;
    fn peek(&self, begin: Version, end: Option<Version>) -> Result<Option<Box<dyn Cursor>>, Fault>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Knowledge {
    Untold,
    FromPops,
}

enum Signal {
    Ready,
    Moved(Unfinished),
    Overdue,
}

type Unfinished = Option<Operation<()>>;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Flow {
    Open,
    Closed,
}

pub struct Pull<H: Host> {
    pub generation: Rc<Generation<H>>,
    pub source: Box<dyn Source>,
    pub begin: Version,
    pub end: Option<Version>,
    pub knowledge: Knowledge,
}

impl<H: Host> Pull<H> {
    pub async fn run(self) -> Result<(), Fault> {
        self.announce();
        let mut stream = Stream {
            started: self.generation.host.now(),
            position: self.begin,
            cursor: None,
            pull: &self,
        };
        let mut flow = self.flow();
        while flow == Flow::Open {
            stream.await_more().await?;
            self.generation.await_room().await?;
            flow = stream.absorb().await?;
        }
        Ok(())
    }

    fn announce(&self) {
        let generation = &self.generation;
        let end = self
            .end
            .filter(|_| generation.shared.edition.wording == Wording::Full);
        if let Some(end) = end {
            generation.shared.host.report(
                Event::info(c"TLogRestoreReplicationFactor")
                    .detail(c"LogId", generation.settings.id)
                    .detail(c"Locality", i64::from(generation.marks.locality.get().0))
                    .detail(c"RecoverFrom", self.begin.0)
                    .detail(c"RecoverTo", end.0),
            );
        }
    }

    fn flow(&self) -> Flow {
        match self.end {
            Some(end) if self.generation.version.get() >= end => Flow::Closed,
            _ => Flow::Open,
        }
    }

    fn admits(&self, version: Version) -> bool {
        !self.generation.stopped.is_settled() && self.end.is_none_or(|end| version <= end)
    }

    fn learn(&self, cursor: &dyn Cursor) {
        let marks = &self.generation.marks;
        match self.knowledge {
            Knowledge::Untold => {}
            Knowledge::FromPops => {
                let (known, least) = (&marks.known_committed, &marks.least_known_committed);
                known.set(known.get().max(cursor.popped()));
                least.set(least.get().max(cursor.least_known_committed()));
            }
        }
    }

    fn enter(&self, cursor: &dyn Cursor, arrival: Arrival) -> Result<Flow, Fault> {
        let Arrival { version, messages } = arrival;
        match self.admits(version) {
            false => Ok(Flow::Closed),
            true => {
                self.learn(cursor);
                self.generation
                    .record(version, &Packet::try_from(messages.clone())?);
                match self.generation.shared.terminated.get() {
                    true => Ok(Flow::Closed),
                    false => {
                        self.generation.enqueue(version, messages);
                        self.generation.reach(Milestone::Version, version);
                        Ok(Flow::Open)
                    }
                }
            }
        }
    }
}

struct Stream<'a, H: Host> {
    pull: &'a Pull<H>,
    started: f64,
    position: Version,
    cursor: Option<Box<dyn Cursor>>,
}

impl<H: Host> Stream<'_, H> {
    async fn await_more(&mut self) -> Result<(), Fault> {
        let generation = &self.pull.generation;
        let mut since = generation.host.now();
        let mut signal = self.next_signal(since).await?;
        while !matches!(signal, Signal::Ready) {
            match signal {
                Signal::Ready => {}
                Signal::Moved(unfinished) => self.follow(unfinished)?,
                Signal::Overdue => {
                    self.complain();
                    since = generation.host.now();
                }
            }
            signal = self.next_signal(since).await?;
        }
        Ok(())
    }

    async fn next_signal(&self, since: f64) -> Result<Signal, Fault> {
        let generation = &self.pull.generation;
        let more = match &self.cursor {
            Some(cursor) => cursor.more(),
            None => pending().boxed_local(),
        };
        let longest = generation.shared.tuning.longest_pull;
        let alarm = pin!(async {
            match longest.is_finite() {
                true => {
                    let rest = since + longest - generation.host.now();
                    generation.host.pause(rest, Priority::DEFAULT_DELAY).await
                }
                false => pending().await,
            }
        });
        let mut first = select(more, select(self.pull.source.changed(), alarm));
        let at_once = poll!(&mut first);
        let leave: fn(_) -> Unfinished = match at_once {
            Poll::Ready(_) => Some,
            Poll::Pending => |_| None,
        };
        let first = match at_once {
            Poll::Ready(first) => first,
            Poll::Pending => first.await,
        };
        match first {
            Either::Left((ready, _)) => ready.map(|()| Signal::Ready),
            Either::Right((Either::Left((moved, _)), more)) => {
                moved.map(|()| Signal::Moved(leave(more)))
            }
            Either::Right((Either::Right((elapsed, _)), _)) => elapsed.map(|()| Signal::Overdue),
        }
    }

    fn follow(&mut self, unfinished: Unfinished) -> Result<(), Fault> {
        self.cursor = self.pull.source.peek(self.position, self.pull.end)?;
        drop(unfinished);
        Ok(())
    }

    fn complain(&self) {
        let generation = &self.pull.generation;
        generation.host.report(
            Event::new(Severity::Warning, c"TLogPullAsyncDataSlow")
                .detail(c"Elapsed", generation.host.now() - self.started)
                .detail(c"Version", generation.version.get().0),
        );
    }

    async fn absorb(&mut self) -> Result<Flow, Fault> {
        let (pull, version) = (self.pull, &self.pull.generation.version);
        let cursor = self
            .cursor
            .as_deref()
            .ok_or_else(|| Fault::violated("a pull has a cursor"))?;
        let mut flow = Flow::Open;
        let mut arrival = self.next_arrival(cursor)?;
        while let Some(arrived) = arrival {
            flow = pull.enter(cursor, arrived)?;
            arrival = match flow {
                Flow::Closed => None,
                Flow::Open => {
                    let shared = &pull.generation.shared;
                    shared.step_aside(Priority::TLOG_COMMIT).await?;
                    self.next_arrival(cursor)?
                }
            };
        }
        self.position = cursor.version().max(version.get().next());
        Ok(match flow {
            Flow::Open => pull.flow(),
            Flow::Closed => Flow::Closed,
        })
    }

    fn next_arrival(&self, cursor: &dyn Cursor) -> Result<Option<Arrival>, Fault> {
        let arrival = cursor.next_arrival()?;
        Ok(arrival.or_else(|| {
            let version = cursor.version().previous();
            (version > self.pull.generation.version.get()).then(|| Arrival {
                version,
                messages: Bytes::new(),
            })
        }))
    }
}
