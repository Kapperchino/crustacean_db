use std::{rc::Rc, task::Poll};

use crustacean_core::version::Version;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    promise::Promised,
};
use futures::{
    FutureExt,
    future::{Either, select},
    poll,
};

use crate::{
    services::{Cluster, Cursor, Logs, Peeked},
    state::{Pausing, Pulling, State},
};

type CursorOf<C> = <<C as Cluster>::Logs as Logs>::Cursor;
type ChunkOf<C> = <CursorOf<C> as Cursor>::Chunk;

type Unfinished = Option<Operation<()>>;

enum Supply {
    Changed(Unfinished),
    Arrived,
}

enum Progress {
    Continuing,
    Finished,
}

pub struct Puller<C: Cluster> {
    state: Rc<State<C>>,
    position: Version,
    cursor: Option<CursorOf<C>>,
    logs_changed: Operation<()>,
    chunk: ChunkOf<C>,
}

impl<C: Cluster> Puller<C> {
    pub fn new(state: Rc<State<C>>) -> Self {
        let position = state
            .pulled
            .get()
            .max(state.assignment.start)
            .max(state.versions.get().saved);
        Self {
            state,
            position,
            cursor: None,
            logs_changed: Promised::settled(Ok(())).boxed_local(),
            chunk: Default::default(),
        }
    }

    pub async fn run(mut self) -> Result<(), Fault> {
        self.state.report(Event::info(c"BackupWorkerPull"));
        let mut progress = Progress::Continuing;
        while let Progress::Continuing = progress {
            self.wait_while_paused().await?;
            self.wait_for_supply().await?;
            self.drain().await?;
            progress = self.advance();
            self.yield_unless(&progress).await?;
        }
        Ok(())
    }

    async fn wait_while_paused(&self) -> Result<(), Fault> {
        while let Pausing::Paused = self.state.pausing.get() {
            self.state.pausing.next_change().await?;
        }
        Ok(())
    }

    async fn wait_for_supply(&mut self) -> Result<(), Fault> {
        let mut supply = self.supply().await?;
        while let Supply::Changed(unfinished) = supply {
            self.reconnect(unfinished);
            supply = self.supply().await?;
        }
        Ok(())
    }

    async fn supply(&mut self) -> Result<Supply, Fault> {
        let more = match &self.cursor {
            Some(cursor) => cursor.more(),
            None => Promised::never().boxed_local(),
        };
        let mut first = select(more, &mut self.logs_changed);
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
            Either::Left((arrived, _)) => arrived.map(|()| Supply::Arrived),
            Either::Right((changed, more)) => changed.map(|()| Supply::Changed(leave(more))),
        }
    }

    fn reconnect(&mut self, unfinished: Unfinished) {
        self.cursor = self
            .state
            .logs
            .get()
            .map(|logs| logs.peek(self.position, self.state.assignment.tag));
        self.logs_changed = self.state.logs.next_change().boxed_local();
        drop(unfinished);
    }

    async fn drain(&mut self) -> Result<(), Fault> {
        let cursor = self
            .cursor
            .as_ref()
            .ok_or_else(|| Fault::violated("a pull has a cursor"))?;
        let backlog = &self.state.backlog;
        self.state.learn_committed(cursor.known_committed());
        let mut peeked = cursor.peeked(&self.chunk);
        while !matches!(peeked, Peeked::Exhausted) {
            let room = match peeked {
                Peeked::NewChunk { chunk, bytes } => {
                    let room = backlog.make_room(bytes).await?;
                    self.chunk = chunk;
                    Some(room)
                }
                Peeked::SameChunk | Peeked::Exhausted => None,
            };
            backlog.push(cursor.take(&self.chunk), room);
            peeked = cursor.peeked(&self.chunk);
        }
        self.position = cursor.reached();
        Ok(())
    }

    fn advance(&self) -> Progress {
        let state = &self.state;
        state.pulled.set(self.position);
        state.report(
            Event::info(c"BackupWorkerGot")
                .once_per_second()
                .detail(c"V", self.position.0),
        );
        match state.assignment.era.last() {
            Some(last) if state.is_fully_pulled() => {
                state.backlog.forget_after(last);
                state.finished.fire();
                state.report(
                    Event::info(c"BackupWorkerFinishPull")
                        .detail(c"Tag", state.assignment.tag.to_string())
                        .detail(c"VersionGot", self.position.0)
                        .detail(c"EndVersion", last.0)
                        .detail(c"MsgQ", state.backlog.len()),
                );
                Progress::Finished
            }
            _ => Progress::Continuing,
        }
    }

    async fn yield_unless(&self, progress: &Progress) -> Result<(), Fault> {
        match progress {
            Progress::Finished => Ok(()),
            Progress::Continuing => {
                let turn = self.state.cluster.host().give_way(Priority::DEFAULT_YIELD);
                match (self.state.pulling.get(), turn) {
                    (Pulling::Idle, _) => Promised::never().await,
                    (Pulling::Active, Some(turn)) => turn.await,
                    (Pulling::Active, None) => Ok(()),
                }
            }
        }
    }
}
