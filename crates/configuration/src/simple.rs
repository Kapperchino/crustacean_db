use std::{cell::Cell, rc::Rc};

use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    crew::Crew,
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::future::{Either, pending, select};

use crate::{
    follower::{Contents, Standing, Wanted},
    followers::{Listener, News, Origin, Reading},
    mutation::Changes,
    paxos::{Pace, note_changes},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Feat {
    CompactRequest,
    SuccessfulChangeRequest,
    FailedChangeRequest,
    SnapshotRequest,
}

pub trait Source: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn address(&self) -> bytes::Bytes;
    fn standing(&self) -> Operation<Standing>;
    fn compact(&self, version: Version) -> Operation<()>;
    fn changes(&self, wanted: Wanted) -> Operation<Changes>;
    fn contents(&self, until: Version) -> Operation<Contents>;
    fn count(&self, feat: Feat);
}

pub struct SimpleConsumer<S, L> {
    source: S,
    listener: L,
    pace: Pace,
    seen: Cell<Version>,
}

struct Attempt<'a, S: Source> {
    source: &'a S,
    state: Cell<Trial>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Trial {
    Underway,
    Settled,
}

impl<S: Source> Drop for Attempt<'_, S> {
    fn drop(&mut self) {
        match self.state.get() {
            Trial::Underway => self.source.count(Feat::FailedChangeRequest),
            Trial::Settled => {}
        }
    }
}

impl<S: Source, L: Listener> SimpleConsumer<S, L> {
    pub fn new(source: S, listener: L, pace: Pace) -> Rc<Self> {
        Rc::new(Self {
            source,
            listener,
            pace,
            seen: Cell::default(),
        })
    }

    pub async fn consume(self: Rc<Self>) -> Result<(), Fault> {
        let crew = Crew::default();
        let following = crew.launch(self.clone().follow());
        let compacting = crew.launch(self.compact());
        match select(following, compacting).await {
            Either::Left((outcome, _)) | Either::Right((outcome, _)) => outcome,
        }
    }

    async fn follow(self: Rc<Self>) -> Result<(), Fault> {
        self.read().await?;
        loop {
            let attempt = Attempt {
                source: &self.source,
                state: Cell::new(Trial::Underway),
            };
            let outcome = self.poll().await;
            if outcome.is_ok() {
                attempt.state.set(Trial::Settled);
            }
            drop(attempt);
            match outcome.map_err(|fault| (fault.code, fault)) {
                Ok(()) | Err((ErrorCode::BROKEN_PROMISE, _)) => {}
                Err((ErrorCode::VERSION_ALREADY_COMPACTED, _)) => self.read().await?,
                Err((_, fault)) => Err(fault)?,
            }
        }
    }

    async fn poll(&self) -> Result<(), Fault> {
        let committed = self.source.standing().await?.generation.committed;
        let seen = self.seen.get();
        (committed >= seen)
            .then_some(())
            .ok_or_else(|| Fault::violated("committed versions never decrease"))?;
        if committed > seen {
            let wanted = Wanted {
                seen,
                until: committed,
            };
            let changes = self.source.changes(wanted).await?;
            self.source.count(Feat::SuccessfulChangeRequest);
            note_changes(self.source.host(), &changes);
            self.seen.set(committed);
            let news = News {
                mutations: &changes.mutations,
                annotations: &changes.annotations,
                committed,
            };
            self.listener.extend(news, vec![self.source.address()]);
        }
        self.pause_about(self.pace.polling).await
    }

    async fn read(&self) -> Result<(), Fault> {
        let committed = self.source.standing().await?.generation.committed;
        let contents = self.source.contents(committed).await?;
        self.source.count(Feat::SnapshotRequest);
        self.source.host().report(
            Event::new(Severity::Debug, c"ConfigConsumerGotSnapshotAndChanges")
                .detail(c"SnapshotVersion", contents.version.0)
                .detail(c"SnapshotSize", contents.snapshot.0.len())
                .detail(c"ChangesVersion", committed.0)
                .detail(c"ChangesSize", contents.changes.mutations.len())
                .detail(c"AnnotationsSize", contents.changes.annotations.len()),
        );
        (committed >= self.seen.get())
            .then_some(())
            .ok_or_else(|| Fault::violated("committed versions never decrease"))?;
        self.seen.set(committed);
        self.listener.adopt(Reading {
            contents,
            committed,
            live: committed,
            readers: vec![self.source.address()],
            origin: Origin::CurrentCoordinators,
        });
        Ok(())
    }

    async fn compact(self: Rc<Self>) -> Result<(), Fault> {
        let interval = match self.pace.compaction {
            Some(interval) => interval,
            None => pending().await,
        };
        loop {
            let version = self.seen.get();
            self.pause_about(interval).await?;
            self.source.compact(version).await?;
            self.source.count(Feat::CompactRequest);
            self.listener.compact(version);
        }
    }

    fn pause_about(&self, seconds: f64) -> Operation<()> {
        self.source
            .host()
            .pause_about(seconds, Priority::DEFAULT_DELAY)
    }
}
