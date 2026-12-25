use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    crew::Crew,
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::{Host, Odds, Operation, Site},
    priority::Priority,
};
use futures::future::{Either, pending, select, try_join_all};

use crate::{
    census::{Census, Horizon, Support, ZeroPolicy},
    follower::{Quorum, Wanted},
    followers::{Errand, Followers, Listener, News, Origin, Party, Reading},
    mutation::{Change, Changes, Mutation, Versioned},
};

const NO_QUORUM: Fault = Fault::genuine(ErrorCode::FAILED_TO_REACH_QUORUM);
const TIMED_OUT: Fault = Fault::genuine(ErrorCode::TIMED_OUT);
const RETRY_WAIT: f64 = 0.1;
const COMPACTION_PATIENCE: f64 = 1.0;
const LONGEST_LAG: f64 = 5.0;
const LAG: Site = Site {
    component: "PaxosConfigConsumer",
    number: 1,
};

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Pace {
    pub polling: f64,
    pub compaction: Option<f64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Trouble {
    Division,
    Disconnection,
    Delay,
    Disaster,
}

impl From<Fault> for Trouble {
    fn from(fault: Fault) -> Self {
        match fault.code {
            ErrorCode::FAILED_TO_REACH_QUORUM => Self::Division,
            ErrorCode::BROKEN_PROMISE => Self::Disconnection,
            ErrorCode::TIMED_OUT
            | ErrorCode::VERSION_ALREADY_COMPACTED
            | ErrorCode::PROCESS_BEHIND
            | ErrorCode::FUTURE_VERSION => Self::Delay,
            _ => Self::Disaster,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Catching {
    Behind,
    Current,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Recovery {
    Restart,
    Conclude,
}

struct Interruption<H: Host> {
    host: H,
    interval: f64,
    stage: Cell<Sending>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Sending {
    Underway,
    Settled,
}

impl<H: Host> Drop for Interruption<H> {
    fn drop(&mut self) {
        match self.stage.get() {
            Sending::Underway => {
                drop(
                    self.host
                        .pause_about(self.interval, Priority::DEFAULT_DELAY),
                );
            }
            Sending::Settled => {}
        }
    }
}

pub struct PaxosConsumer<F, L> {
    followers: Rc<F>,
    listener: L,
    pace: Pace,
    origin: Origin,
    zero: Cell<ZeroPolicy>,
    seen: Cell<Version>,
    compactable: Cell<Version>,
    census: RefCell<Option<Census<F>>>,
}

impl<F: Followers, L: Listener> PaxosConsumer<F, L> {
    pub fn new(followers: F, listener: L, pace: Pace, origin: Origin) -> Rc<Self> {
        Rc::new(Self {
            followers: Rc::new(followers),
            listener,
            pace,
            origin,
            zero: Cell::new(ZeroPolicy::Trusted),
            seen: Cell::default(),
            compactable: Cell::default(),
            census: RefCell::default(),
        })
    }

    pub fn overrule_zero(&self) {
        self.zero.set(ZeroPolicy::Overruled);
    }

    pub async fn consume(self: Rc<Self>) -> Result<(), Fault> {
        let crew = Crew::default();
        let following = crew.launch(self.clone().follow());
        let compacting = crew.launch(self.compact());
        match select(following, compacting).await {
            Either::Left((outcome, _)) | Either::Right((outcome, _)) => outcome,
        }
    }

    pub async fn read(&self) -> Result<(), Fault> {
        let mut party = None;
        let mut catching = Catching::Behind;
        while catching == Catching::Behind {
            self.recount();
            catching = match self.try_read(&mut party).await {
                Ok(()) => Catching::Current,
                Err(fault) => {
                    self.recover_reading(fault).await?;
                    Catching::Behind
                }
            };
        }
        Ok(())
    }

    async fn recover_reading(&self, fault: Fault) -> Result<(), Fault> {
        match Trouble::from(fault) {
            Trouble::Division => self.finished().await?,
            Trouble::Delay | Trouble::Disconnection => {}
            Trouble::Disaster => Err(fault)?,
        }
        self.pause_about(RETRY_WAIT).await?;
        self.recount();
        Ok(())
    }

    async fn try_read(&self, party: &mut Option<F::Party>) -> Result<(), Fault> {
        let committed = self.committed().await?;
        let readers = self.readers(committed);
        let fresh = self.followers.gather(&readers, Errand::Survey).await?;
        let contents = party.insert(fresh).contents(committed).await?;
        let smallest = self.smallest_committed();
        let live = self.live();
        self.followers.host().report(
            Event::new(Severity::Debug, c"ConfigConsumerGotSnapshotAndChanges")
                .detail(c"SnapshotVersion", contents.version.0)
                .detail(c"SnapshotSize", contents.snapshot.0.len())
                .detail(c"ChangesVersion", committed.0)
                .detail(c"ChangesSize", contents.changes.mutations.len())
                .detail(c"AnnotationsSize", contents.changes.annotations.len())
                .detail(c"LargestLiveVersion", live.0)
                .detail(c"SmallestCommitted", smallest.0),
        );
        (committed >= self.seen.get())
            .then_some(())
            .ok_or_else(|| Fault::violated("committed versions never decrease"))?;
        self.seen.set(committed);
        self.allow_compaction(smallest);
        self.listener.adopt(Reading {
            contents,
            committed,
            live,
            readers: self.addresses(committed),
            origin: self.origin,
        });
        self.finished().await?;
        self.zero.set(ZeroPolicy::Trusted);
        Ok(())
    }

    async fn follow(self: Rc<Self>) -> Result<(), Fault> {
        self.read().await?;
        self.recount();
        let mut party = None;
        loop {
            let recovery = match self.poll(&mut party).await {
                Ok(()) => Recovery::Conclude,
                Err(fault) => self.recover_following(fault).await?,
            };
            match recovery {
                Recovery::Restart => {}
                Recovery::Conclude => tolerant(self.finished().await)?,
            }
            self.recount();
        }
    }

    async fn recover_following(&self, fault: Fault) -> Result<Recovery, Fault> {
        match Trouble::from(fault) {
            Trouble::Disaster => Err(fault),
            Trouble::Disconnection => Ok(Recovery::Restart),
            Trouble::Delay => self.read_again().await,
            Trouble::Division => match self.finished().await.map_err(Trouble::from) {
                Err(Trouble::Disconnection) => Ok(Recovery::Restart),
                Ok(()) => self.read_again().await,
                Err(_) => self.finished().await.map(|()| Recovery::Conclude),
            },
        }
    }

    async fn read_again(&self) -> Result<Recovery, Fault> {
        self.recount();
        self.read().await?;
        Ok(Recovery::Conclude)
    }

    async fn poll(&self, party: &mut Option<F::Party>) -> Result<(), Fault> {
        let committed = self.committed().await?;
        if committed > self.seen.get() {
            self.advance(party, committed).await?;
        } else if committed == self.seen.get() {
            self.listener.confirm(self.addresses(committed));
        }
        self.pause_about(self.pace.polling).await
    }

    async fn advance(&self, party: &mut Option<F::Party>, committed: Version) -> Result<(), Fault> {
        let host = self.followers.host();
        let is_supported = self.readers(committed).len() > self.followers.count() / 2;
        (is_supported || self.quorum() == Quorum::SpecialZero)
            .then_some(())
            .ok_or_else(|| Fault::violated("a quorum of readers has the committed version"))?;
        if host.misbehaves(LAG, Odds::Usual) {
            host.pause(host.uniform() * LONGEST_LAG, Priority::DEFAULT_DELAY)
                .await?;
        }
        let readers = self.readers(committed);
        let fresh = self.followers.gather(&readers, Errand::Update).await?;
        let wanted = Wanted {
            seen: self.seen.get(),
            until: committed,
        };
        let changes = party.insert(fresh).changes(wanted).await?;
        note_changes(host, &changes);
        self.seen.set(committed);
        self.allow_compaction(self.smallest_committed());
        let news = News {
            mutations: &changes.mutations,
            annotations: &changes.annotations,
            committed,
        };
        self.listener.extend(news, self.addresses(committed));
        Ok(())
    }

    async fn compact(self: Rc<Self>) -> Result<(), Fault> {
        let interval = match self.pace.compaction {
            Some(interval) => interval,
            None => pending().await,
        };
        loop {
            let version = self.compactable.get();
            self.pause_about(interval).await?;
            match self.send_compaction(version, interval).await {
                Ok(()) => self.listener.compact(version),
                Err(fault) => self.followers.host().report(
                    Event::new(Severity::Warning, c"ErrorSendingCompactionRequest")
                        .by(Reporter::Nobody)
                        .because(fault),
                ),
            }
        }
    }

    async fn send_compaction(&self, version: Version, interval: f64) -> Result<(), Fault> {
        let host = self.followers.host();
        let interruption = Interruption {
            host: host.clone(),
            interval,
            stage: Cell::new(Sending::Underway),
        };
        let requests: Vec<Operation<()>> = (0..self.followers.count())
            .map(|member| self.followers.compact(member, version))
            .collect();
        let deadline = host.pause(COMPACTION_PATIENCE, Priority::DEFAULT_DELAY);
        let outcome = match select(try_join_all(requests), deadline).await {
            Either::Left((sent, _)) => sent.map(|_| ()),
            Either::Right((elapsed, _)) => elapsed.and(Err(TIMED_OUT)),
        };
        interruption.stage.set(Sending::Settled);
        outcome
    }

    async fn committed(&self) -> Result<Version, Fault> {
        let horizon = Horizon {
            seen: self.seen.get(),
            compacted: self.compactable.get(),
        };
        let census = Census::taken(self.followers.clone(), horizon, self.zero.get());
        let verdict = census.verdict();
        *self.census.borrow_mut() = Some(census);
        let agreement = verdict.await?;
        match agreement.support {
            Support::Quorum => Ok(agreement.committed),
            Support::Plurality => Err(NO_QUORUM),
        }
    }

    fn recount(&self) {
        let finished = self.census.borrow_mut().take();
        drop(finished);
    }

    async fn finished(&self) -> Result<(), Fault> {
        let visits = self.census.borrow().as_ref().map(Census::finished);
        match visits {
            Some(visits) => visits.await,
            None => Ok(()),
        }
    }

    fn readers(&self, version: Version) -> Vec<usize> {
        self.about_census(|census| census.readers(version))
    }

    fn addresses(&self, version: Version) -> Vec<Bytes> {
        self.readers(version)
            .into_iter()
            .map(|member| self.followers.address(member))
            .collect()
    }

    fn live(&self) -> Version {
        self.about_census(Census::live)
    }

    fn quorum(&self) -> Quorum {
        self.census
            .borrow()
            .as_ref()
            .map_or(Quorum::Usual, Census::quorum)
    }

    fn smallest_committed(&self) -> Version {
        self.about_census(Census::smallest_committed)
            .unwrap_or(Version(-1))
    }

    fn about_census<T: Default>(&self, question: impl FnOnce(&Census<F>) -> T) -> T {
        self.census
            .borrow()
            .as_ref()
            .map(question)
            .unwrap_or_default()
    }

    fn allow_compaction(&self, version: Version) {
        self.compactable.set(self.compactable.get().max(version));
    }

    fn pause_about(&self, seconds: f64) -> Operation<()> {
        self.followers
            .host()
            .pause_about(seconds, Priority::DEFAULT_DELAY)
    }
}

fn tolerant(outcome: Result<(), Fault>) -> Result<(), Fault> {
    outcome.or_else(|fault| match Trouble::from(fault) {
        Trouble::Disconnection => Ok(()),
        _ => Err(fault),
    })
}

pub fn note_changes(host: &impl Host, changes: &Changes) {
    changes
        .mutations
        .iter()
        .map(fetched)
        .for_each(|event| host.report(event));
}

fn fetched(mutation: &Versioned<Mutation>) -> Event {
    let Mutation { key, change, .. } = &mutation.content;
    let event = Event::new(Severity::Debug, c"ConsumerFetchedMutation")
        .detail(c"Version", mutation.version.0)
        .detail(c"ConfigClass", key.class_label())
        .detail(c"KnobName", &key.knob);
    match change {
        Change::Set(knob) => event
            .detail(c"Op", "Set".to_owned())
            .detail(c"KnobValue", &knob.text),
        Change::Clear => event.detail(c"Op", "Clear".to_owned()),
    }
}
