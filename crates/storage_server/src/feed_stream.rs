use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::future::select;

use crate::{
    feed_copy::{Custody, Extent},
    feed_read::{Completeness, Place, Popped},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admission {
    Granted,
    Refused,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Progress {
    Ready,
    Blocked,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Registration {
    Absent,
    Registered,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Open,
    Closed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Next {
    Continue,
    End,
}

pub trait Subscription: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn extent(&self) -> Extent;
    fn popped(&self) -> Popped;
    fn count(&self);
    fn admission(&self) -> Admission;
    fn refuse(&self);
    fn open(&self);
    fn close(&self);
    fn available(&self, version: Version) -> Operation<()>;
    fn find(&self) -> Option<Custody>;
    fn custody(&self) -> Custody;
    fn watch_end(&self);
    fn greet(&self, version: Version) -> Result<(), Fault>;
    fn ask_room(&self) -> Progress;
    fn has_room(&self) -> Operation<()>;
    fn start_reading(&self, begin: Version, place: Place) -> Progress;
    fn finish_reading(&self) -> Operation<Completeness>;
    fn answered(&self) -> Version;
    fn version(&self) -> Version;
    fn previous_version(&self) -> Version;
    fn register(&self, version: Version);
    fn unregister(&self);
    fn slowest(&self, version: Version) -> Version;
    fn send(&self, begin: Version, place: Place, slowest: Version) -> Result<(), Fault>;
    fn triggered(&self) -> Operation<()>;
    fn ended(&self) -> Operation<()>;
    fn fail(&self, code: ErrorCode);
    fn drop_idle_client(&self);
    fn reply_error(&self, fault: &Fault) -> Result<(), Fault>;
}

pub async fn stream_feed(feed: impl Subscription) -> Result<(), Fault> {
    feed.count();
    let admission = match feed.popped() {
        Popped::Refused => feed.admission(),
        Popped::Allowed => Admission::Granted,
    };
    match admission {
        Admission::Refused => {
            feed.refuse();
            Ok(())
        }
        Admission::Granted => {
            feed.open();
            let mut stream = Stream {
                begin: feed.extent().begin,
                feed,
                stage: Stage::Open,
                place: Place::Behind,
                registration: Registration::Absent,
                blocked_at: None,
            };
            let outcome = stream.run().await;
            stream.settle(outcome)
        }
    }
}

struct Stream<S: Subscription> {
    feed: S,
    stage: Stage,
    begin: Version,
    place: Place,
    registration: Registration,
    blocked_at: Option<Version>,
}

impl<S: Subscription> Stream<S> {
    async fn run(&mut self) -> Result<(), Fault> {
        let feed = &self.feed;
        feed.host()
            .pause(0.0, Priority::SS_SPILLED_CHANGE_FEED_REPLY)
            .await?;
        feed.available(self.needed()).await?;
        self.expect_kept(feed.find())?;
        feed.watch_end();
        feed.greet(self.begin.previous())?;
        while let Next::Continue = self.answer().await? {}
        Ok(())
    }

    fn needed(&self) -> Version {
        let extent = self.feed.extent();
        match (self.feed.popped(), extent.end) {
            (Popped::Refused, _) | (Popped::Allowed, Version::LAST) => extent.begin,
            (Popped::Allowed, end) => end,
        }
    }

    fn expect_kept(&self, custody: Option<Custody>) -> Result<(), Fault> {
        match custody {
            Some(Custody::Kept) => Ok(()),
            Some(Custody::Leaving) | None => {
                self.feed.fail(ErrorCode::UNKNOWN_CHANGE_FEED);
                Err(Fault::genuine(ErrorCode::UNKNOWN_CHANGE_FEED))
            }
        }
    }

    async fn answer(&mut self) -> Result<Next, Fault> {
        let room = self.feed.ask_room();
        self.register_if_blocked(room);
        self.feed.has_room().await?;
        let reading = self.feed.start_reading(self.begin, self.place);
        self.register_if_blocked(reading);
        let completeness = self.feed.finish_reading().await?;
        self.send(completeness)?;
        match (self.begin == self.feed.extent().end, completeness) {
            (true, _) => {
                self.stage = Stage::Closed;
                self.feed.close();
                self.feed.fail(ErrorCode::END_OF_STREAM);
                Ok(Next::End)
            }
            (false, Completeness::Partial) => {
                self.blocked_at = Some(self.begin.previous());
                Ok(Next::Continue)
            }
            (false, Completeness::Complete) => {
                self.blocked_at = None;
                self.wait_for_news().await?;
                Ok(Next::Continue)
            }
        }
    }

    fn register_if_blocked(&mut self, progress: Progress) {
        if let (Place::Latest, Registration::Absent, Progress::Blocked) =
            (self.place, self.registration, progress)
        {
            let version = self
                .blocked_at
                .unwrap_or_else(|| self.feed.previous_version());
            self.feed.register(version);
            self.registration = Registration::Registered;
        }
    }

    fn send(&mut self, completeness: Completeness) -> Result<(), Fault> {
        let feed = &self.feed;
        let answered = feed.answered();
        self.begin = answered.next();
        self.place = match (self.place, completeness) {
            (Place::Behind, Completeness::Partial) => Place::Behind,
            _ => Place::Latest,
        };
        let version = match self.registration {
            Registration::Registered => feed.version(),
            Registration::Absent => feed.previous_version(),
        };
        let caught_up = completeness == Completeness::Complete || self.begin == feed.extent().end;
        self.registration = match (self.registration, caught_up) {
            (Registration::Registered, true) => {
                feed.unregister();
                Registration::Absent
            }
            (Registration::Registered, false) => {
                feed.register(answered);
                Registration::Registered
            }
            (Registration::Absent, _) => Registration::Absent,
        };
        feed.send(self.begin, self.place, feed.slowest(version))
    }

    async fn wait_for_news(&self) -> Result<(), Fault> {
        let feed = &self.feed;
        self.expect_kept(Some(feed.custody()))?;
        let ended = Box::pin(async { feed.ended().await });
        select(feed.triggered(), ended).await.factor_first().0?;
        self.expect_kept(Some(feed.custody()))
    }

    fn settle(&mut self, outcome: Result<(), Fault>) -> Result<(), Fault> {
        self.leave();
        match outcome {
            Err(fault) if fault.code != ErrorCode::OPERATION_OBSOLETE => {
                self.feed.reply_error(&fault)
            }
            _ => Ok(()),
        }
    }

    fn leave(&mut self) {
        if let Stage::Open = self.stage {
            self.stage = Stage::Closed;
            self.feed.close();
            if let Registration::Registered = self.registration {
                self.feed.unregister();
            }
            self.feed.drop_idle_client();
        }
    }
}

impl<S: Subscription> Drop for Stream<S> {
    fn drop(&mut self) {
        self.leave();
    }
}
