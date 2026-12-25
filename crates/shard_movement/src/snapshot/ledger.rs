use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use bytes::Bytes;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::{
    FutureExt,
    future::{Either, select},
};

use crate::{
    identity::Id,
    jobs::Job,
    reasons::{DUPLICATE_SNAPSHOT, OPERATION_FAILED, SNAPSHOT_DURING_RECOVERY, TIMED_OUT},
    snapshot::{
        shoot::{about, shoot},
        studio::{Consent, Snapshot, Studio},
    },
    tuning::Switch,
};

pub type Answer = Box<dyn FnOnce(Result<(), Fault>)>;

enum Page {
    Ongoing { payload: Bytes, answer: Answer },
    Finished(Result<(), Fault>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ending {
    Recovered,
    Shot(Result<(), Fault>),
    Overdue,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Pause {
    Lasting,
    Over,
}

struct Truce<S: Studio> {
    studio: S,
    snapshot: Snapshot,
    pause: Pause,
}

impl<S: Studio> Truce<S> {
    fn end(&mut self) {
        self.pause = Pause::Over;
        let consent = self
            .studio
            .switch_distribution(Switch::On, self.snapshot.id);
        assert_eq!(consent, Consent::Granted, "distribution resumes");
    }
}

impl<S: Studio> Drop for Truce<S> {
    fn drop(&mut self) {
        match self.pause {
            Pause::Over => {}
            Pause::Lasting => {
                let event = about(c"SnapDDCreateError", &self.snapshot);
                self.studio.report(event.because(Fault::CANCELLED));
                self.end();
            }
        }
    }
}

pub struct Ledger<S: Studio> {
    studio: S,
    pages: Rc<RefCell<BTreeMap<Id, Page>>>,
}

impl<S: Studio> Clone for Ledger<S> {
    fn clone(&self) -> Self {
        Self {
            studio: self.studio.clone(),
            pages: self.pages.clone(),
        }
    }
}

impl<S: Studio> Ledger<S> {
    pub fn new(studio: S) -> Self {
        Self {
            studio,
            pages: Rc::default(),
        }
    }

    pub async fn request(self, snapshot: Snapshot, answer: Answer) -> Result<(), Fault> {
        let page = self.pages.borrow_mut().remove(&snapshot.id);
        let id = snapshot.id;
        let ongoing = Page::Ongoing {
            payload: snapshot.payload.clone(),
            answer,
        };
        match (page, ongoing) {
            (Some(Page::Finished(result)), Page::Ongoing { answer, .. }) => {
                self.keep(id, Page::Finished(result));
                answer(result);
                let code = result.map_or_else(|fault| i64::from(fault.code.0), |()| 0);
                self.studio.report(
                    Event::info(c"RetryFinishedDistributorSnapRequest")
                        .detail(c"SnapUID", id)
                        .detail(c"Result", code),
                );
                Ok(())
            }
            (Some(Page::Ongoing { payload, answer }), ongoing) => {
                let kind = c"RetryOngoingDistributorSnapRequest";
                self.studio.report(Event::info(kind).detail(c"SnapUID", id));
                assert_eq!(payload, snapshot.payload, "a snapshot has one payload");
                answer(Err(Fault::genuine(DUPLICATE_SNAPSHOT)));
                self.keep(id, ongoing);
                Ok(())
            }
            (_, ongoing) => {
                self.keep(id, ongoing);
                self.create(snapshot).await;
                let remembered = self.studio.rules().remembered;
                self.studio
                    .pause(remembered, Priority::DEFAULT_DELAY)
                    .await?;
                self.pages.borrow_mut().remove(&id);
                Ok(())
            }
        }
    }

    pub fn close(self) {
        let pages = std::mem::take(&mut *self.pages.borrow_mut());
        drop(pages);
    }

    fn keep(&self, id: Id, page: Page) {
        self.pages.borrow_mut().insert(id, page);
    }

    fn finish(&self, id: Id, result: Result<(), Fault>) {
        let page = self.pages.borrow_mut().insert(id, Page::Finished(result));
        match page {
            Some(Page::Ongoing { answer, .. }) => answer(result),
            _ => unreachable!("a snapshot ends once"),
        }
    }

    async fn create(&self, snapshot: Snapshot) {
        let recovery = self.studio.recovery();
        let id = snapshot.id;
        match self.studio.switch_distribution(Switch::Off, id) {
            Consent::Refused => {
                let kind = c"SnapDDSetDDEnabledFailedInMemoryCheck";
                self.studio.report(Event::info(kind).detail(c"SnapUID", id));
                self.finish(id, Err(Fault::genuine(OPERATION_FAILED)));
            }
            Consent::Granted => {
                let mut truce = Truce {
                    studio: self.studio.clone(),
                    snapshot: snapshot.clone(),
                    pause: Pause::Lasting,
                };
                let ending = self.ending(recovery, &snapshot).await;
                self.record(&snapshot, ending);
                truce.end();
            }
        }
    }

    async fn ending(&self, recovery: Operation<()>, snapshot: &Snapshot) -> Ending {
        let job = Job::start(shoot(self.studio.clone(), snapshot.clone()));
        let longest = self.studio.rules().longest;
        let patience = self.studio.pause(longest, Priority::DEFAULT_DELAY);
        let working = select(job.outcome(), patience).map(|first| match first {
            Either::Left((outcome, _)) => Ending::Shot(outcome),
            Either::Right(_) => Ending::Overdue,
        });
        match select(recovery, working).await {
            Either::Left(_) => Ending::Recovered,
            Either::Right((ending, _)) => ending,
        }
    }

    fn record(&self, snapshot: &Snapshot, ending: Ending) {
        let (event, result) = match ending {
            Ending::Recovered => (
                about(c"SnapDDCreateDBInfoChanged", snapshot),
                Err(Fault::genuine(SNAPSHOT_DURING_RECOVERY)),
            ),
            Ending::Shot(Ok(())) => (about(c"SnapDDCreateSuccess", snapshot), Ok(())),
            Ending::Shot(Err(fault)) => (
                about(c"SnapDDCreateError", snapshot).because(fault),
                Err(fault),
            ),
            Ending::Overdue => (
                about(c"SnapDDCreateTimedOut", snapshot),
                Err(Fault::genuine(TIMED_OUT)),
            ),
        };
        self.studio.report(event);
        self.finish(snapshot.id, result);
    }
}
