use std::{cell::Cell, pin::pin, rc::Rc};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    promise::Promised,
    shared::Shared,
    trigger::Watched,
};
use futures::future::{Either, select};

use crate::{
    ask::Reply,
    election::Visiting,
    identity::Identity,
    leader::Leader,
    office::{Audience, Bulletin, Office, Visitor},
};

const STUCK: Fault = Fault::genuine(ErrorCode::FAILED_TO_PROGRESS);
const UNINFORMED: Fault = Fault::genuine(ErrorCode::DEFAULT_ERROR_OR);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Attendance {
    #[default]
    Empty,
    Occupied,
}

#[derive(Default)]
struct Lobby {
    visitors: Cell<usize>,
    attendance: Watched<Attendance>,
}

impl Lobby {
    fn enter(&self) {
        self.visitors.set(self.visitors.get() + 1);
        self.attendance.set(Attendance::Occupied);
    }

    fn leave(&self) {
        self.visitors.set(self.visitors.get() - 1);
        if self.visitors.get() == 0 {
            self.attendance.set(Attendance::Empty);
        }
    }
}

pub struct Contact {
    patience: f64,
    latest: Watched<f64>,
}

impl Contact {
    pub fn starting(now: f64, patience: f64) -> Self {
        Self {
            patience,
            latest: Watched::new(now),
        }
    }

    pub fn confirm(&self, now: f64) {
        self.latest.set(now);
    }

    pub fn close(&self) {
        self.latest.abandon(Fault::ABANDONED);
    }

    async fn lost(&self, host: &impl Host) -> Result<(), Fault> {
        let mut silence = Silence::Broken;
        while silence == Silence::Broken {
            let deadline = self.latest.get() + self.patience;
            let remaining = (deadline - host.now()).max(0.0);
            let elapsed = host.pause(remaining, Priority::DEFAULT_DELAY);
            silence = match select(elapsed, self.latest.next_change()).await {
                Either::Left((elapsed, _)) => elapsed.map(|()| Silence::Complete)?,
                Either::Right((confirmed, _)) => confirmed.map(|()| Silence::Broken)?,
            };
        }
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Silence {
    Broken,
    Complete,
}

enum Farewell {
    Informed,
    Stuck,
    Uninformed,
}

enum Watch {
    Waiting,
    Finished,
}

pub struct Visits<O: Office> {
    office: O,
    audience: O::Audience,
    lobby: Lobby,
    contact: Contact,
    interval: f64,
}

impl<O: Office> Visits<O> {
    pub fn new(office: O, contact: Contact, interval: f64) -> Rc<Self> {
        Rc::new(Self {
            audience: office.audience(),
            office,
            lobby: Lobby::default(),
            contact,
            interval,
        })
    }

    pub fn audience(&self) -> &O::Audience {
        &self.audience
    }

    pub fn contact(&self) -> &Contact {
        &self.contact
    }

    pub fn attendance(&self) -> Attendance {
        self.lobby.attendance.get()
    }

    pub fn next_attendance(&self) -> Promised<()> {
        self.lobby.attendance.next_change()
    }

    pub fn has_news_beyond(&self, known: Identity) -> bool {
        match self.audience.bulletin() {
            Bulletin::Current(bulletin) => bulletin != known,
            Bulletin::Unwritten | Bulletin::Redirection => false,
        }
    }

    pub fn leader_unknown_to(&self, known: Identity) -> Option<Leader> {
        self.audience
            .leader()
            .filter(|leader| leader.change != known)
    }

    pub async fn receive(
        self: Rc<Self>,
        known: Identity,
        visitor: Visiting<O>,
    ) -> Result<(), Fault> {
        let silence = Shared::launch(self.clone().silence());
        self.lobby.enter();
        self.audience.admit(&visitor);
        let farewell = self.farewell(known, silence.promised()).await?;
        self.audience.dismiss(&visitor);
        match farewell {
            Farewell::Informed => self.audience.inform(visitor),
            Farewell::Stuck => visitor.refuse(STUCK),
            Farewell::Uninformed => visitor.refuse(UNINFORMED),
        }
        self.lobby.leave();
        Ok(())
    }

    pub async fn inquire(
        self: Rc<Self>,
        known: Identity,
        reply: Reply<Option<Leader>>,
    ) -> Result<(), Fault> {
        self.lobby.enter();
        let mut watch = self.watch(known);
        while let Watch::Waiting = watch {
            let elected = self.audience.next_leader();
            let patience = self.patience();
            watch = match select(elected, patience).await {
                Either::Left((elected, _)) => elected.map(|()| self.watch(known))?,
                Either::Right((elapsed, _)) => elapsed.map(|()| Watch::Finished)?,
            };
        }
        reply.answer(self.audience.leader());
        self.lobby.leave();
        Ok(())
    }

    fn patience(&self) -> Operation<()> {
        self.office
            .host()
            .pause_about(self.interval, Priority::DEFAULT_DELAY)
    }

    fn watch(&self, known: Identity) -> Watch {
        self.leader_unknown_to(known)
            .map_or(Watch::Waiting, |_| Watch::Finished)
    }

    async fn silence(self: Rc<Self>) -> Result<(), Fault> {
        self.contact.lost(self.office.host()).await
    }

    async fn farewell(
        &self,
        known: Identity,
        mut silence: Promised<()>,
    ) -> Result<Farewell, Fault> {
        let mut farewell = match self.audience.bulletin() {
            Bulletin::Redirection => Some(Farewell::Uninformed),
            Bulletin::Unwritten | Bulletin::Current(_) => None,
        };
        while farewell.is_none() {
            let news = pin!(async { select(self.audience.next_bulletin(), self.patience()).await });
            farewell = match select(&mut silence, news).await {
                Either::Left((silence, _)) => silence.map(|()| Some(Farewell::Stuck))?,
                Either::Right((Either::Left((news, _)), _)) => {
                    news.map(|()| self.informed(known))?
                }
                Either::Right((Either::Right((elapsed, _)), _)) => {
                    elapsed.map(|()| Some(self.dismissed()))?
                }
            };
        }
        Ok(farewell.unwrap_or(Farewell::Uninformed))
    }

    fn informed(&self, known: Identity) -> Option<Farewell> {
        match self.audience.bulletin() {
            Bulletin::Unwritten => None,
            Bulletin::Current(bulletin) => (bulletin != known).then_some(Farewell::Informed),
            Bulletin::Redirection => Some(Farewell::Informed),
        }
    }

    fn dismissed(&self) -> Farewell {
        match self.audience.bulletin() {
            Bulletin::Unwritten => Farewell::Uninformed,
            Bulletin::Current(_) | Bulletin::Redirection => Farewell::Informed,
        }
    }
}
