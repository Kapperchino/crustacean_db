use std::{cell::Cell, future::pending, rc::Rc};

use bytes::Bytes;
use crustacean_runtime::{
    crew::Crew,
    event::{Event, Severity},
    fault::Fault,
    host::Host,
    priority::Priority,
    witness::witnessed,
};
use futures::future::{Either, select};

use super::{
    applier::{Applier, ApplierLetter},
    batch_requests::{Circular, RequestKnobs, Requests},
    candidate::{Candidate, Standing},
    controller::{Controller, Fleet, SampleLetter},
    duty::{Mailbox, WAITING},
    loader::{Loader, LoaderLetter, Shipping},
    role::{Novelty, Reply, Surroundings, Title, answer_heartbeat},
};
use crate::{actor::Actor, database::Database, trace::unsigned, uid::Uid};

const ENLISTING_SECONDS: f64 = 10.0;
const LIVENESS_SECONDS: f64 = 60.0;
const SLOW_SECONDS: f64 = 0.050;
const SLOW_ODDS: f64 = 0.01;

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct WorkerKnobs {
    pub failure_seconds: i64,
    pub heartbeat_seconds: i64,
    pub sampled_percent: f64,
    pub loaders: i64,
    pub appliers: i64,
    pub transaction_bytes: f64,
    pub batch_bytes: f64,
    pub election_seconds: f64,
    pub requests: RequestKnobs,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Offer {
    pub title: Title,
    pub position: i32,
}

pub enum WorkerLetter<I> {
    Heartbeat(Reply<Novelty>),
    Recruit(I),
    Terminate,
}

impl<I> WorkerLetter<I> {
    fn topic(&self) -> &'static str {
        match self {
            Self::Heartbeat(_) => "heartbeat",
            Self::Recruit(_) => "recruitRole",
            Self::Terminate => "terminateWorker",
        }
    }
}

pub struct Post<R, M> {
    pub role: R,
    pub mail: M,
}

pub trait Barracks: Clone + 'static {
    type Host: Host;
    type Database: Database;
    type Invitation: 'static;
    type Mail: Mailbox<Letter = WorkerLetter<Self::Invitation>>;
    type Loading: Shipping;
    type LoaderMail: Mailbox<Letter = LoaderLetter<<Self::Loading as Shipping>::Origin>>;
    type Applying: Surroundings;
    type ApplierMail: Mailbox<Letter = ApplierLetter>;
    type Fleet: Fleet;
    type SampleMail: Mailbox<Letter = SampleLetter>;
    type Greetings: Requests;

    fn host(&self) -> &Self::Host;
    fn id(&self) -> Uid;
    fn protect(&self);
    fn candidate(&self) -> Candidate<Self::Host, Self::Database>;
    fn expect_leader(&self);
    fn recognize(&self, stored: &Bytes) -> Result<Uid, Fault>;
    fn enlist(&self, stored: &Bytes) -> Result<(), Fault>;
    fn greetings(&self) -> Self::Greetings;
    fn command(&self) -> Post<Controller<Self::Fleet>, Self::SampleMail>;
    fn mail(&self) -> Self::Mail;
    fn offer(&self, invitation: &Self::Invitation) -> Offer;
    fn describe(&self, invitation: &Self::Invitation) -> String;
    fn hire_loader(
        &self,
        invitation: &Self::Invitation,
    ) -> Post<Loader<Self::Loading>, Self::LoaderMail>;
    fn hire_applier(
        &self,
        invitation: &Self::Invitation,
    ) -> Post<Applier<Self::Applying>, Self::ApplierMail>;
    fn accept(&self, invitation: Self::Invitation, novelty: Novelty);
}

struct Farewell<B: Barracks>(B);

impl<B: Barracks> Drop for Farewell<B> {
    fn drop(&mut self) {
        let id = self.0.id().to_string();
        let event = unsigned(Severity::Info, c"RestoreWorkerDataDeleted");
        self.0.host().report(event.detail(c"WorkerID", id.clone()));
        println!("[Exit] Worker:{id} RestoreWorkerData is deleted");
    }
}

pub async fn work<B: Barracks>(barracks: B, knobs: WorkerKnobs) -> Result<(), Fault> {
    let _farewell = Farewell(barracks.clone());
    barracks.protect();
    let host = barracks.host();
    host.report(
        Event::info(c"FastRestoreWorkerKnobs")
            .detail(c"FailureTimeout", knobs.failure_seconds)
            .detail(c"HeartBeat", knobs.heartbeat_seconds)
            .detail(c"SamplePercentage", knobs.sampled_percent)
            .detail(c"NumLoaders", knobs.loaders)
            .detail(c"NumAppliers", knobs.appliers)
            .detail(c"TxnBatchSize", knobs.transaction_bytes)
            .detail(c"VersionBatchSize", knobs.batch_bytes),
    );
    barracks.candidate().wait_for_orders().await?;
    barracks.expect_leader();
    let recognize = |stored: &Bytes| barracks.recognize(stored);
    let standing = barracks.candidate();
    let standing = standing.stand(knobs.election_seconds, recognize).await?;
    host.report(Event::info(c"FastRestoreWorker").detail(c"LeaderElection", "WaitForLeader"));
    match standing {
        Standing::Leader => lead(barracks.clone(), knobs).await,
        Standing::Follower => follow(barracks.clone()).await,
    }
}

async fn lead<B: Barracks>(barracks: B, knobs: WorkerKnobs) -> Result<(), Fault> {
    let host = barracks.host();
    let expected = knobs.loaders + knobs.appliers;
    let event =
        || unsigned(Severity::Info, c"FastRestoreWorker").detail(c"Controller", barracks.id());
    host.report(event().detail(c"WaitForRestoreWorkerInterfaces", expected));
    host.pause(ENLISTING_SECONDS, Priority::DEFAULT_DELAY)
        .await?;
    host.report(event().detail(c"CollectRestoreWorkerInterfaces", expected));
    let gathering = barracks.candidate();
    gathering
        .gather(expected as usize, |stored| barracks.enlist(stored))
        .await?;
    let liveness = Actor::launch(watch_workers(barracks.clone(), knobs.requests));
    let Post { role, mail } = barracks.command();
    let controller = Rc::new(role);
    let commanded = Actor::launch(async move {
        let _sampling = Actor::launch(controller.clone().hear_samples(mail));
        controller.serve().await
    });
    select(commanded, liveness).await.factor_first().0
}

async fn watch_workers<B: Barracks>(barracks: B, knobs: RequestKnobs) -> Result<(), Fault> {
    loop {
        let circular = Circular {
            host: barracks.host(),
            knobs,
            requests: barracks.greetings(),
        };
        match circular.requests.count() {
            0 => Err(Fault::violated("a leader has workers"))?,
            _ => circular.deliver().await?,
        }
        drop(circular);
        barracks
            .host()
            .pause(LIVENESS_SECONDS, Priority::DEFAULT_DELAY)
            .await?;
    }
}

enum Answer {
    Given,
    Dismissed(Actor<()>),
    Left,
}

enum Turn {
    Next,
    Over,
}

async fn follow<B: Barracks>(barracks: B) -> Result<(), Fault> {
    let host = barracks.host();
    let mail = barracks.mail();
    let desk = Desk {
        barracks: barracks.clone(),
        crew: Crew::default(),
        employment: Cell::new(None),
    };
    let mut retirement: Option<Actor<()>> = None;
    let mut turn = Turn::Next;
    let mut last = 0.0;
    while let Turn::Next = turn {
        let now = host.now();
        desk.notice_delay(now - last);
        last = now;
        let topic = Cell::new(WAITING);
        let complain = |fault| {
            host.report(
                unsigned(Severity::Warning, c"FastRestoreWorkerError")
                    .because(fault)
                    .detail(c"RequestType", topic.get()),
            );
        };
        let served = witnessed(complain, async {
            let retired = async {
                match retirement.as_mut() {
                    Some(retirement) => retirement.await,
                    None => pending().await,
                }
            };
            match select(mail.next(), Box::pin(retired)).await {
                Either::Left((letter, _)) => {
                    let letter = letter?;
                    topic.set(letter.topic());
                    desk.answer(letter)
                }
                Either::Right((retired, _)) => {
                    retired?;
                    host.report(Event::info(c"FastRestoreWorkerCoreExitRole"));
                    Ok(Answer::Left)
                }
            }
        })
        .await;
        turn = match served {
            Ok(Answer::Given) => Turn::Next,
            Ok(Answer::Dismissed(work)) => {
                retirement = Some(work);
                Turn::Next
            }
            Ok(Answer::Left) | Err(_) => Turn::Over,
        };
    }
    Ok(())
}

struct Desk<B: Barracks> {
    barracks: B,
    crew: Crew,
    employment: Cell<Option<Title>>,
}

impl<B: Barracks> Desk<B> {
    fn notice_delay(&self, elapsed: f64) {
        let host = self.barracks.host();
        if elapsed > SLOW_SECONDS && host.uniform() < SLOW_ODDS {
            let id = self.barracks.id();
            host.report(
                unsigned(Severity::Warning, c"SlowRestoreWorkerLoopx100")
                    .detail(c"NodeDesc", format!("RestoreWorker workerID:{id}"))
                    .detail(c"Elapsed", elapsed),
            );
        }
    }

    fn answer(&self, letter: WorkerLetter<B::Invitation>) -> Result<Answer, Fault> {
        match letter {
            WorkerLetter::Heartbeat(reply) => {
                let host = self.barracks.host().clone();
                self.crew
                    .add(async move { answer_heartbeat(&host, reply).await });
                Ok(Answer::Given)
            }
            WorkerLetter::Recruit(invitation) => {
                self.recruit(invitation)?;
                Ok(Answer::Given)
            }
            WorkerLetter::Terminate => {
                let retired = self.barracks.candidate().retire();
                Ok(Answer::Dismissed(Actor::launch(retired)))
            }
        }
    }

    fn recruit(&self, invitation: B::Invitation) -> Result<(), Fault> {
        let barracks = &self.barracks;
        let Offer { title, position } = barracks.offer(&invitation);
        let welcome = |name| {
            let event = unsigned(Severity::Info, c"FastRestoreWorker");
            barracks
                .host()
                .report(event.detail(name, i64::from(position)));
        };
        match (self.employment.get(), title) {
            (Some(Title::Loader), Title::Applier | Title::Controller) => {
                Err(Fault::violated("a loader is recruited as a loader again"))?;
            }
            (Some(_), _) => barracks.accept(invitation, Novelty::Repeated),
            (None, Title::Loader) => {
                let Post { role, mail } = barracks.hire_loader(&invitation);
                self.employment.set(Some(title));
                self.crew.add(role.serve(mail));
                welcome(c"RecruitedLoaderNodeIndex");
                barracks.accept(invitation, Novelty::New);
            }
            (None, Title::Applier) => {
                let Post { role, mail } = barracks.hire_applier(&invitation);
                self.employment.set(Some(title));
                self.crew.add(role.serve(mail));
                welcome(c"RecruitedApplierNodeIndex");
                barracks.accept(invitation, Novelty::New);
            }
            (None, Title::Controller) => {
                let kind = c"FastRestoreWorkerHandleRecruitRoleRequestUnknownRole";
                barracks.host().report(
                    unsigned(Severity::Error, kind)
                        .detail(c"Request", barracks.describe(&invitation)),
                );
            }
        }
        Ok(())
    }
}
