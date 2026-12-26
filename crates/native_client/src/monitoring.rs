use std::{
    convert::Infallible,
    future::poll_fn,
    task::{Context, Poll},
};

use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    tasks::{awaited, checkpoint},
};
use futures::{
    FutureExt,
    future::{Either, pending, select},
};

use crate::connection::{Rotation, Round};

const TRANSIENT: f64 = 300.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Nomination {
    Unchanged,
    Changed,
    Forwarded,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Election {
    Undecided,
    Forwarded,
    Elected,
}

pub trait Electorate: Host {
    fn coordinators(&self) -> usize;
    fn ask(&self, coordinator: usize) -> Operation<()>;
    fn adopt(&self, coordinator: usize) -> Nomination;
    fn companion(&self) -> Option<Operation<()>>;
    fn judge(&self) -> Result<Election, Fault>;
    fn keep_connection(&self) -> Option<Operation<()>>;
    fn proclaim(&self);
}

enum Stage {
    Listening,
    KeepingConnection(Operation<()>),
    Moved,
}

enum Event {
    ConnectionKept,
    Answered(usize),
}

struct Assembly<E> {
    electorate: E,
    asked: Vec<Operation<()>>,
    companion: Operation<()>,
}

impl<E: Electorate> Assembly<E> {
    fn new(electorate: E) -> Self {
        let asked = (0..electorate.coordinators())
            .map(|coordinator| electorate.ask(coordinator))
            .collect();
        let companion = electorate
            .companion()
            .unwrap_or_else(|| pending().boxed_local());
        Self {
            electorate,
            asked,
            companion,
        }
    }

    fn judged(&self) -> Result<Stage, Fault> {
        match self.electorate.judge()? {
            Election::Undecided => Ok(Stage::Listening),
            Election::Forwarded => Ok(Stage::Moved),
            Election::Elected => match self.electorate.keep_connection() {
                None => {
                    self.electorate.proclaim();
                    Ok(Stage::Listening)
                }
                Some(mut keeping) => match keeping.as_mut().now_or_never() {
                    None => Ok(Stage::KeepingConnection(keeping)),
                    Some(kept) => kept.map(|()| self.connected()),
                },
            },
        }
    }

    fn connected(&self) -> Stage {
        self.electorate.proclaim();
        Stage::Listening
    }

    fn answered(&mut self, context: &mut Context<'_>) -> Option<Result<Event, Fault>> {
        self.asked.iter_mut().enumerate().find_map(|(at, asked)| {
            polled(asked, context).map(|answered| answered.map(|()| Event::Answered(at)))
        })
    }

    async fn event(&mut self, stage: &mut Stage) -> Result<Event, Fault> {
        poll_fn(|context| {
            let kept = match stage {
                Stage::KeepingConnection(keeping) => polled(keeping, context),
                Stage::Listening | Stage::Moved => None,
            };
            kept.or_else(|| polled(&mut self.companion, context))
                .map(|kept| kept.map(|()| Event::ConnectionKept))
                .or_else(|| self.answered(context))
                .map_or(Poll::Pending, Poll::Ready)
        })
        .await
    }

    async fn heard(&mut self, coordinator: usize, stage: Stage) -> Result<Stage, Fault> {
        let nomination = self.electorate.adopt(coordinator);
        let stage = match (nomination, stage) {
            (Nomination::Changed | Nomination::Forwarded, Stage::Listening) => self.judged()?,
            (_, stage) => stage,
        };
        checkpoint().await;
        self.asked[coordinator] = match (nomination, &stage) {
            (Nomination::Forwarded, _) | (_, Stage::Moved) => pending().boxed_local(),
            _ => self.electorate.ask(coordinator),
        };
        Ok(stage)
    }
}

fn polled<T>(operation: &mut Operation<T>, context: &mut Context<'_>) -> Option<Result<T, Fault>> {
    match operation.poll_unpin(context) {
        Poll::Ready(outcome) => Some(outcome),
        Poll::Pending => None,
    }
}

pub async fn watch_election(electorate: impl Electorate) -> Result<(), Fault> {
    let mut assembly = Assembly::new(electorate);
    let mut stage = assembly.judged()?;
    while !matches!(stage, Stage::Moved) {
        stage = match assembly.event(&mut stage).await? {
            Event::ConnectionKept => assembly.connected(),
            Event::Answered(coordinator) => assembly.heard(coordinator, stage).await?,
        };
        checkpoint().await;
    }
    Ok(())
}

pub trait Follower: Host {
    fn is_led(&self) -> bool;
    fn leader_changed(&self) -> Operation<()>;
    fn renew_request(&self);
    fn reuse_request(&self);
    fn ask(&self) -> Operation<()>;
    fn adopt(&self);
}

pub async fn follow_leader(follower: impl Follower, longest_age: f64) -> Result<Infallible, Fault> {
    while !follower.is_led() {
        follower.leader_changed().await?;
    }
    let mut renewed = follower.now();
    follower.renew_request();
    loop {
        match follower.now() - renewed > longest_age {
            true => {
                renewed = follower.now();
                follower.renew_request();
            }
            false => follower.reuse_request(),
        }
        let asked = follower.ask();
        match select(asked, follower.leader_changed()).await {
            Either::Left((answered, _)) => answered.map(|()| follower.adopt()),
            Either::Right((changed, _)) => changed,
        }?;
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Staleness {
    Recent,
    Lasting,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Reply {
    Forwarded,
    Informed,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reach {
    Possible,
    Exhausted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum File {
    Current,
    Stale,
    Replaced,
}

pub trait Registrant: Host {
    fn coordinators(&self) -> usize;
    fn prepare(&self, coordinator: usize);
    fn compare_file(&self) -> Option<Operation<bool>>;
    fn stored_coordinators(&self) -> usize;
    fn adopt_file(&self) -> Operation<()>;
    fn report_stale_file(&self, staleness: Staleness);
    fn ask(&self) -> Operation<()>;
    fn hear(&self) -> Result<Reply, Fault>;
    fn keep_connection(&self) -> Option<Operation<()>>;
    fn proclaim(&self);
}

async fn file(registrant: &impl Registrant, reach: Reach) -> Result<File, Fault> {
    let is_current = match registrant.compare_file() {
        Some(comparing) => awaited(comparing).await?,
        None => true,
    };
    Ok(match (is_current, reach) {
        (true, _) => File::Current,
        (false, Reach::Exhausted) if registrant.stored_coordinators() > 0 => File::Replaced,
        (false, _) => File::Stale,
    })
}

#[derive(Clone, Copy, Debug)]
struct Registration {
    rotation: Rotation,
    reach: Reach,
    stale_since: Option<f64>,
    reconnection_delay: f64,
}

impl Registration {
    fn new(reconnection_delay: f64) -> Self {
        Self {
            rotation: Rotation {
                current: 0,
                connected: 0,
            },
            reach: Reach::Possible,
            stale_since: None,
            reconnection_delay,
        }
    }

    fn staleness(&mut self, now: f64) -> Staleness {
        let since = *self.stale_since.get_or_insert(now);
        match now - since > TRANSIENT {
            true => Staleness::Lasting,
            false => Staleness::Recent,
        }
    }

    async fn attempt(&mut self, registrant: &impl Registrant) -> Result<Reply, Fault> {
        registrant.ask().await?;
        let reply = registrant.hear()?;
        match reply {
            Reply::Forwarded => {}
            Reply::Informed => {
                if let Some(keeping) = registrant.keep_connection() {
                    keeping.await?;
                }
                registrant.proclaim();
                self.rotation.succeed();
                self.reach = Reach::Possible;
            }
            Reply::Failed => {
                if self.rotation.advance(registrant.coordinators()) == Round::Exhausted {
                    self.reach = Reach::Exhausted;
                    registrant
                        .pause(self.reconnection_delay, Priority::DEFAULT_DELAY)
                        .await?;
                }
            }
        }
        Ok(reply)
    }
}

pub async fn register(registrant: impl Registrant, reconnection_delay: f64) -> Result<(), Fault> {
    let mut registration = Registration::new(reconnection_delay);
    let mut reply = Reply::Failed;
    while reply != Reply::Forwarded {
        registrant.prepare(registration.rotation.current);
        reply = match file(&registrant, registration.reach).await? {
            File::Replaced => registrant.adopt_file().await.map(|()| Reply::Forwarded),
            File::Current => {
                registration.stale_since = None;
                registration.attempt(&registrant).await
            }
            File::Stale => {
                registrant.report_stale_file(registration.staleness(registrant.now()));
                registration.attempt(&registrant).await
            }
        }?;
    }
    Ok(())
}
