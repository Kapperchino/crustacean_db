#![allow(dead_code)]

#[path = "../../../coordination/tests/town/mod.rs"]
pub mod town;

use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_configuration::{
    dialect::Dialect,
    enrolment::BroadcastRequest,
    follower::FollowerRequest,
    generation::Generation,
    key::ConfigKey,
    mutation::{Annotation, Change, Knob, Mutation},
    node::Node,
    station::{Station, Tally},
    transactions::{Commit, Opening, Session, TransactionRequest},
};
use crustacean_coordination::{
    ask::{Ask, Reply},
    codec::Coded,
};
use crustacean_core::version::Version;
use crustacean_runtime::{fault::Fault, promise::Promise, promise::Promised, tasks::TaskId};
use futures::{
    StreamExt,
    channel::mpsc::{UnboundedReceiver, UnboundedSender, unbounded},
};

use town::{BROKEN, Cabinet, Town};

pub const COORDINATORS: u64 = 77;

pub fn knob(text: String) -> Knob {
    let text = Bytes::from(text);
    Knob {
        document: text.clone(),
        text,
    }
}

pub fn mutation(key: ConfigKey, change: Change) -> Mutation {
    let mut document = key.encoded();
    let value = match &change {
        Change::Set(knob) => Some(knob.document.clone()),
        Change::Clear => None,
    };
    value.write(&mut document);
    Mutation {
        key,
        change,
        document: document.into(),
    }
}

pub fn some_key(town: &Town) -> ConfigKey {
    ConfigKey {
        class: [None, Some("rack"), Some("zone")][town.below(3) as usize].map(Bytes::from),
        knob: Bytes::from(format!("knob-{}", town.below(4))),
    }
}

pub fn some_mutation(town: &Town) -> Mutation {
    let change = match town.one_in(3) {
        true => Change::Clear,
        false => Change::Set(knob(town.below(1000).to_string())),
    };
    mutation(some_key(town), change)
}

pub fn annotation(town: &Town) -> Annotation {
    Annotation {
        timestamp: crustacean_runtime::host::Host::now(town),
        description: Bytes::from(town.below(100).to_string()),
    }
}

pub struct Post {
    town: Town,
    cabinet: Cabinet,
    tallies: RefCell<Vec<Tally>>,
}

impl Dialect for Post {
    fn knob(&self, document: Bytes) -> Result<Knob, Fault> {
        Ok(Knob {
            text: document.clone(),
            document,
        })
    }
}

impl Station for Post {
    type Host = Town;
    type Store = Cabinet;

    fn host(&self) -> &Town {
        &self.town
    }

    fn store(&self) -> &Cabinet {
        &self.cabinet
    }

    fn mutation(&self, document: Bytes) -> Result<Mutation, Fault> {
        let mut contents = document;
        let key = ConfigKey::read(&mut contents)?;
        let value: Option<Bytes> = Option::read(&mut contents)?;
        let change = value.map(|document| self.knob(document)).transpose()?;
        Ok(mutation(key, change.map_or(Change::Clear, Change::Set)))
    }

    fn count(&self, tally: Tally) {
        self.tallies.borrow_mut().push(tally);
    }
}

pub fn asked<Q, A: Clone + 'static>(question: Q) -> (Ask<Q, A>, Promised<A>) {
    let promise = Promise::default();
    let promised = promise.promised();
    let unanswered = Unanswered(promise);
    let reply = Reply::new(move |answer| unanswered.0.settle(answer));
    (Ask { question, reply }, promised)
}

struct Unanswered<A>(Promise<A>);

impl<A> Drop for Unanswered<A> {
    fn drop(&mut self) {
        self.0.settle(Err(BROKEN));
    }
}

#[derive(Clone)]
pub struct Doors {
    pub broadcasts: UnboundedSender<BroadcastRequest>,
    pub transactions: UnboundedSender<TransactionRequest>,
    pub follows: UnboundedSender<FollowerRequest>,
    pub compactions: UnboundedSender<Ask<i64, ()>>,
}

pub fn arrivals<R: 'static>(
    receiver: UnboundedReceiver<R>,
) -> impl futures::Stream<Item = Result<R, Fault>> + Unpin + 'static {
    receiver.map(Ok)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Service {
    Whole,
    Enrolled,
    Doomed,
}

#[derive(Clone)]
pub struct Premises {
    pub town: Town,
    pub cabinet: Cabinet,
    pub failures: Rc<RefCell<Vec<Fault>>>,
    open: Rc<RefCell<Option<Opened>>>,
    service: Service,
}

struct Opened {
    doors: Doors,
    tasks: Vec<TaskId>,
}

impl Drop for Opened {
    fn drop(&mut self) {
        self.tasks.drain(..).for_each(TaskId::cancel);
    }
}

impl Premises {
    pub fn opened(town: &Town, service: Service) -> Self {
        let premises = Self {
            town: town.clone(),
            cabinet: Cabinet::new(town.clone()),
            failures: Rc::default(),
            open: Rc::default(),
            service,
        };
        premises.open();
        premises
    }

    pub fn open(&self) {
        let node = Node::new(Post {
            town: self.town.clone(),
            cabinet: self.cabinet.clone(),
            tallies: RefCell::default(),
        });
        let (broadcasts, broadcasting) = unbounded();
        let (transactions, transacting) = unbounded();
        let (follows, following) = unbounded();
        let (compactions, compacting) = unbounded();
        let run = |work: futures::future::LocalBoxFuture<'static, Result<(), Fault>>| {
            let (service, failures) = (self.service, self.failures.clone());
            TaskId::detach(Box::pin(async move {
                let ended = work.await;
                assert!(
                    service == Service::Doomed || ended.is_ok(),
                    "a node serves without failing"
                );
                failures.borrow_mut().extend(ended.err());
            }))
        };
        let tasks = match self.service {
            Service::Whole => vec![run(Box::pin(node.serve(
                arrivals(broadcasting),
                arrivals(transacting),
                arrivals(following),
                arrivals(compacting),
            )))],
            Service::Enrolled | Service::Doomed => vec![
                run(Box::pin(
                    node.clone().serve_broadcasts(arrivals(broadcasting)),
                )),
                run(Box::pin(
                    node.clone().serve_transactions(arrivals(transacting)),
                )),
                run(Box::pin(
                    node.serve_follower(arrivals(following), arrivals(compacting)),
                )),
            ],
        };
        *self.open.borrow_mut() = Some(Opened {
            doors: Doors {
                broadcasts,
                transactions,
                follows,
                compactions,
            },
            tasks,
        });
    }

    pub fn close(&self) {
        let opened = self.open.borrow_mut().take();
        self.cabinet.crash();
        drop(opened);
    }

    pub fn demolish(&self) {
        let opened = self.open.borrow_mut().take();
        drop(opened);
        self.cabinet.demolish();
    }

    pub fn lose_everything(&self) {
        self.close();
        self.cabinet.burn();
        self.open();
    }

    pub fn knock<Q, A: Clone + 'static>(
        &self,
        question: Q,
        enter: impl FnOnce(&Doors, Ask<Q, A>),
    ) -> Promised<A> {
        let (ask, answer) = asked(question);
        let doors = self
            .open
            .borrow()
            .as_ref()
            .map(|opened| opened.doors.clone());
        match doors {
            Some(doors) => enter(&doors, ask),
            None => ask.reply.refuse(BROKEN),
        }
        answer
    }

    pub fn follow<Q, A: Clone + 'static>(
        &self,
        question: Q,
        request: fn(Ask<Q, A>) -> FollowerRequest,
    ) -> Promised<A> {
        self.knock(question, |doors, ask| {
            drop(doors.follows.unbounded_send(request(ask)));
        })
    }

    pub fn transact<Q, A: Clone + 'static>(
        &self,
        question: Q,
        request: fn(Ask<Q, A>) -> TransactionRequest,
    ) -> Promised<A> {
        self.knock(question, |doors, ask| {
            drop(doors.transactions.unbounded_send(request(ask)));
        })
    }

    pub fn broadcast<Q, A: Clone + 'static>(
        &self,
        question: Q,
        request: fn(Ask<Q, A>) -> BroadcastRequest,
    ) -> Promised<A> {
        self.knock(question, |doors, ask| {
            drop(doors.broadcasts.unbounded_send(request(ask)));
        })
    }

    pub fn compact(&self, version: Version) -> Promised<()> {
        self.knock(version.0, |doors, ask| {
            drop(doors.compactions.unbounded_send(ask));
        })
    }

    pub fn begin(&self, coordinators: u64, seen: Option<Version>) -> Promised<Generation> {
        let opening = Opening { coordinators, seen };
        self.transact(opening, TransactionRequest::Open)
    }

    pub fn commit(&self, session: Session, mutations: Vec<Mutation>) -> Promised<()> {
        let commit = Commit {
            session,
            mutations,
            annotation: annotation(&self.town),
        };
        self.transact(commit, TransactionRequest::Commit)
    }
}
