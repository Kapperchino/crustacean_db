#![allow(dead_code)]

#[path = "../post/mod.rs"]
pub mod post;

use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_configuration::{
    enrolment::{BroadcastRequest, Readiness},
    follower::{Contents, FollowerRequest, Rollforward, Snapshot, Standing, Wanted},
    followers::{Errand, Followers, Party},
    generation::Generation,
    key::ConfigKey,
    mutation::{Change, Changes, Mutation, Versioned},
    transactions::Session,
};
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    promise::Promised,
    tasks::TaskId,
};
use futures::future::{Either, join_all, pending, ready, select};
use post::{COORDINATORS, Premises, Service, knob, mutation, town::Town};

pub const TIMED_OUT: Fault = Fault::genuine(ErrorCode::TIMED_OUT);
pub const SLOWEST_LETTER: f64 = 0.1;
pub const PATIENCE: f64 = 2.0;

#[derive(Clone)]
pub struct Council {
    pub town: Town,
    pub nodes: Rc<[Premises]>,
    pub coordinators: u64,
}

impl Council {
    pub fn seated(town: &Town, members: usize) -> Self {
        let council = Self::founded(town, members, Service::Whole, COORDINATORS);
        council.admit_all();
        council
    }

    pub fn founded(town: &Town, members: usize, service: Service, coordinators: u64) -> Self {
        Self {
            town: town.clone(),
            nodes: (0..members)
                .map(|_| Premises::opened(town, service))
                .collect(),
            coordinators,
        }
    }

    pub fn admit_all(&self) {
        (0..self.nodes.len()).for_each(|member| self.admit(member));
    }

    pub fn admit(&self, member: usize) {
        drop(self.nodes[member].broadcast(
            Readiness {
                coordinators: self.coordinators,
                snapshot: Snapshot::default(),
                version: Version(-1),
                live: Version(-1),
            },
            BroadcastRequest::Ready,
        ));
    }

    pub fn majority(&self) -> usize {
        self.nodes.len() / 2 + 1
    }

    pub fn carry<A: Clone + 'static>(
        &self,
        member: usize,
        send: impl FnOnce(&Premises) -> Promised<A> + 'static,
    ) -> Operation<A> {
        let answer = self.deliver(member, send);
        match self.town.one_in(40) {
            true => Box::pin(async move {
                drop(answer.await);
                pending().await
            }),
            false => answer,
        }
    }

    pub fn deliver<A: Clone + 'static>(
        &self,
        member: usize,
        send: impl FnOnce(&Premises) -> Promised<A> + 'static,
    ) -> Operation<A> {
        let (town, node) = (self.town.clone(), self.nodes[member].clone());
        let there = town.wait_up_to(SLOWEST_LETTER);
        let back = town.uniform() * SLOWEST_LETTER;
        Box::pin(async move {
            there.await?;
            let answer = send(&node).await;
            town.wait(back).await?;
            answer
        })
    }

    pub fn within<A: 'static>(&self, answer: Operation<A>) -> Operation<A> {
        let deadline = self.town.wait(PATIENCE);
        Box::pin(async move {
            match select(answer, deadline).await {
                Either::Left((answer, _)) => answer,
                Either::Right(_) => Err(TIMED_OUT),
            }
        })
    }

    pub fn ask<A: Clone + 'static>(
        &self,
        member: usize,
        send: impl FnOnce(&Premises) -> Promised<A> + 'static,
    ) -> Operation<A> {
        self.within(self.carry(member, send))
    }

    pub fn some_reader(&self, readers: &[usize]) -> usize {
        readers[self.town.below(readers.len() as u64) as usize]
    }

    pub fn disturb(&self, until: f64, returned: impl Fn(usize) + 'static) {
        let council = self.clone();
        TaskId::detach(Box::pin(async move {
            let town = &council.town;
            while town.now() < until {
                town.wait_up_to(6.0).await.expect("time passes");
                let member = town.below(council.nodes.len() as u64) as usize;
                let node = &council.nodes[member];
                node.close();
                town.wait_up_to(3.0).await.expect("time passes");
                node.open();
                returned(member);
            }
        }));
    }
}

impl Followers for Council {
    type Host = Town;
    type Party = Delegation;

    fn host(&self) -> &Town {
        &self.town
    }

    fn count(&self) -> usize {
        self.nodes.len()
    }

    fn address(&self, member: usize) -> Bytes {
        Bytes::from(member.to_string())
    }

    fn standing(&self, member: usize) -> Operation<Standing> {
        self.ask(member, |node| node.follow((), FollowerRequest::Standing))
    }

    fn roll_forward(&self, member: usize, request: &Rollforward) -> Operation<()> {
        let request = request.clone();
        self.ask(member, |node| {
            node.follow(request, FollowerRequest::Rollforward)
        })
    }

    fn compact(&self, member: usize, version: Version) -> Operation<()> {
        self.carry(member, move |node| node.compact(version))
    }

    fn gather(&self, readers: &[usize], _: Errand) -> Operation<Delegation> {
        let delegation = Delegation {
            council: self.clone(),
            members: readers.to_vec(),
        };
        Box::pin(ready(Ok(delegation)))
    }
}

pub struct Delegation {
    council: Council,
    members: Vec<usize>,
}

impl Party for Delegation {
    fn changes(&self, wanted: Wanted) -> Operation<Changes> {
        let member = self.council.some_reader(&self.members);
        self.council.ask(member, move |node| {
            node.follow(wanted, FollowerRequest::Changes)
        })
    }

    fn contents(&self, until: Version) -> Operation<Contents> {
        let member = self.council.some_reader(&self.members);
        self.council.ask(member, move |node| {
            node.follow(until.0, FollowerRequest::Contents)
        })
    }
}

#[derive(Default)]
pub struct Chronicle {
    pub reported: RefCell<BTreeMap<Version, Vec<Bytes>>>,
    pub acknowledged: RefCell<BTreeMap<Version, Bytes>>,
    pub reached: Cell<Version>,
    pub entries: Cell<u64>,
    pub compacted: Cell<Version>,
    pub repeats: Cell<usize>,
}

impl Chronicle {
    pub fn entry(&self) -> Bytes {
        self.entries.set(self.entries.get() + 1);
        Bytes::from(self.entries.get().to_string())
    }

    pub fn note(&self, mutations: &[Versioned<Mutation>], committed: Version) {
        let mut news: BTreeMap<Version, Vec<Bytes>> = BTreeMap::new();
        mutations.iter().for_each(|mutation| {
            let text = match &mutation.content.change {
                Change::Set(knob) => knob.text.clone(),
                Change::Clear => Bytes::new(),
            };
            news.entry(mutation.version).or_default().push(text);
        });
        let mut reported = self.reported.borrow_mut();
        news.into_iter().for_each(|(version, texts)| {
            assert!(version <= committed, "news from the future");
            let known = reported.entry(version).or_insert_with(|| texts.clone());
            assert_eq!(*known, texts, "version {version:?} was reported twice");
        });
        assert!(committed >= self.reached.get(), "history moves backwards");
        self.reached.set(committed);
    }

    pub fn acknowledge(&self, version: Version, text: Bytes) {
        let before = self.acknowledged.borrow_mut().insert(version, text);
        assert_eq!(before, None, "version {version:?} was committed twice");
    }
}

pub async fn begin(council: &Council) -> (Generation, Vec<usize>) {
    let coordinators = council.coordinators;
    let mut hint = None;
    let mut agreed = None;
    while agreed.is_none() {
        let answers = join_all((0..council.nodes.len()).map(|member| {
            let hint = hint;
            council.ask(member, move |node| node.begin(coordinators, hint))
        }))
        .await;
        let opened: Vec<(usize, Generation)> = answers
            .into_iter()
            .enumerate()
            .filter_map(|(member, answer)| answer.ok().map(|generation| (member, generation)))
            .collect();
        hint = opened.iter().map(|(_, generation)| generation.live).max();
        agreed = opened
            .iter()
            .map(|(_, generation)| {
                let supporters: Vec<usize> = opened
                    .iter()
                    .filter(|(_, other)| other == generation)
                    .map(|(member, _)| *member)
                    .collect();
                (*generation, supporters)
            })
            .find(|(_, supporters)| supporters.len() >= council.majority());
        council.town.wait_up_to(1.0).await.expect("time passes");
    }
    agreed.expect("the loop ends with an agreement")
}

pub async fn append(council: &Council, chronicle: &Chronicle) {
    let (generation, supporters) = begin(council).await;
    let text = chronicle.entry();
    let key = ConfigKey {
        class: None,
        knob: Bytes::from(format!("knob-{}", council.town.below(3))),
    };
    let value = knob(String::from_utf8_lossy(&text).into_owned());
    let change = mutation(key, Change::Set(value));
    let session = Session {
        coordinators: council.coordinators,
        generation,
    };
    let answers = join_all(supporters.into_iter().map(|member| {
        let change = change.clone();
        council.ask(member, move |node| node.commit(session, vec![change]))
    }))
    .await;
    let accepted = answers.iter().filter(|answer| answer.is_ok()).count();
    if accepted >= council.majority() {
        chronicle.acknowledge(generation.live, text);
    }
}

pub fn employ(council: &Council, chronicle: &Rc<Chronicle>, clients: usize, until: f64) {
    (0..clients).for_each(|_| {
        let (council, chronicle) = (council.clone(), chronicle.clone());
        TaskId::detach(Box::pin(async move {
            while council.town.now() < until {
                append(&council, &chronicle).await;
                let rest = council.town.wait_up_to(5.0);
                rest.await.expect("time passes");
            }
        }));
    });
}

pub fn contents(council: &Council, member: usize) -> (Version, Snapshot) {
    let node = &council.nodes[member];
    let standing = node.follow((), FollowerRequest::Standing);
    council.town.live_until(council.town.now() + 5.0);
    let committed = standing
        .outcome()
        .expect("a node answers")
        .expect("a node knows its standing")
        .generation
        .committed;
    let contents = node.follow(committed.0, FollowerRequest::Contents);
    council.town.live_until(council.town.now() + 5.0);
    let Contents {
        snapshot, changes, ..
    } = contents
        .outcome()
        .expect("a node answers")
        .expect("a node hands out its contents");
    let mut knobs = snapshot.0;
    changes
        .mutations
        .into_iter()
        .for_each(|mutation| match mutation.content.change {
            Change::Set(knob) => drop(knobs.insert(mutation.content.key, knob)),
            Change::Clear => drop(knobs.remove(&mutation.content.key)),
        });
    (committed, Snapshot(knobs))
}
