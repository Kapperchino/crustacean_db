use std::{
    cell::RefCell,
    collections::{BTreeMap, VecDeque},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_balancing::team::Delivery;
use crustacean_core::version::Version;
use crustacean_native_client::read_version::{
    Complaints, Consulting, Gathering, Standing, consult, gather,
};
use crustacean_native_network::station::Native;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Hosted, Operation},
    promise::{Promise, Promised},
    tasks::TaskId,
    trigger::Trigger,
};
use crustacean_wire::interface::proxy::{GetReadVersionReply, GetReadVersionRequest, TagCount};
use futures::{FutureExt, future::pending};

use crate::{
    database::NativeDatabase,
    knobs::BATCHES,
    message::NO_SPAN,
    proxies::{Generation, grv},
};

pub const CAUSAL_READ_RISKY: u32 = 1;
const PROVISIONAL: u32 = 2;

pub type Answer = Rc<GetReadVersionReply>;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Urgency {
    Batch,
    #[default]
    Default,
    Immediate,
}

impl Urgency {
    fn bits(self) -> u32 {
        let level: u32 = match self {
            Self::Batch => 1,
            Self::Default => 8,
            Self::Immediate => 15,
        };
        level << 24
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Terms(u32);

impl Terms {
    pub fn new(urgency: Urgency, generation: Generation, risks: u32) -> Self {
        let provisional = match generation {
            Generation::Regular => 0,
            Generation::Provisional => PROVISIONAL,
        };
        Self(urgency.bits() | provisional | risks)
    }

    pub fn with(self, risks: u32) -> Self {
        Self(self.0 | risks)
    }

    pub fn flags(self) -> u32 {
        self.0
    }

    pub fn urgency(self) -> Urgency {
        let urgencies = [Urgency::Batch, Urgency::Default, Urgency::Immediate];
        let level = self.0 & Urgency::Immediate.bits();
        let mut known = urgencies.into_iter();
        known
            .find(|urgency| urgency.bits() == level)
            .unwrap_or_default()
    }

    fn generation(self) -> Generation {
        match self.0 & PROVISIONAL {
            0 => Generation::Regular,
            _ => Generation::Provisional,
        }
    }
}

struct Inquiry {
    database: NativeDatabase,
    transactions: u32,
    terms: Terms,
    tags: Vec<TagCount>,
    reply: RefCell<Option<Answer>>,
}

#[derive(Clone)]
struct Consultation(Rc<Inquiry>);

impl Hosted for Consultation {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.database.host()
    }
}

impl Consulting for Consultation {
    fn begin(&self) {}

    fn prepare(&self) {}

    fn proxies_changed(&self) -> Operation<()> {
        self.0.database.proxies_changed().boxed_local()
    }

    fn ask(&self) -> Operation<()> {
        let inquiry = self.0.clone();
        let proxies = inquiry.database.proxies(inquiry.terms.generation());
        async move {
            let proxies = match proxies {
                Some(proxies) => proxies,
                None => pending().await,
            };
            let (transactions, flags) = (inquiry.transactions, inquiry.terms.flags());
            let tags = inquiry.tags.clone();
            let request = move |reply| GetReadVersionRequest {
                transaction_count: transactions,
                flags,
                tags: tags.clone(),
                debug_id: None,
                reply,
                span: NO_SPAN,
                max_version: Version::NONE,
            };
            let asked = proxies
                .grv
                .ask(grv::READ_VERSION, Delivery::AtLeastOnce, request);
            inquiry.reply.replace(Some(asked.await?));
            Ok(())
        }
        .boxed_local()
    }

    fn accept(&self) -> Result<Standing, Fault> {
        let reply = self.0.reply.borrow();
        let is_version = reply.as_ref().is_some_and(|reply| reply.version.0 > 0);
        let Inquiry {
            database,
            terms,
            tags,
            ..
        } = &*self.0;
        reply.iter().for_each(|reply| {
            let restraint = database.restraint();
            restraint.learn(terms.urgency(), tags, reply, self.now());
            database.note_version(reply.version);
        });
        is_version
            .then_some(Standing::Current)
            .ok_or_else(|| Fault::violated("a read version is positive"))
    }

    fn complain(&self, fault: Fault) {
        let failed = Event::new(Severity::Error, c"GetConsistentReadVersionError");
        self.report(failed.unnamed().because(fault));
    }
}

pub async fn ask_version(
    database: NativeDatabase,
    transactions: u32,
    terms: Terms,
    tags: Vec<TagCount>,
) -> Result<Answer, Fault> {
    let consultation = Consultation(Rc::new(Inquiry {
        database,
        transactions,
        terms,
        tags,
        reply: RefCell::default(),
    }));
    consult(consultation.clone(), Complaints::Unexpected).await?;
    consultation.0.reply.take().ok_or(Fault::INTERNAL)
}

struct Wish {
    promise: Promise<Answer>,
    tags: Vec<Bytes>,
}

fn counted(batch: &[Wish]) -> Vec<TagCount> {
    let mut counts: BTreeMap<Bytes, u32> = BTreeMap::new();
    let tags = batch.iter().flat_map(|wish| wish.tags.iter().cloned());
    tags.for_each(|tag| *counts.entry(tag).or_default() += 1);
    let counts = counts.into_iter();
    counts.map(|(tag, count)| TagCount { tag, count }).collect()
}

struct Counter {
    database: NativeDatabase,
    terms: Terms,
    line: RefCell<VecDeque<Wish>>,
    arrived: Trigger,
    batch: RefCell<Vec<Wish>>,
    latencies: RefCell<VecDeque<f64>>,
    measured: Trigger,
}

#[derive(Clone)]
struct Clerk(Rc<Counter>);

impl Hosted for Clerk {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.database.host()
    }
}

impl Gathering for Clerk {
    fn hear(&self) -> Operation<()> {
        let counter = self.0.clone();
        async move {
            while counter.line.borrow().is_empty() {
                counter.arrived.next().await?;
            }
            Ok(())
        }
        .boxed_local()
    }

    fn latency(&self) -> Operation<f64> {
        let counter = self.0.clone();
        async move {
            while counter.latencies.borrow().is_empty() {
                counter.measured.next().await?;
            }
            let latency = counter.latencies.borrow_mut().pop_front();
            latency.ok_or(Fault::INTERNAL)
        }
        .boxed_local()
    }

    fn collected(&self) -> Operation<()> {
        pending().boxed_local()
    }

    fn take(&self) -> usize {
        let mut batch = self.0.batch.borrow_mut();
        batch.extend(self.0.line.borrow_mut().pop_front());
        batch.len()
    }

    fn count_full(&self) {}

    fn count_expired(&self) {}

    fn sample(&self, _: f64) {}

    fn dispatch(&self) {
        let counter = self.0.clone();
        let batch = counter.batch.take();
        let asked = self.now();
        let consulted = ask_version(
            counter.database.clone(),
            batch.len() as u32,
            counter.terms,
            counted(&batch),
        );
        TaskId::spawn(consulted, move |answer| {
            let latency = counter.database.host().now() - asked;
            counter.latencies.borrow_mut().push_back(latency);
            counter.measured.fire();
            batch
                .iter()
                .for_each(|wish| wish.promise.settle(answer.clone()));
        });
    }
}

pub struct Batcher {
    counter: Rc<Counter>,
    clerk: TaskId,
}

impl Batcher {
    pub fn open(database: NativeDatabase, terms: Terms) -> Self {
        let counter = Rc::new(Counter {
            database,
            terms,
            line: RefCell::default(),
            arrived: Trigger::default(),
            batch: RefCell::default(),
            latencies: RefCell::default(),
            measured: Trigger::default(),
        });
        let clerk = TaskId::spawn(gather(Clerk(counter.clone()), BATCHES), |_| {});
        Self { counter, clerk }
    }

    pub fn ask(&self, tags: Vec<Bytes>) -> Promised<Answer> {
        let promise = Promise::default();
        let promised = promise.promised();
        let wish = Wish { promise, tags };
        self.counter.line.borrow_mut().push_back(wish);
        self.counter.arrived.fire();
        promised
    }
}

impl Drop for Batcher {
    fn drop(&mut self) {
        self.clerk.cancel();
    }
}
