use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_bench::{
    bench::Bench,
    mailbox::{Mailbox, Reply},
};
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_grv_proxy::{
    allowance::Limits,
    lease::LeasePolicy,
    proxy::{CausalityPolicy, Proxy, Settings, TagThrottling},
    ratekeeper::{Detail, Ratekeeper, Ruling, Usage},
    recent::Span,
    request::{Facts, Label, Mark, Refusal, Request, Tagging, Ticket, Urgency},
    rhythm::Tempo,
    station::{Enrolment, Inquiry, Live, Metric, Reading, Stage, Station, Timing},
};
use crustacean_ratekeeper::{
    allowance::Release,
    gate::Quota,
    tag::{Tag, TagName},
};
use crustacean_runtime::{
    call::Answer,
    crew::Crew,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    promise::Promised,
    trigger::Trigger,
};
use futures::FutureExt;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    Read(Reading),
    Refused(Refusal),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Part {
    Request,
    Confirmation,
    Inquiry,
}

pub struct Token {
    part: Part,
    released: Rc<RefCell<Vec<Part>>>,
}

impl Drop for Token {
    fn drop(&mut self) {
        self.released.borrow_mut().push(self.part);
    }
}

pub struct Asked {
    pub _token: Token,
    pub facts: Facts,
    pub answer: Mailbox<Outcome>,
    pub throttled: Rc<RefCell<Vec<f64>>>,
}

impl Asked {
    pub fn outcome(answer: &Mailbox<Outcome>) -> Option<Outcome> {
        match answer.replies().as_slice() {
            [] => None,
            [Reply::Sent(outcome)] => Some(outcome.clone()),
            replies => panic!("a request is answered once, not {replies:?}"),
        }
    }
}

impl Request for Asked {
    fn facts(&self) -> Facts {
        self.facts
    }

    fn enter(&self) {}

    fn label(&self) -> Label {
        Label {
            tag: tag(),
            count: self.facts.transactions as u32,
        }
    }

    fn note_throttling(&self, waited: f64) {
        self.throttled.borrow_mut().push(waited);
    }

    fn attach(&self, mark: Option<Mark>) -> Option<Mark> {
        mark
    }

    fn refuse(self, refusal: Refusal) {
        self.answer.send(Outcome::Refused(refusal));
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Epoch {
    Alive,
    Unreachable,
    Ended,
}

pub struct World {
    pub bench: Bench,
    pub committed: Cell<i64>,
    pub epoch: Cell<Epoch>,
    pub ratekeeper: Cell<Option<Ruling>>,
    pub usages: RefCell<Vec<Usage>>,
    pub expirations: Cell<usize>,
    pub changed: Trigger,
    pub started: RefCell<Vec<Urgency>>,
    pub crew: RefCell<Crew>,
    pub released: Rc<RefCell<Vec<Part>>>,
    pub throttled: Rc<RefCell<Vec<f64>>>,
    pub quotas: RefCell<Option<Vec<Quota>>>,
}

impl World {
    pub fn new(bench: Bench) -> Rc<Self> {
        Rc::new(Self {
            bench,
            committed: Cell::new(1_000),
            epoch: Cell::new(Epoch::Alive),
            ratekeeper: Cell::new(Some(Ruling {
                rates: Limits {
                    normal: 1_000.0,
                    batch: 500.0,
                },
                lease: 1.0,
            })),
            usages: RefCell::default(),
            expirations: Cell::new(0),
            changed: Trigger::default(),
            started: RefCell::default(),
            crew: RefCell::default(),
            released: Rc::default(),
            throttled: Rc::default(),
            quotas: RefCell::default(),
        })
    }

    const ENROLLED_AT: f64 = 0.05;

    pub fn start(self: &Rc<Self>, settings: Settings) -> Rc<TestProxy> {
        let world = self.clone();
        let wait = self.bench.pause(Self::ENROLLED_AT, Priority::DEFAULT_DELAY);
        self.bench.spawn(Box::pin(async move {
            wait.await.expect("time passes");
            world.changed.fire();
        }));
        Proxy::new(
            self.bench.clone(),
            TestStation(self.clone()),
            TestRatekeeper(self.clone()),
            settings,
        )
    }

    pub fn token(&self, part: Part) -> Token {
        Token {
            part,
            released: self.released.clone(),
        }
    }

    async fn travel(&self) {
        let seconds = self.bench.uniform() * 0.01;
        self.bench
            .pause(seconds, Priority::DEFAULT_DELAY)
            .await
            .expect("time passes");
    }
}

pub type TestProxy = Proxy<Bench, TestStation, TestRatekeeper>;

pub struct TestStation(Rc<World>);

pub struct Consultation {
    live: Promised<Live>,
    _token: Token,
}

impl Inquiry<Asked> for Consultation {
    fn live(&self) -> Operation<Live> {
        self.live.clone().boxed_local()
    }

    fn reply(&self, request: Asked, reading: Reading) {
        request.answer.send(Outcome::Read(reading));
    }
}

impl Station for TestStation {
    type Request = Asked;
    type Inquiry = Consultation;

    fn employ(&self, work: Operation<()>) {
        self.0.crew.borrow().add(work);
    }

    fn next_change(&self) -> Operation<()> {
        self.0.changed.next().boxed_local()
    }

    fn enrolment(&self) -> Enrolment {
        match self.0.bench.now() < World::ENROLLED_AT {
            true => Enrolment::Pending,
            false => Enrolment::Enrolled,
        }
    }

    fn proxies(&self) -> usize {
        1
    }

    fn is_hurried(&self) -> bool {
        false
    }

    fn load(&self) -> f64 {
        0.0
    }

    fn confirm_epoch(&self, _mark: Option<Mark>) -> Operation<()> {
        let world = self.0.clone();
        let token = world.token(Part::Confirmation);
        async move {
            world.travel().await;
            let answer = match world.epoch.get() {
                Epoch::Alive => Promised::settled(Ok(())),
                Epoch::Unreachable => Promised::never(),
                Epoch::Ended => Promised::settled(Err(Fault::genuine(ErrorCode::TLOG_FAILED))),
            };
            let confirmed = answer.await;
            drop(token);
            confirmed
        }
        .boxed_local()
    }

    fn inquire(&self, _tickets: &[Ticket<Asked>], _mark: Option<Mark>) -> Consultation {
        let world = self.0.clone();
        let bench = world.bench.clone();
        Consultation {
            _token: world.token(Part::Inquiry),
            live: Promised::launch(&bench, async move {
                world.travel().await;
                let version = world.committed.get();
                world.travel().await;
                Ok(Live {
                    version: Version(version),
                    known_committed: Version(version - 10),
                })
            }),
        }
    }

    fn trace(&self, _mark: Mark, _stage: Stage) {}

    fn count(&self, _metric: Metric, _amount: i64) {}

    fn time(&self, timing: Timing, seconds: f64) {
        assert!(seconds >= 0.0);
        if let Timing::Queue(urgency) = timing {
            self.0.started.borrow_mut().push(urgency);
        }
    }
}

pub struct TestRatekeeper(Rc<World>);

impl Ratekeeper for TestRatekeeper {
    fn name(&self) -> Option<String> {
        self.0.ratekeeper.get().map(|_| "ratekeeper".to_owned())
    }

    fn ask(&self, usage: Usage) -> Operation<Ruling> {
        self.0.usages.borrow_mut().push(usage);
        let ruling = self.0.ratekeeper.get().expect("the ratekeeper is alive");
        let world = self.0.clone();
        async move {
            world.travel().await;
            Ok(ruling)
        }
        .boxed_local()
    }

    fn adopt(&self, _detail: Detail) -> Option<Vec<Quota>> {
        self.0.quotas.borrow().clone()
    }

    fn expire(&self) {
        self.0.expirations.set(self.0.expirations.get() + 1);
    }
}

pub fn settings(tag_throttling: TagThrottling) -> Settings {
    Settings {
        queue_limit: 1_000,
        most_requests: 20,
        recheck: 0.001,
        tempo: Tempo {
            shortest: 1e-6,
            longest: 0.01,
            latency_fraction: 0.5,
            smoothing: 0.1,
        },
        lease: LeasePolicy {
            duration: 0.08,
            shortest_interval: 0.05,
            most_pending: 2,
        },
        causality: CausalityPolicy::AsRequested,
        tag_throttling,
        release: Release {
            window: 2.0,
            most_started: 100_000.0,
            most_idle_budget: 10.0,
        },
        longest_throttling: 5.0,
        tolerated_strain: 0.1,
        detail_interval: 5.0,
        recent: Span {
            seconds: 1.0,
            buckets: 5,
        },
        busyness_scale: 10_000,
    }
}

pub fn tag() -> Tag {
    TagName {
        text: b"analytics",
        hash: 7,
    }
    .to_tag()
}

pub fn tagging(tagged: u64) -> Tagging {
    match tagged {
        0 => Tagging::Tagged,
        _ => Tagging::Untagged,
    }
}
