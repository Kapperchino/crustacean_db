use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
    task::{Context, Waker},
};

use crustacean_balancing::{
    balancer::balance,
    comparison::{Agreement, Ballot, Examination, Side},
    errand::{Errand, Terms},
    model::{Condition, Model},
    outage::Outage,
    proxies::ask_any,
    rota::{Lap, Pair, Rota},
    rules::Rules,
    shares::{Basis, Shares},
    team::{Answer, Appraisal, Delivery, Distance, Freshness, Panel, Team, Trouble},
};
use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::{address::Address, error::ErrorCode};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Hosted, Operation},
    priority::Priority,
    promise::Promise,
    tasks::TaskId,
};
use crustacean_transport::{failure::Endpoint, station::Availability};
use crustacean_wire::uid::Uid;
use futures::FutureExt;

const RULES: Rules = Rules {
    first_backoff: 0.01,
    longest_backoff: 5.0,
    backoff_growth: 2.0,
    instant_second_factor: 2.0,
    second_request_base: 0.0005,
    factor_growth: 0.01,
    factor_decay: 0.00025,
    budget_growth: 0.05,
    largest_budget: 100.0,
    outage_reset: 5.0,
    outage_skip: 1.0,
    shortest_outage: 0.05,
    outage_ratio: 0.2,
    longest_outage: 1.0,
    slow_outage_ratio: 0.04,
    longest_slow_outage: 30.0,
    first_future_backoff: 1.0,
    longest_future_backoff: 8.0,
    future_backoff_growth: 2.0,
    smoothing: 2.0,
    twin_timeout: 5.0,
    shares_interval: 10.0,
    largest_share_change: 0.1,
    largest_share: 2.0,
    least_requests: 20.0,
    least_load: 0.05,
    load_precision: 10_000,
    most_stragglers: 100,
    most_bad_members: 1,
    distrusts_penalties: 1,
    verifies_twins: 1,
};

#[derive(Clone, Copy, Debug, PartialEq)]
struct Reply {
    from: usize,
    appraisal: Appraisal,
    load: Option<i64>,
}

impl Answer for Reply {
    fn appraisal(&self) -> Appraisal {
        self.appraisal
    }

    fn load(&self) -> Option<i64> {
        self.load
    }
}

#[derive(Clone, Copy)]
struct Act {
    after: f64,
    appraisal: Appraisal,
}

const GOOD: Appraisal = Appraisal {
    penalty: Some(1.0),
    trouble: None,
};

fn lost(code: ErrorCode) -> Appraisal {
    Appraisal {
        penalty: None,
        trouble: Some(Trouble::Lost(Fault::genuine(code))),
    }
}

fn refused(code: ErrorCode) -> Appraisal {
    Appraisal {
        penalty: Some(1.0),
        trouble: Some(Trouble::Refused(Fault::genuine(code))),
    }
}

#[derive(Default)]
struct Server {
    acts: RefCell<VecDeque<Act>>,
    asked: Cell<u32>,
    is_down: Cell<bool>,
    back: Promise<()>,
}

#[derive(Clone)]
struct Servers {
    bench: Bench,
    servers: Rc<Vec<Server>>,
    nearby: usize,
    ballots: Rc<RefCell<Vec<Ballot>>>,
}

impl Servers {
    fn new(count: usize, nearby: usize) -> Self {
        Self {
            bench: Bench::new(Dice::seeded(3)),
            servers: Rc::new((0..count).map(|_| Server::default()).collect()),
            nearby,
            ballots: Rc::default(),
        }
    }

    fn plan(&self, member: usize, after: f64, appraisal: Appraisal) {
        let mut acts = self.servers[member].acts.borrow_mut();
        acts.push_back(Act { after, appraisal });
    }

    fn asked(&self) -> Vec<u32> {
        self.servers
            .iter()
            .map(|server| server.asked.get())
            .collect()
    }

    fn model(&self) -> Model<Bench, usize> {
        Model::new(self.bench.clone(), RULES)
    }
}

impl Hosted for Servers {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
}

impl Panel for Servers {
    type Pending = Rc<RefCell<Option<Operation<Reply>>>>;
    type Answer = Reply;

    fn len(&self) -> usize {
        self.servers.len()
    }

    fn endpoint(&self, member: usize) -> Endpoint {
        Endpoint {
            address: "1.1.1.1:1".parse::<Address>().unwrap(),
            token: Uid {
                first: member as u64,
                second: 0,
            },
        }
    }

    fn availability(&self, member: usize) -> Availability {
        match self.servers[member].is_down.get() {
            true => Availability::Failed,
            false => Availability::Available,
        }
    }

    fn becomes_available(&self, member: usize) -> Operation<()> {
        self.servers[member].back.promised().boxed_local()
    }

    fn ask(&self, member: usize) -> Self::Pending {
        let server = &self.servers[member];
        server.asked.set(server.asked.get() + 1);
        let act = server.acts.borrow_mut().pop_front().unwrap_or(Act {
            after: 0.001,
            appraisal: GOOD,
        });
        let elapsed = self.bench.pause(act.after, Priority::DEFAULT_DELAY);
        let answered = elapsed.map(move |elapsed| {
            elapsed.map(|()| Reply {
                from: member,
                appraisal: act.appraisal,
                load: Some(6_000 * (1 + member as i64)),
            })
        });
        Rc::new(RefCell::new(Some(answered.boxed_local())))
    }

    fn answer(&self, pending: &Self::Pending) -> Operation<Reply> {
        let pending = pending.clone();
        futures::future::poll_fn(move |context| {
            let mut pending = pending.borrow_mut();
            pending.as_mut().unwrap().as_mut().poll(context)
        })
        .boxed_local()
    }

    fn renew(&self) {}
}

impl Team for Servers {
    type Twin = usize;
    type Examination = Exam;

    fn nearby(&self) -> usize {
        self.nearby
    }

    fn distance(&self, member: usize) -> Distance {
        match member < self.nearby {
            true => Distance::SameDatacenter,
            false => Distance::Distant,
        }
    }

    fn freshness(&self) -> Freshness {
        Freshness::MayBeStale
    }

    fn describe(&self) -> String {
        "servers".to_owned()
    }

    fn examine(&self, _twin: &usize, _primary: &Self::Pending, _token: u64) -> Exam {
        Exam(self.clone())
    }
}

#[derive(Clone)]
struct Exam(Servers);

impl Hosted for Exam {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.0.bench
    }
}

impl Examination for Exam {
    type Answer = Reply;

    fn hear(&self, side: Side) -> Operation<Reply> {
        let from = match side {
            Side::Primary => 0,
            Side::Twin => 7,
        };
        futures::future::ready(Ok(Reply {
            from,
            appraisal: GOOD,
            load: None,
        }))
        .boxed_local()
    }

    fn twin_id(&self) -> String {
        "7".to_owned()
    }

    fn count_request(&self) {}
    fn count_timeout(&self) {}
    fn blame(&self, _side: Side, _fault: Fault) {}
    fn record_latency(&self, _primary: f64, _twin: f64) {}

    fn compare(&self, first: &Reply, second: &Reply) -> Agreement {
        match first.from == second.from {
            true => Agreement::Same,
            false => Agreement::Different,
        }
    }

    fn team_size(&self) -> usize {
        self.0.len()
    }

    fn ask_others(&self) -> Vec<Operation<Reply>> {
        let answers = [0, 7, 5].map(|from| Reply {
            from,
            appraisal: GOOD,
            load: None,
        });
        let failed = Reply {
            from: 0,
            appraisal: refused(ErrorCode::FUTURE_VERSION),
            load: None,
        };
        answers
            .into_iter()
            .chain([failed])
            .map(|answer| futures::future::ready(Ok(answer)).boxed_local())
            .collect()
    }

    fn note_mismatch(&self) {}

    fn note_ballot(&self, ballot: Ballot) {
        self.0.ballots.borrow_mut().push(ballot);
    }

    fn report_mismatch(&self, _primary: &Reply, _twin: &Reply) {}
}

type Slot = Rc<RefCell<Option<Result<Reply, Fault>>>>;

fn start(servers: &Servers, model: &Model<Bench, usize>, delivery: Delivery) -> (TaskId, Slot) {
    let terms = Terms {
        team: servers.clone(),
        model: Some(model.clone()),
        rules: RULES,
        delivery,
    };
    let slot = Slot::default();
    let landing = slot.clone();
    let outage: &'static Outage = Box::leak(Box::default());
    let task = TaskId::spawn(balance(terms, outage), move |outcome| {
        landing.replace(Some(outcome));
    });
    (task, slot)
}

fn ask(servers: &Servers, model: &Model<Bench, usize>) -> Result<Reply, Fault> {
    let (_, slot) = start(servers, model, Delivery::AtLeastOnce);
    servers.bench.run_for(60.0);
    slot.take().unwrap()
}

fn outstanding(model: &Model<Bench, usize>, member: u64) -> f64 {
    match model.condition(member) {
        Condition::Good(standing) | Condition::Penalized(standing) => standing.outstanding,
        Condition::Resting => f64::NAN,
    }
}

#[test]
fn the_rota_tries_the_best_first_and_then_everyone_else() {
    let mut rota = Rota::new(4, Pair { best: 2, next: 0 });
    let mut order = Vec::new();
    for _ in 0..4 {
        order.push(rota.candidate());
        assert_eq!(rota.lap(), Lap::First);
        rota.advance();
    }
    assert_eq!(order, [2, 0, 1, 3]);
    assert_eq!(rota.lap(), Lap::Later);
}

#[test]
fn the_rota_of_a_single_member_always_finds_it() {
    let mut rota = Rota::new(1, Pair { best: 0, next: 1 });
    for _ in 0..3 {
        assert_eq!(rota.find(|_| true), Some(0));
        rota.advance();
    }
}

#[test]
fn a_healthy_team_answers_at_the_first_attempt() {
    let servers = Servers::new(3, 3);
    let reply = ask(&servers, &servers.model()).unwrap();
    assert_eq!(servers.asked().iter().sum::<u32>(), 1);
    assert_eq!(servers.asked()[reply.from], 1);
}

#[test]
fn a_slow_server_is_overtaken_once_there_is_a_budget() {
    let servers = Servers::new(2, 2);
    let model = servers.model();
    for _ in 0..25 {
        ask(&servers, &model).unwrap();
    }
    let before = servers.asked().iter().sum::<u32>();
    (0..2).for_each(|member| servers.plan(member, 2.0, GOOD));
    let began = servers.bench.now();
    let (_, slot) = start(&servers, &model, Delivery::AtLeastOnce);
    servers.bench.run_for(1.0);
    assert_eq!(servers.asked().iter().sum::<u32>(), before + 2);
    assert!(slot.borrow().is_none());
    servers.bench.run_for(60.0);
    assert!(slot.take().unwrap().is_ok());
    assert!(servers.bench.now() > began);
    servers.bench.run_for(100.0);
    (0..2).for_each(|member| assert!(outstanding(&model, member).abs() < 1e-9));
}

#[test]
fn a_cancelled_request_still_teaches_the_model() {
    let servers = Servers::new(1, 1);
    let model = servers.model();
    servers.plan(0, 3.0, GOOD);
    let (task, _) = start(&servers, &model, Delivery::AtLeastOnce);
    servers.bench.run_for(1.0);
    task.cancel();
    assert!(outstanding(&model, 0) > 0.1);
    servers.bench.run_for(100.0);
    match model.condition(0) {
        Condition::Good(standing) => assert!((standing.latency - 3.0).abs() < 1e-9),
        other => panic!("{other:?}"),
    }
}

#[test]
fn an_overtaken_request_keeps_its_team_only_after_a_pause() {
    let held = |backoff: f64| {
        let servers = Servers::new(3, 3);
        let model = servers.model();
        servers.plan(0, 30.0, GOOD);
        let terms = Rc::new(Terms {
            team: servers.clone(),
            model: Some(model.clone()),
            rules: RULES,
            delivery: Delivery::AtLeastOnce,
        });
        let mut errand = Errand::new(&terms);
        drop(terms);
        errand.start(0, backoff, Lap::First);
        let mut heard = Box::pin(async move { errand.heard().await.map(drop) });
        let mut context = Context::from_waker(Waker::noop());
        assert!(heard.as_mut().poll(&mut context).is_pending());
        servers.bench.run_for(1.0);
        assert!(heard.as_mut().poll(&mut context).is_pending());
        drop(heard);
        let while_lagging = Rc::strong_count(&servers.servers);
        servers.bench.run_for(200.0);
        assert!(outstanding(&model, 0).abs() < 1e-9);
        (while_lagging, Rc::strong_count(&servers.servers))
    };
    assert_eq!(held(0.0), (1, 1));
    assert_eq!(held(0.5), (2, 1));
}

#[test]
fn a_server_ahead_of_its_data_rests_for_a_while() {
    let servers = Servers::new(1, 1);
    let model = servers.model();
    servers.plan(0, 0.001, refused(ErrorCode::FUTURE_VERSION));
    let (_, slot) = start(&servers, &model, Delivery::AtLeastOnce);
    servers.bench.run_for(0.01);
    let refusal = slot.take().unwrap().unwrap_err();
    assert_eq!(refusal.code, ErrorCode::FUTURE_VERSION);
    assert_eq!(model.condition(0), Condition::Resting);
    servers.bench.run_for(2.5);
    assert_ne!(model.condition(0), Condition::Resting);
}

#[test]
fn a_lost_request_is_repeated_only_if_it_may_be() {
    let servers = Servers::new(2, 2);
    let model = servers.model();
    let gone = lost(ErrorCode::REQUEST_MAYBE_DELIVERED);
    (0..2).for_each(|member| servers.plan(member, 0.001, gone));
    assert!(ask(&servers, &model).is_ok());
    (0..2).for_each(|member| servers.plan(member, 0.001, gone));
    let (_, slot) = start(&servers, &model, Delivery::AtMostOnce);
    servers.bench.run_for(1.0);
    let refusal = slot.take().unwrap().unwrap_err();
    assert_eq!(refusal.code, ErrorCode::REQUEST_MAYBE_DELIVERED);
}

#[test]
fn a_team_that_is_down_is_given_up_after_a_pause() {
    let servers = Servers::new(2, 2);
    servers
        .servers
        .iter()
        .for_each(|server| server.is_down.set(true));
    let (_, slot) = start(&servers, &servers.model(), Delivery::AtLeastOnce);
    servers.bench.run_for(5.0);
    let refusal = slot.take().unwrap().unwrap_err();
    assert_eq!(refusal.code, ErrorCode::ALL_ALTERNATIVES_FAILED);
    assert_eq!(servers.asked(), [0, 0]);
}

#[test]
fn a_twin_that_disagrees_is_put_to_the_vote() {
    let servers = Servers::new(3, 3);
    let model = servers.model();
    (0..3).for_each(|member| model.pair(member, 7));
    ask(&servers, &model).unwrap();
    let expected = Ballot {
        errors: 1,
        for_primary: 1,
        for_twin: 1,
        for_neither: 1,
    };
    assert_eq!(*servers.ballots.borrow(), [expected]);
}

#[test]
fn busy_proxies_lose_part_of_their_share() {
    let servers = Servers::new(2, 2);
    let shares = Rc::new(Shares::new(
        servers.bench.clone(),
        RULES,
        Basis::Processor,
        2,
    ));
    for _ in 0..40 {
        let asked = ask_any(
            servers.clone(),
            shares.clone(),
            RULES,
            Delivery::AtLeastOnce,
        );
        TaskId::spawn(asked, |outcome| assert!(outcome.is_ok()));
        servers.bench.run_for(0.4);
    }
    let sizes = shares.sizes();
    assert_eq!(sizes[0] + sizes[1], 1.0);
    assert!(sizes.iter().any(|size| *size != 0.5));
}
