use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, HashMap},
    rc::Rc,
};

use crustacean_core::smoother::{Smoother, greater, lesser};
use crustacean_runtime::{fault::Fault, host::Host, tasks::TaskId};

use crate::{rules::Rules, team::Appraisal};

const FIRST_LATENCY: f64 = 0.001;
const NOTICEABLE_PENALTY: f64 = 1.001;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Standing {
    pub outstanding: f64,
    pub latency: f64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Condition {
    Good(Standing),
    Penalized(Standing),
    Resting,
}

struct Queue {
    outstanding: Smoother,
    latency: f64,
    penalty: f64,
    rests_until: f64,
    future_backoff: f64,
    backoff_grows_after: f64,
}

impl Queue {
    fn new(rules: &Rules) -> Self {
        Self {
            outstanding: Smoother::new(rules.smoothing),
            latency: FIRST_LATENCY,
            penalty: 1.0,
            rests_until: 0.0,
            future_backoff: rules.first_future_backoff,
            backoff_grows_after: 0.0,
        }
    }

    fn rest(&mut self, now: f64, rules: &Rules) {
        if now > self.backoff_grows_after {
            self.future_backoff = lesser(
                self.future_backoff * rules.future_backoff_growth,
                rules.longest_future_backoff,
            );
            self.backoff_grows_after = now + self.future_backoff;
        }
        self.rests_until = now + self.future_backoff;
    }

    fn recover(&mut self, rules: &Rules) {
        self.future_backoff = rules.first_future_backoff;
        self.backoff_grows_after = 0.0;
    }

    fn learn(&mut self, now: f64, latency: f64, appraisal: Appraisal, rules: &Rules) {
        self.latency = match appraisal.is_response() {
            true => latency,
            false => greater(self.latency, latency),
        };
        match (appraisal.is_from_the_future(), appraisal.is_response()) {
            (true, _) => self.rest(now, rules),
            (false, true) => self.recover(rules),
            (false, false) => {}
        }
        if let Some(penalty) = appraisal.penalty.filter(|penalty| *penalty > 0.0) {
            self.penalty = penalty;
        }
    }
}

#[derive(Clone, Copy)]
struct Eagerness {
    factor: f64,
    budget: f64,
}

#[derive(Default)]
struct Stragglers {
    arrivals: Cell<u64>,
    tasks: RefCell<BTreeMap<u64, TaskId>>,
}

impl Stragglers {
    fn admit(self: &Rc<Self>, work: impl Future<Output = Result<(), Fault>> + 'static) {
        let ticket = self.arrivals.replace(self.arrivals.get() + 1);
        let list = Rc::downgrade(self);
        let task = TaskId::spawn(work, move |_| {
            if let Some(list) = list.upgrade() {
                list.tasks.borrow_mut().remove(&ticket);
            }
        });
        if task.is_unfinished() {
            self.tasks.borrow_mut().insert(ticket, task);
        }
    }

    fn dismiss(&self) {
        let tasks = self.tasks.take();
        tasks.into_values().for_each(TaskId::cancel);
    }
}

struct State<H, T> {
    host: H,
    rules: Rules,
    queues: RefCell<HashMap<u64, Queue>>,
    twins: RefCell<HashMap<u64, T>>,
    eagerness: Cell<Eagerness>,
    stragglers: Rc<Stragglers>,
}

pub struct Model<H, T>(Rc<State<H, T>>);

impl<H, T> Clone for Model<H, T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<H: Host, T: Clone + 'static> Model<H, T> {
    pub fn new(host: H, rules: Rules) -> Self {
        Self(Rc::new(State {
            host,
            rules,
            queues: RefCell::default(),
            twins: RefCell::default(),
            eagerness: Cell::new(Eagerness {
                factor: 1.0,
                budget: 0.0,
            }),
            stragglers: Rc::default(),
        }))
    }

    pub fn close(&self) {
        self.0.stragglers.dismiss();
    }

    pub fn condition(&self, token: u64) -> Condition {
        let (now, rules) = (self.0.host.now(), &self.0.rules);
        let mut queues = self.0.queues.borrow_mut();
        let queue = queues.entry(token).or_insert_with(|| Queue::new(rules));
        let is_penalized = rules.distrusts_penalties != 0 && queue.penalty > NOTICEABLE_PENALTY;
        match (now > queue.rests_until, is_penalized) {
            (false, _) => Condition::Resting,
            (true, true) => Condition::Penalized(queue.standing(now)),
            (true, false) => Condition::Good(queue.standing(now)),
        }
    }

    pub fn hold(&self, token: u64) -> Hold<H, T> {
        let (now, rules) = (self.0.host.now(), &self.0.rules);
        let mut queues = self.0.queues.borrow_mut();
        let queue = queues.entry(token).or_insert_with(|| Queue::new(rules));
        let weight = queue.penalty;
        queue.outstanding.add(weight, now);
        Hold {
            model: self.clone(),
            token,
            since: now,
            weight,
        }
    }

    pub fn pair(&self, token: u64, twin: T) {
        self.0.twins.borrow_mut().insert(token, twin);
    }

    pub fn unpair(&self, token: u64) {
        self.0.twins.borrow_mut().remove(&token);
    }

    pub fn twin(&self, token: u64) -> Option<T> {
        self.0.twins.borrow().get(&token).cloned()
    }

    pub fn second_factor(&self) -> f64 {
        self.0.eagerness.get().factor
    }

    pub fn reward(&self) {
        let (Eagerness { factor, budget }, rules) = (self.0.eagerness.get(), &self.0.rules);
        self.0.eagerness.set(Eagerness {
            factor: greater(factor - rules.factor_decay, 1.0),
            budget: lesser(budget + rules.budget_growth, rules.largest_budget),
        });
    }

    pub fn spend(&self) -> Option<()> {
        let Eagerness { factor, budget } = self.0.eagerness.get();
        (budget >= 1.0).then(|| {
            self.0.eagerness.set(Eagerness {
                factor: factor + self.0.rules.factor_growth,
                budget: budget - 1.0,
            });
        })
    }

    pub fn make_room(&self) {
        let stragglers = self.0.stragglers.tasks.borrow().len() as i64;
        if stragglers > self.0.rules.most_stragglers {
            self.0.stragglers.dismiss();
        }
    }

    pub fn finish_later(&self, work: impl Future<Output = Result<(), Fault>> + 'static) {
        self.0.stragglers.admit(work);
    }
}

impl Queue {
    fn standing(&self, now: f64) -> Standing {
        Standing {
            outstanding: self.outstanding.estimate(now),
            latency: self.latency,
        }
    }
}

pub struct Hold<H: Host, T: Clone + 'static> {
    model: Model<H, T>,
    token: u64,
    since: f64,
    weight: f64,
}

impl<H: Host, T: Clone + 'static> Hold<H, T> {
    pub fn release(self, appraisal: Appraisal) {
        let State { host, rules, .. } = &*self.model.0;
        let now = host.now();
        let mut queues = self.model.0.queues.borrow_mut();
        if let Some(queue) = queues.get_mut(&self.token) {
            queue.learn(now, now - self.since, appraisal, rules);
        }
    }

    pub fn model(&self) -> &Model<H, T> {
        &self.model
    }
}

impl<H: Host, T: Clone + 'static> Drop for Hold<H, T> {
    fn drop(&mut self) {
        let now = self.model.0.host.now();
        let mut queues = self.model.0.queues.borrow_mut();
        if let Some(queue) = queues.get_mut(&self.token) {
            queue.outstanding.add(-self.weight, now);
        }
    }
}
