use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    rc::Rc,
};

use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    crew::Crew,
    fault::Fault,
    host::Host,
    priority::Priority,
    promise::{Promise, Promised},
};
use futures::future::{Either, select};

use crate::{
    client::nodes::{Nodes, Patience, Residence},
    generation::Generation,
};

const NO_QUORUM: Fault = Fault::genuine(ErrorCode::FAILED_TO_REACH_QUORUM);
const MOVED: Fault = Fault::genuine(ErrorCode::COORDINATORS_CHANGED);
const BROKEN: Fault = Fault::genuine(ErrorCode::BROKEN_PROMISE);
const FIRST_PAUSE: f64 = 0.006;
const MOST_DOUBLINGS: u32 = 30;
const PAUSE_ODDS: f64 = 0.95;
const LONG_PAUSE_ODDS: f64 = 0.05;

#[derive(Default)]
struct Tally {
    supporters: BTreeMap<Generation, Vec<usize>>,
    replies: usize,
    agreement: usize,
    verdict: Promise<Generation>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Prospect {
    Agreed,
    Open,
    Hopeless,
}

struct Poll<N> {
    nodes: Rc<N>,
    seen: Cell<Option<Version>>,
    tally: RefCell<Tally>,
    requests: RefCell<Rc<Crew>>,
}

impl<N: Nodes> Poll<N> {
    async fn agree(
        self: Rc<Self>,
        host: impl Host,
        patience: Patience,
    ) -> Result<Generation, Fault> {
        let mut doublings = 0;
        let mut outcome = self.canvass().await;
        while is(&outcome, ErrorCode::FAILED_TO_REACH_QUORUM) {
            match self.nodes.residence() {
                Residence::Abandoned => Err(MOVED)?,
                Residence::Current => rest(&host, patience, doublings).await?,
            }
            doublings = MOST_DOUBLINGS.min(doublings + 1);
            self.requests.take().dismiss();
            self.tally.take();
            outcome = self.canvass().await;
        }
        outcome
    }

    async fn canvass(self: &Rc<Self>) -> Result<Generation, Fault> {
        let verdict = self.tally.borrow().verdict.promised();
        let requests = self.requests.borrow().clone();
        (0..self.nodes.count()).for_each(|node| requests.add(self.clone().ask(node)));
        match select(verdict, requests.failure()).await {
            Either::Left((verdict, _)) => verdict,
            Either::Right((failure, _)) => {
                failure.and_then(|()| Err(Fault::violated("requests only stop with an error")))
            }
        }
    }

    async fn ask(self: Rc<Self>, node: usize) -> Result<(), Fault> {
        let mut answer = self.nodes.open(node, self.seen.get()).await;
        while is(&answer, ErrorCode::BROKEN_PROMISE) {
            answer = self.nodes.open(node, self.seen.get()).await;
        }
        match answer {
            Ok(generation) => {
                self.support(node, generation);
                Ok(())
            }
            Err(fault) if fault.code == ErrorCode::TIMED_OUT => {
                self.miss();
                Ok(())
            }
            Err(fault) => Err(fault),
        }
    }

    fn support(&self, node: usize, generation: Generation) {
        self.seen.set(self.seen.get().max(Some(generation.live)));
        let members = self.nodes.count();
        let quorum = members / 2 + 1;
        let (prospect, verdict) = {
            let mut tally = self.tally.borrow_mut();
            tally.replies += 1;
            let supporters = tally.supporters.entry(generation).or_default();
            supporters.push(node);
            let support = supporters.len();
            tally.agreement = tally.agreement.max(support);
            let reachable = tally.agreement + members - tally.replies;
            let prospect = match (support >= quorum, reachable >= quorum) {
                (true, _) => Prospect::Agreed,
                (false, true) => Prospect::Open,
                (false, false) => Prospect::Hopeless,
            };
            (prospect, tally.verdict.clone())
        };
        match prospect {
            Prospect::Agreed => verdict.settle(Ok(generation)),
            Prospect::Open => {}
            Prospect::Hopeless => verdict.settle(Err(NO_QUORUM)),
        }
    }

    fn miss(&self) {
        let (is_over, verdict) = {
            let mut tally = self.tally.borrow_mut();
            tally.replies += 1;
            (tally.replies == self.nodes.count(), tally.verdict.clone())
        };
        if is_over {
            verdict.settle(Err(NO_QUORUM));
        }
    }
}

fn is<T>(outcome: &Result<T, Fault>, code: ErrorCode) -> bool {
    outcome.as_ref().is_err_and(|fault| fault.code == code)
}

async fn rest(host: &impl Host, patience: Patience, doublings: u32) -> Result<(), Fault> {
    if host.uniform() < PAUSE_ODDS {
        let pause = FIRST_PAUSE * f64::from(1u32 << doublings);
        host.pause_about(pause.min(patience.longest_pause), Priority::DEFAULT_DELAY)
            .await?;
    }
    if host.uniform() < LONG_PAUSE_ODDS {
        let pause = patience.opening * (host.uniform() + 1.0);
        host.pause(pause, Priority::DEFAULT_DELAY).await?;
    }
    Ok(())
}

pub struct Canvass<N: Nodes> {
    poll: Rc<Poll<N>>,
    leading: Crew,
    agreed: RefCell<Option<Promise<Generation>>>,
}

impl<N: Nodes> Canvass<N> {
    pub fn new(nodes: Rc<N>, seen: Option<Version>) -> Self {
        Self {
            poll: Rc::new(Poll {
                nodes,
                seen: Cell::new(seen),
                tally: RefCell::default(),
                requests: RefCell::default(),
            }),
            leading: Crew::default(),
            agreed: RefCell::default(),
        }
    }

    pub fn generation(&self, host: &impl Host, patience: Patience) -> Promised<Generation> {
        let known = self.agreed.borrow().as_ref().map(Promise::promised);
        known.unwrap_or_else(|| {
            let promise = Promise::default();
            self.agreed.replace(Some(promise.clone()));
            let promised = promise.promised();
            let agreeing = self.poll.clone().agree(host.clone(), patience);
            self.leading.add(async move {
                promise.settle(agreeing.await);
                Ok(())
            });
            promised
        })
    }

    pub fn agreed(&self) -> Option<Generation> {
        let agreed = self.agreed.borrow();
        agreed
            .as_ref()
            .and_then(|promise| promise.promised().outcome())
            .and_then(Result::ok)
    }

    pub fn supporters(&self, generation: Generation) -> Vec<usize> {
        let tally = self.poll.tally.borrow();
        tally
            .supporters
            .get(&generation)
            .cloned()
            .unwrap_or_default()
    }

    pub fn seen(&self) -> Option<Version> {
        self.poll.seen.get()
    }
}

impl<N: Nodes> Drop for Canvass<N> {
    fn drop(&mut self) {
        self.leading.dismiss();
        self.poll.requests.take().dismiss();
        let abandoned = self.agreed.take();
        abandoned
            .into_iter()
            .for_each(|promise| promise.settle(Err(BROKEN)));
    }
}
