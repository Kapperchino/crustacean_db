use std::{rc::Rc, time::Duration};

use crustacean_runtime::{
    event::{Event, Repetition, Severity},
    fault::Fault,
    host::{Host, Operation, Setting},
    priority::Priority,
};
use crustacean_transport::station::Availability;
use futures::{
    FutureExt,
    future::{Either, pending, ready, select},
};

use crate::{
    errand::{Errand, Terms, Verdict},
    model::{Condition, Model, Standing},
    outage::Outage,
    proxies::anyone_returns,
    rota::{Lap, Pair, Rota},
    team::{Distance, Freshness, Team},
};

const UNKNOWN: f64 = 1e9;
const HARDLY_KNOWN: f64 = 1e8;
const REPORTING_ODDS: f64 = 0.01;
const TENTH: Repetition = Repetition::OncePer(Duration::from_millis(100));

#[derive(Clone, Copy)]
struct Ranked {
    member: usize,
    standing: Standing,
}

impl Ranked {
    fn unknown(member: usize) -> Self {
        Self {
            member,
            standing: Standing {
                outstanding: UNKNOWN,
                latency: UNKNOWN,
            },
        }
    }

    fn is_busier_than(&self, standing: &Standing) -> bool {
        standing.outstanding < self.standing.outstanding
    }
}

struct Ranking {
    best: Ranked,
    next: Ranked,
    bad: usize,
}

impl Ranking {
    fn new(Pair { best, next }: Pair) -> Self {
        Self {
            best: Ranked::unknown(best),
            next: Ranked::unknown(next),
            bad: 0,
        }
    }

    fn consider(&mut self, member: usize, condition: Condition) {
        match condition {
            Condition::Resting => self.bad += 1,
            Condition::Penalized(standing) => {
                self.bad += 1;
                self.rank(member, standing);
            }
            Condition::Good(standing) => self.rank(member, standing),
        }
    }

    fn rank(&mut self, member: usize, standing: Standing) {
        if self.best.is_busier_than(&standing) {
            if member != self.best.member {
                self.next = self.best;
            }
            self.best = Ranked { member, standing };
        } else {
            self.rank_next(member, standing);
        }
    }

    fn rank_next(&mut self, member: usize, standing: Standing) {
        if self.next.is_busier_than(&standing) {
            self.next = Ranked { member, standing };
        }
    }

    fn pair(&self) -> Pair {
        Pair {
            best: self.best.member,
            next: self.next.member,
        }
    }
}

struct Selection {
    pair: Pair,
    second: Operation<()>,
}

enum Round<A> {
    Open,
    Lost,
    Won(A),
}

struct Balance<T: Team, H: Host> {
    second_due: Operation<()>,
    second: Errand<T, H>,
    first: Errand<T, H>,
    first_token: Option<u64>,
    rota: Rota,
    attempts: usize,
    backoff: f64,
    since: f64,
    outage: &'static Outage,
    terms: Rc<Terms<T, H>>,
}

fn condition<T: Team, H: Host>(team: &T, model: &Model<H, T::Twin>, member: usize) -> Condition {
    match team.availability(member) {
        Availability::Failed => Condition::Resting,
        Availability::Available => model.condition(team.endpoint(member).token.first),
    }
}

impl<T: Team, H: Host> Terms<T, H> {
    fn select(&self) -> Selection {
        let (team, size) = (&self.team, self.team.len());
        let best = team.between(0..team.nearby() as i64) as usize;
        let drawn = Pair::drawn(team, best, size);
        match &self.model {
            None => Selection {
                pair: drawn,
                second: pending().boxed_local(),
            },
            Some(model) => {
                let ranking = self.rank(model, drawn);
                Selection {
                    pair: ranking.pair(),
                    second: self.schedule_second(model, &ranking),
                }
            }
        }
    }

    fn rank(&self, model: &Model<H, T::Twin>, drawn: Pair) -> Ranking {
        let (team, nearby, size) = (&self.team, self.team.nearby(), self.team.len());
        let condition = |member| condition(team, model, member);
        let mut ranking = Ranking::new(drawn);
        (0..nearby).for_each(|member| ranking.consider(member, condition(member)));
        let tolerable = nearby.min(self.rules.most_bad_members as usize + 1);
        let remote = nearby..size;
        if ranking.bad >= tolerable && !remote.is_empty() {
            if ranking.bad == nearby {
                self.report_all_nearby_failed();
            }
            remote
                .clone()
                .for_each(|member| ranking.consider(member, condition(member)));
        }
        if ranking.next.standing.outstanding > HARDLY_KNOWN {
            remote.for_each(|member| match condition(member) {
                Condition::Resting => {}
                Condition::Good(standing) | Condition::Penalized(standing) => {
                    ranking.rank_next(member, standing);
                }
            });
        }
        ranking
    }

    fn schedule_second(&self, model: &Model<H, T::Twin>, ranking: &Ranking) -> Operation<()> {
        let (best, next) = (ranking.best.standing, ranking.next.standing);
        let patience =
            (model.second_factor()).mul_add(next.latency, self.rules.second_request_base);
        let is_overdue = best.latency > self.rules.instant_second_factor * patience;
        match (next.latency < UNKNOWN, is_overdue) {
            (false, _) => pending().boxed_local(),
            (true, true) => ready(Ok(())).boxed_local(),
            (true, false) => self.team.pause(patience, Priority::DEFAULT_DELAY),
        }
    }

    fn report_all_nearby_failed(&self) {
        self.team.report(
            Event::info(c"AllLocalAlternativesFailed")
                .unnamed()
                .once_per_second()
                .detail(c"Alternatives", self.team.describe())
                .detail(c"Total", self.team.len())
                .detail(c"Best", self.team.nearby()),
        );
    }
}

fn numbered(lap: Lap) -> i64 {
    i64::from(lap == Lap::Later)
}

impl<T: Team, H: Host> Balance<T, H> {
    fn begin(terms: Rc<Terms<T, H>>, outage: &'static Outage) -> Self {
        let since = terms.team.now();
        let Selection { pair, second } = terms.select();
        Self {
            second_due: second,
            second: Errand::new(&terms),
            first: Errand::new(&terms),
            first_token: None,
            rota: Rota::new(terms.team.len(), pair),
            attempts: 0,
            backoff: 0.0,
            since,
            outage,
            terms,
        }
    }

    fn choose(&mut self) -> Option<usize> {
        let (team, first) = (&self.terms.team, self.first_token);
        self.rota.find(|member| {
            team.availability(member) == Availability::Available
                && first != Some(team.endpoint(member).token.first)
        })
    }

    fn advance(&mut self) {
        self.rota.advance();
        self.terms.team.renew();
        self.second_due = pending().boxed_local();
    }

    fn count_attempt(&mut self) {
        self.attempts += 1;
        if self.attempts >= self.terms.team.len() {
            self.backoff = self.terms.rules.next_backoff(self.backoff);
        }
    }

    fn warn_if_slow(&self) {
        let team = &self.terms.team;
        let (longest, severity) = match team.setting() {
            Setting::Simulated => (30.0, Severity::Warning),
            Setting::Real => (600.0, Severity::Alarm),
        };
        let lasted = team.now() - self.since;
        if lasted > longest {
            let slow = Event::new(severity, c"LoadBalanceTooLong")
                .unnamed()
                .once_per_second()
                .detail(c"Duration", lasted)
                .detail(c"NumAttempts", self.attempts)
                .detail(c"Backoff", self.backoff)
                .detail(c"TriedAllOptions", numbered(self.rota.lap()));
            team.report_with(slow, || self.members());
        }
    }

    fn members(&self) -> Vec<Event> {
        let team = &self.terms.team;
        let member = |member| {
            let endpoint = team.endpoint(member);
            let has_failed = team.availability(member) == Availability::Failed;
            Event::new(Severity::Warning, c"LoadBalanceTooLongEndpoint")
                .unnamed()
                .detail(c"Addr", endpoint.address.to_string())
                .detail(c"Token", endpoint.token.abbreviated())
                .detail(c"Failed", i64::from(has_failed))
        };
        (0..team.len()).map(member).collect()
    }

    async fn wait_for_anyone(&mut self) -> Result<Option<T::Answer>, Fault> {
        let team = &self.terms.team;
        let anyone = anyone_returns(team);
        match team.freshness() {
            Freshness::AlwaysFresh => anyone.await?,
            Freshness::MayBeStale => {
                if !self.outage.is_recent(team.now()) || team.uniform() < REPORTING_ODDS {
                    let failed = Event::info(c"AllAlternativesFailed").unnamed();
                    team.report(failed.detail(c"Alternatives", team.describe()));
                }
                let rules = &self.terms.rules;
                self.outage.endure(team, rules, anyone).await?;
            }
        }
        self.attempts = 0;
        Ok(None)
    }

    fn settle_first(&mut self, answer: T::Answer) -> Result<Round<T::Answer>, Fault> {
        Ok(match self.first.settle(&answer)? {
            Verdict::Done => Round::Won(answer),
            Verdict::Retry => {
                self.first_token = None;
                Round::Lost
            }
        })
    }

    async fn wait_for_first(&mut self) -> Result<Option<T::Answer>, Fault> {
        let answer = self.first.heard().await?;
        let round = self.settle_first(answer)?;
        Ok(round.winner())
    }

    async fn ask_second(&mut self, member: usize) -> Result<Option<T::Answer>, Fault> {
        if self.terms.team.distance(member) == Distance::Distant {
            self.report_distant_second(member);
        }
        self.second.start(member, self.backoff, self.rota.lap());
        let mut round = Round::Open;
        while let Round::Open = round {
            let first = Box::pin(self.first.heard());
            let heard = match select(first, Box::pin(self.second.heard())).await {
                Either::Left((answer, _)) => Either::Left(answer?),
                Either::Right((answer, _)) => Either::Right(answer?),
            };
            round = match heard {
                Either::Left(answer) => match self.settle_first(answer)? {
                    Round::Lost => Round::Open,
                    round => round,
                },
                Either::Right(answer) => match self.second.settle(&answer)? {
                    Verdict::Done => Round::Won(answer),
                    Verdict::Retry => Round::Lost,
                },
            };
        }
        if let Round::Lost = round {
            self.count_attempt();
        }
        Ok(round.winner())
    }

    async fn ask_first(&mut self, member: usize) -> Result<Option<T::Answer>, Fault> {
        self.first.start(member, self.backoff, self.rota.lap());
        self.first_token = Some(self.terms.team.endpoint(member).token.first);
        let mut round = Round::Open;
        while let Round::Open = round {
            let first = Box::pin(self.first.heard());
            let heard = match select(first, &mut self.second_due).await {
                Either::Left((answer, _)) => Some(answer?),
                Either::Right((due, _)) => {
                    due?;
                    None
                }
            };
            round = match heard {
                Some(answer) => {
                    self.terms.model.iter().for_each(Model::reward);
                    self.settle_first(answer)?
                }
                None => {
                    self.second_due = pending().boxed_local();
                    let model = self.terms.model.as_ref();
                    model
                        .and_then(Model::spend)
                        .map_or(Round::Open, |()| Round::Lost)
                }
            };
        }
        if let Round::Lost = round {
            self.count_attempt();
        }
        Ok(round.winner())
    }

    fn report_distant_second(&self, member: usize) {
        let team = &self.terms.team;
        team.report(
            Event::info(c"LBDistant2nd")
                .unnamed()
                .repeated(TENTH)
                .detail(c"Distance", team.distance(member) as i64)
                .detail(c"BackOff", self.backoff)
                .detail(c"TriedAllOptions", numbered(self.rota.lap()))
                .detail(c"Alternatives", team.describe())
                .detail(c"Token", team.endpoint(member).token.abbreviated())
                .detail(c"Total", team.len())
                .detail(c"Best", team.nearby())
                .detail(c"Attempts", self.attempts),
        );
    }

    async fn run(&mut self) -> Result<T::Answer, Fault> {
        let mut answer = None;
        while answer.is_none() {
            self.warn_if_slow();
            answer = match (self.choose(), self.first.is_under_way()) {
                (None, false) => self.wait_for_anyone().await?,
                (None, true) => self.wait_for_first().await?,
                (Some(member), true) => self.ask_second(member).await?,
                (Some(member), false) => self.ask_first(member).await?,
            };
            if answer.is_none() {
                self.advance();
            }
        }
        answer.ok_or(Fault::INTERNAL)
    }
}

impl<A> Round<A> {
    fn winner(self) -> Option<A> {
        match self {
            Self::Won(answer) => Some(answer),
            Self::Open | Self::Lost => None,
        }
    }
}

pub async fn balance<T: Team, H: Host>(
    terms: Terms<T, H>,
    outage: &'static Outage,
) -> Result<T::Answer, Fault> {
    let mut balance = Balance::begin(Rc::new(terms), outage);
    balance.run().await
}
