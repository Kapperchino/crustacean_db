use std::{cell::RefCell, future::pending, pin::pin, rc::Rc};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    crew::Crew,
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::{Host, Operation, Site},
    priority::Priority,
    trigger::{Trigger, Watched},
};
use futures::future::{Either, select};

use crate::{
    coordinators::{Coordinators, majority},
    identity::Identity,
    leader::{Leader, Rank, Route, change_of},
    movable::forward_all,
    poll::Poll,
    state::Lag,
    tally::Tally,
};

const MOVED: Fault = Fault::genuine(ErrorCode::COORDINATORS_CHANGED);
const FORWARDING_LIMIT: f64 = 20.0;
const RELAYING: Site = Site {
    component: "LeaderElection",
    number: 1,
};
const RESIGNING: Site = Site {
    component: "LeaderElection",
    number: 2,
};

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct CampaignSettings {
    pub lag: Lag,
    pub remote_wait: f64,
    pub unfit_wait: f64,
    pub polling: f64,
    pub heartbeat: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Acquaintance {
    Never,
    Connected,
}

pub trait Ambition: 'static {
    fn rank(&self) -> Rank;
    fn next_rank(&self) -> Operation<()>;
    fn announce(&self, leader: &Bytes);
    fn record_name(&self) -> Bytes;
    fn note_connected(&self);
    fn adopt(&self, connection: &Bytes) -> Operation<()>;
}

struct Relay<A: Ambition> {
    ambition: Rc<A>,
    latest: Rc<Watched<Bytes>>,
    crew: Crew,
}

impl<A: Ambition> Relay<A> {
    fn start(ambition: Rc<A>, host: impl Host, lag: Lag) -> Self {
        let latest = Rc::new(Watched::default());
        let crew = Crew::default();
        crew.add(Self::carry(ambition.clone(), latest.clone(), host, lag));
        Self {
            ambition,
            latest,
            crew,
        }
    }

    async fn carry(
        ambition: Rc<A>,
        latest: Rc<Watched<Bytes>>,
        host: impl Host,
        lag: Lag,
    ) -> Result<(), Fault> {
        loop {
            lag.wait(&host).await?;
            ambition.announce(&latest.get());
            latest.next_change().await?;
        }
    }
}

impl<A: Ambition> Drop for Relay<A> {
    fn drop(&mut self) {
        self.crew.dismiss();
        self.ambition.announce(&self.latest.get());
    }
}

enum Herald<A: Ambition> {
    Prompt(Rc<A>),
    Late(Relay<A>),
}

impl<A: Ambition> Herald<A> {
    fn announce(&self, leader: &Bytes) {
        match self {
            Self::Prompt(ambition) => ambition.announce(leader),
            Self::Late(relay) => relay.latest.set(leader.clone()),
        }
    }
}

type Pulses = Tally<Operation<bool>, bool>;

struct Ballot {
    nominees: RefCell<Vec<Option<Leader>>>,
    changed: Trigger,
}

impl Ballot {
    fn nominee(&self, coordinator: usize) -> Option<Leader> {
        self.nominees.borrow()[coordinator].clone()
    }

    fn record(&self, coordinator: usize, nominee: Option<Leader>) {
        self.nominees.borrow_mut()[coordinator] = nominee;
        self.changed.fire();
    }

    fn poll(&self) -> Poll {
        Poll::of(&self.nominees.borrow())
    }

    fn names(&self, candidate: &Leader) -> bool {
        self.nominees
            .borrow()
            .iter()
            .flatten()
            .any(|nominee| nominee.change == candidate.change)
    }
}

enum Race {
    Undecided,
    Won,
    Restarted,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Standing {
    Confirmed,
    Replaced,
    Unheard,
}

pub struct Campaign<C: Coordinators, A: Ambition> {
    coordinators: C,
    ambition: Rc<A>,
    settings: CampaignSettings,
    acquaintance: Acquaintance,
}

impl<C: Coordinators, A: Ambition> Campaign<C, A> {
    pub fn new(
        coordinators: C,
        ambition: A,
        settings: CampaignSettings,
        acquaintance: Acquaintance,
    ) -> Self {
        Self {
            coordinators,
            ambition: Rc::new(ambition),
            settings,
            acquaintance,
        }
    }

    pub async fn run(mut self, information: Bytes) -> Result<(), Fault> {
        self.hold_back().await?;
        self.ambition.announce(&Bytes::new());
        let herald = self.herald();
        let leader = self.win(information, &herald).await?;
        let _unanswered = self.lead(leader).await?;
        self.settings.lag.suffer(self.host(), RESIGNING).await
    }

    fn host(&self) -> &C::Host {
        self.coordinators.host()
    }

    async fn hold_back(&self) -> Result<(), Fault> {
        let rank = self.ambition.rank();
        let wait = match (rank.is_misplaced(), rank.is_unfit()) {
            (true, _) => Some(self.settings.remote_wait),
            (false, true) => Some(self.settings.unfit_wait),
            (false, false) => None,
        };
        match wait {
            Some(wait) => self.host().pause(wait, Priority::DEFAULT_DELAY).await,
            None => Ok(()),
        }
    }

    fn herald(&self) -> Herald<A> {
        let (host, lag) = (self.host().clone(), self.settings.lag);
        match lag.occurs(&host, RELAYING) {
            true => Herald::Late(Relay::start(self.ambition.clone(), host, lag)),
            false => Herald::Prompt(self.ambition.clone()),
        }
    }

    async fn win(&mut self, information: Bytes, herald: &Herald<A>) -> Result<Leader, Fault> {
        let ballot = Rc::new(Ballot {
            nominees: RefCell::new(vec![None; self.coordinators.count()]),
            changed: Trigger::default(),
        });
        let mut candidate = Leader {
            change: Identity::NONE,
            information,
            route: Route::Here,
        };
        let mut race = Race::Restarted;
        while let Race::Restarted = race {
            candidate.change = self.coordinators.fresh_identity();
            let previous = candidate.change;
            candidate = candidate.ranked(self.ambition.rank());
            race = self.run_race(&candidate, previous, &ballot, herald).await?;
        }
        Ok(candidate)
    }

    async fn run_race(
        &mut self,
        candidate: &Leader,
        previous: Identity,
        ballot: &Rc<Ballot>,
        herald: &Herald<A>,
    ) -> Result<Race, Fault> {
        let canvass = canvass(&self.coordinators, candidate, previous, ballot);
        let mut patience = None;
        let mut race = Race::Undecided;
        while let Race::Undecided = race {
            let poll = ballot.poll();
            race = match self.react(&poll, candidate, herald).await? {
                Race::Undecided => {
                    patience = match (&poll, ballot.names(candidate)) {
                        (Poll::Elected(_), _) | (_, false) => None,
                        (_, true) => patience.or_else(|| Some(self.patience())),
                    };
                    self.next_signal(&canvass, ballot, &mut patience, candidate)
                        .await?
                }
                decided => decided,
            };
        }
        Ok(race)
    }

    async fn react(
        &mut self,
        poll: &Poll,
        candidate: &Leader,
        herald: &Herald<A>,
    ) -> Result<Race, Fault> {
        match poll {
            Poll::Nobody => Ok(Race::Undecided),
            Poll::Forwarded(leader) => self.follow(&leader.information).await,
            Poll::Favourite(leader) => {
                self.observe(leader, candidate, herald);
                Ok(Race::Undecided)
            }
            Poll::Elected(leader) => {
                self.acquaintance = Acquaintance::Connected;
                self.ambition.note_connected();
                match leader.is_same_person(candidate) {
                    true => {
                        self.host().report(about(c"BecomingLeader", candidate));
                        herald.announce(&leader.information);
                        Ok(Race::Won)
                    }
                    false => {
                        self.observe(leader, candidate, herald);
                        Ok(Race::Undecided)
                    }
                }
            }
        }
    }

    fn observe(&self, leader: &Leader, candidate: &Leader, herald: &Herald<A>) {
        self.host()
            .report(about(c"LeaderChanged", candidate).detail(c"ToID", leader.change.label()));
        if leader.information != candidate.information {
            herald.announce(&leader.information);
        }
    }

    async fn follow(&self, connection: &Bytes) -> Result<Race, Fault> {
        let forwarded = forward_all(&self.coordinators, connection);
        let limit = self.host().pause(FORWARDING_LIMIT, Priority::DEFAULT_DELAY);
        match select(forwarded, limit).await {
            Either::Left((outcome, _)) | Either::Right((outcome, _)) => outcome?,
        }
        match self.acquaintance {
            Acquaintance::Connected => {}
            Acquaintance::Never => self.host().report(
                Event::new(Severity::Alarm, c"IncorrectClusterFileContentsAtConnection")
                    .detail(c"ClusterFile", self.ambition.record_name())
                    .detail(c"StoredConnectionString", self.coordinators.connection())
                    .detail(c"CurrentConnectionString", connection),
            ),
        }
        self.ambition.adopt(connection).await?;
        Err(MOVED)
    }

    fn patience(&self) -> Operation<()> {
        self.host()
            .pause(self.settings.polling * 2.0, Priority::COORDINATION_REPLY)
    }

    async fn next_signal(
        &self,
        canvass: &Crew,
        ballot: &Ballot,
        patience: &mut Option<Operation<()>>,
        candidate: &Leader,
    ) -> Result<Race, Fault> {
        let expired = pin!(async {
            match patience {
                Some(patience) => patience.await,
                None => pending().await,
            }
        });
        let others = select(canvass.failure(), self.ambition.next_rank());
        match select(ballot.changed.next(), select(expired, others)).await {
            Either::Left((changed, _)) => changed.map(|()| Race::Undecided),
            Either::Right((Either::Left((expired, _)), _)) => {
                self.host()
                    .report(about(c"LeaderBadCandidateTimeout", candidate));
                expired.map(|()| Race::Restarted)
            }
            Either::Right((Either::Right((other, _)), _)) => match other {
                Either::Left((failed, _)) => failed.map(|()| Race::Undecided),
                Either::Right((promoted, _)) => promoted.map(|()| Race::Restarted),
            },
        }
    }

    async fn lead(&self, mut leader: Leader) -> Result<Pulses, Fault> {
        let mut standing = Standing::Confirmed;
        let mut pulses = Pulses::new([]);
        while standing == Standing::Confirmed {
            let previous = leader.change;
            leader = leader.ranked(self.ambition.rank());
            if leader.change != previous {
                self.host().report(
                    Event::info(c"ChangeLeaderChangeID")
                        .detail(c"PrevChangeID", previous.label())
                        .detail(c"NewChangeID", leader.change.label()),
                );
            }
            pulses.renew(
                (0..self.coordinators.count())
                    .map(|coordinator| self.coordinators.pulse(coordinator, &leader, previous)),
            );
            standing = self.beat(&leader, &mut pulses).await?;
        }
        Ok(pulses)
    }

    async fn beat(&self, leader: &Leader, pulses: &mut Pulses) -> Result<Standing, Fault> {
        let count = self.coordinators.count();
        let interval = self
            .host()
            .pause(self.settings.heartbeat, Priority::COORDINATION_REPLY);
        let next_beat = select(interval, self.ambition.next_rank());
        let standing = {
            let answered = pin!(pulses.until(|pulses| Standing::among(pulses.given(), count)));
            let limit = self
                .host()
                .pause(self.settings.polling, Priority::DEFAULT_DELAY);
            match select(answered, select(limit, self.ambition.next_rank())).await {
                Either::Left((standing, _)) => standing?,
                Either::Right((Either::Left((expired, _)), _)) => {
                    expired.map(|()| Standing::Unheard)?
                }
                Either::Right((Either::Right((promoted, _)), _)) => {
                    promoted.map(|()| Standing::Confirmed)?
                }
            }
        };
        match standing {
            Standing::Confirmed => {
                let (Either::Left((due, _)) | Either::Right((due, _))) = next_beat.await;
                due?;
            }
            Standing::Replaced => self.host().report(about(c"ReplacedAsLeader", leader)),
            Standing::Unheard => self.report_silence(leader, pulses.answers()),
        }
        Ok(standing)
    }

    fn report_silence<'a>(&self, leader: &Leader, answers: impl Iterator<Item = Option<&'a bool>>) {
        answers.enumerate().for_each(|(coordinator, answer)| {
            let kind = match answer {
                Some(true) => c"LeaderTrueHeartbeat",
                Some(false) => c"LeaderFalseHeartbeat",
                None => c"LeaderNoHeartbeat",
            };
            let address = self.coordinators.address(coordinator);
            self.host()
                .report(about(kind, leader).detail(c"Coordinator", &address));
        });
        self.host().report(about(c"ReleasingLeadership", leader));
    }
}

impl Standing {
    fn among<'a>(answers: impl Iterator<Item = &'a bool>, count: usize) -> Option<Self> {
        let (confirming, denying): (Vec<&bool>, Vec<&bool>) = answers.partition(|answer| **answer);
        let needed = majority(count);
        match (confirming.len() >= needed, denying.len() >= needed) {
            (true, _) => Some(Self::Confirmed),
            (false, true) => Some(Self::Replaced),
            (false, false) => None,
        }
    }
}

fn canvass(
    coordinators: &impl Coordinators,
    candidate: &Leader,
    previous: Identity,
    ballot: &Rc<Ballot>,
) -> Crew {
    let crew = Crew::default();
    (0..coordinators.count()).for_each(|coordinator| {
        crew.add(visit(
            coordinators.clone(),
            coordinator,
            candidate.clone(),
            previous,
            ballot.clone(),
        ));
    });
    crew
}

async fn visit(
    coordinators: impl Coordinators,
    coordinator: usize,
    candidate: Leader,
    previous: Identity,
    ballot: Rc<Ballot>,
) -> Result<(), Fault> {
    let mut nominee = ballot.nominee(coordinator);
    while nominee
        .as_ref()
        .is_none_or(|nominee| nominee.route == Route::Here)
    {
        let known = change_of(nominee.as_ref());
        let answer = coordinators
            .stand(coordinator, &candidate, known, previous)
            .await?;
        let is_news = answer.as_ref().map(|answer| answer.change)
            != nominee.as_ref().map(|nominee| nominee.change);
        if is_news {
            ballot.record(coordinator, answer.clone());
            nominee = answer;
        }
    }
    pending().await
}

fn about(kind: &'static std::ffi::CStr, leader: &Leader) -> Event {
    Event::info(kind).by(Reporter::Entity([
        leader.change.first,
        leader.change.second,
    ]))
}
