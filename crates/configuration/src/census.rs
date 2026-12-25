use std::{
    cell::{Cell, RefCell},
    cmp::Ordering,
    collections::BTreeMap,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    crew::Crew,
    event::{Event, Reporter},
    fault::Fault,
    host::Host,
    promise::{Promise, Promised},
};
use futures::future::try_join_all;

use crate::{
    archive::Enrolment,
    follower::{Quorum, Rollforward, Standing, Wanted},
    followers::{Errand, Followers, Party},
};

const BEGINNING: Version = Version(0);
const UNREGISTERED: Fault = Fault::genuine(ErrorCode::FUTURE_VERSION);
const SILENCES: [ErrorCode; 3] = [
    ErrorCode::TIMED_OUT,
    ErrorCode::FUTURE_VERSION,
    ErrorCode::BROKEN_PROMISE,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Support {
    Quorum,
    Plurality,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Agreement {
    pub before: Version,
    pub committed: Version,
    pub support: Support,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ZeroPolicy {
    Trusted,
    Overruled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Horizon {
    pub seen: Version,
    pub compacted: Version,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Agreed(Version),
    Divided,
    Undecided,
}

#[derive(Default)]
struct Ballots {
    supporters: BTreeMap<Version, Vec<usize>>,
    committed: BTreeMap<Bytes, Version>,
    received: usize,
    compacted: Version,
    live: Version,
}

impl Ballots {
    fn add(&mut self, member: usize, address: Bytes, standing: Standing) {
        let committed = standing.generation.committed;
        self.received += 1;
        self.compacted = self.compacted.max(standing.compacted);
        self.live = self.live.max(standing.generation.live);
        self.committed.insert(address, committed);
        self.supporters.entry(committed).or_default().push(member);
    }

    fn supporters_of(&self, version: Version) -> Vec<usize> {
        self.supporters.get(&version).cloned().unwrap_or_default()
    }

    fn largest(&self) -> Version {
        self.supporters
            .last_key_value()
            .map_or(BEGINNING, |(version, _)| *version)
            .max(BEGINNING)
    }

    fn answers(&self) -> usize {
        self.supporters.values().map(Vec::len).sum()
    }

    fn stage(&self, own: Version, members: usize) -> Stage {
        let majority = members / 2 + 1;
        let strongest = self.supporters.values().map(Vec::len).max().unwrap_or(0);
        let outstanding = members.saturating_sub(self.received);
        match self.supporters_of(own).len() >= majority {
            true => Stage::Agreed(own),
            false if strongest + outstanding < majority => Stage::Divided,
            false => Stage::Undecided,
        }
    }
}

struct Poll<F> {
    followers: Rc<F>,
    horizon: Horizon,
    zero: ZeroPolicy,
    ballots: RefCell<Ballots>,
    quorum: Cell<Quorum>,
    verdict: Promise<Agreement>,
}

impl<F: Followers> Poll<F> {
    async fn consult(self: Rc<Self>, member: usize) -> Result<(), Fault> {
        match self.visit(member).await {
            Err(fault) if fault != Fault::CANCELLED => {
                self.excuse(fault);
                Ok(())
            }
            outcome => outcome,
        }
    }

    async fn visit(&self, member: usize) -> Result<(), Fault> {
        let standing = self.followers.standing(member).await?;
        (standing.enrolment == Enrolment::Registered)
            .then_some(())
            .ok_or(UNREGISTERED)?;
        let own = self.enter(member, standing);
        let agreement = self.verdict.promised().await?;
        match own < agreement.committed {
            true => {
                self.catch_up(member, own, agreement, standing.compacted)
                    .await
            }
            false => Ok(()),
        }
    }

    fn enter(&self, member: usize, standing: Standing) -> Version {
        let own = standing.generation.committed;
        let address = self.followers.address(member);
        self.ballots.borrow_mut().add(member, address, standing);
        let stage = self.ballots.borrow().stage(own, self.followers.count());
        let largest = self.ballots.borrow().largest();
        match stage {
            Stage::Agreed(BEGINNING)
                if self.zero == ZeroPolicy::Overruled && largest > BEGINNING =>
            {
                self.quorum.set(Quorum::SpecialZero);
                self.decide(BEGINNING, largest, Support::Quorum);
                largest
            }
            Stage::Agreed(version) => {
                self.decide(self.horizon.seen, version, Support::Quorum);
                own
            }
            Stage::Divided => {
                self.decide(self.horizon.seen, largest, Support::Plurality);
                own
            }
            Stage::Undecided => own,
        }
    }

    fn decide(&self, before: Version, committed: Version, support: Support) {
        self.verdict.settle(Ok(Agreement {
            before,
            committed,
            support,
        }));
    }

    async fn catch_up(
        &self,
        member: usize,
        own: Version,
        agreement: Agreement,
        compacted: Version,
    ) -> Result<(), Fault> {
        match self.repair(member, own, agreement, compacted).await {
            Err(fault) if fault.code == ErrorCode::TRANSACTION_TOO_OLD => {
                self.followers.host().report(
                    Event::info(c"ConsumerConfigNodeRollforwardError")
                        .by(Reporter::Nobody)
                        .because(fault),
                );
                Ok(())
            }
            outcome => outcome,
        }
    }

    async fn repair(
        &self,
        member: usize,
        own: Version,
        agreement: Agreement,
        compacted: Version,
    ) -> Result<(), Fault> {
        let target = agreement.committed;
        let rollback = match own.cmp(&agreement.before) {
            Ordering::Greater => Some(agreement.before),
            Ordering::Less => Some(Version(own.0 - 1).max(self.horizon.compacted)),
            Ordering::Equal => None,
        }
        .map(|rollback| rollback.max(compacted));
        let readers = self.ballots.borrow().supporters_of(target);
        let party = self.followers.gather(&readers, Errand::Repair).await?;
        let folded = self.ballots.borrow().compacted;
        let wanted = Wanted {
            seen: rollback.unwrap_or(own).max(folded),
            until: target,
        };
        let changes = party.changes(wanted).await?;
        let request = Rollforward {
            rollback,
            known: own,
            target,
            changes,
            quorum: self.quorum.get(),
        };
        self.followers.roll_forward(member, &request).await
    }

    fn excuse(&self, fault: Fault) {
        let members = self.followers.count();
        self.ballots.borrow_mut().received += 1;
        let (received, answers, largest) = {
            let ballots = self.ballots.borrow();
            (ballots.received, ballots.answers(), ballots.largest())
        };
        match (SILENCES.contains(&fault.code), received == members) {
            (false, _) => self.verdict.settle(Err(fault)),
            (true, false) => {}
            (true, true) if answers > members / 2 => {
                self.decide(self.horizon.seen, largest, Support::Plurality);
            }
            (true, true) => self.verdict.settle(Err(fault)),
        }
    }
}

pub struct Census<F> {
    poll: Rc<Poll<F>>,
    visits: Vec<Promised<()>>,
    _crew: Crew,
}

impl<F: Followers> Census<F> {
    pub fn taken(followers: Rc<F>, horizon: Horizon, zero: ZeroPolicy) -> Self {
        let members = followers.count();
        let poll = Rc::new(Poll {
            followers,
            horizon,
            zero,
            ballots: RefCell::default(),
            quorum: Cell::new(Quorum::Usual),
            verdict: Promise::default(),
        });
        let crew = Crew::default();
        let visits = (0..members)
            .map(|member| crew.launch(poll.clone().consult(member)))
            .collect();
        Self {
            poll,
            visits,
            _crew: crew,
        }
    }

    pub fn verdict(&self) -> Promised<Agreement> {
        self.poll.verdict.promised()
    }

    pub fn finished(&self) -> impl Future<Output = Result<(), Fault>> + use<F> {
        let visits = try_join_all(self.visits.clone());
        async { visits.await.map(|_| ()) }
    }

    pub fn readers(&self, version: Version) -> Vec<usize> {
        self.poll.ballots.borrow().supporters_of(version)
    }

    pub fn live(&self) -> Version {
        self.poll.ballots.borrow().live
    }

    pub fn quorum(&self) -> Quorum {
        self.poll.quorum.get()
    }

    pub fn smallest_committed(&self) -> Option<Version> {
        let ballots = self.poll.ballots.borrow();
        (ballots.committed.len() == self.poll.followers.count())
            .then(|| ballots.committed.values().min().copied())
            .flatten()
    }
}
