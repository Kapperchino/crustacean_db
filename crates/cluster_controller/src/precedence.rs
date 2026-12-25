use std::rc::Rc;

use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::future::{Either, pending, select};

use crate::{class::Fitness, worker::Candidacy};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Proximity {
    Primary,
    Remote,
    Preferred,
    Unknown,
    NotPreferred,
    Bad,
}

impl Proximity {
    const ALL: [Self; 6] = [
        Self::Primary,
        Self::Remote,
        Self::Preferred,
        Self::Unknown,
        Self::NotPreferred,
        Self::Bad,
    ];
}

impl From<u8> for Proximity {
    fn from(code: u8) -> Self {
        let known = Self::ALL.get(usize::from(code)).copied();
        known.unwrap_or(Self::Bad)
    }
}

pub type DataCenter = Option<Vec<u8>>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Preference(pub Rc<[DataCenter]>);

impl Preference {
    pub fn proximity(&self, data_center: &DataCenter) -> Proximity {
        let place = self.0.iter().take(2).position(|other| other == data_center);
        match (self.0.len(), place) {
            (0, _) => Proximity::Unknown,
            (1, Some(_)) => Proximity::Preferred,
            (1, None) => Proximity::NotPreferred,
            (_, Some(0)) => Proximity::Primary,
            (_, Some(_)) => Proximity::Remote,
            (_, None) => Proximity::Bad,
        }
    }

    pub fn announcements(&self, rank: Fitness, others: Vec<Elector>) -> Vec<Announcement> {
        others
            .into_iter()
            .filter(|elector| match rank {
                Fitness::Never => true,
                _ => elector.candidacy == Candidacy::Eligible && elector.fitness == rank,
            })
            .filter_map(|elector| {
                let proximity = self.proximity(&elector.candidate.data_center);
                let announcement = Announcement {
                    index: elector.index,
                    proximity,
                };
                (elector.candidate.proximity != proximity).then_some(announcement)
            })
            .collect()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sequence {
    ControllerFirst,
    OthersFirst,
}

impl Sequence {
    pub fn moving(current: Proximity, next: Proximity) -> Self {
        match current > next {
            true => Self::ControllerFirst,
            false => Self::OthersFirst,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Proposal {
    pub sequence: Sequence,
    pub preference: Option<Preference>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Candidate {
    pub data_center: DataCenter,
    pub proximity: Proximity,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Elector {
    pub index: usize,
    pub candidate: Candidate,
    pub fitness: Fitness,
    pub candidacy: Candidacy,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Announcement {
    pub index: usize,
    pub proximity: Proximity,
}

pub trait Precinct {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn desired(&self) -> Option<Preference>;
    fn desired_change(&self) -> Operation<()>;
    fn proposal(&self) -> Proposal;
    fn proposal_change(&self) -> Operation<()>;
    fn propose(&self, proposal: &Proposal);
    fn adopt(&self, proposal: &Proposal);
    fn controller(&self) -> Candidate;
    fn inform_controller(&self, proximity: Proximity);
    fn others(&self) -> Vec<Elector>;
    fn inform(&self, announcement: Announcement);
}

#[derive(Clone, Copy, Debug)]
pub struct Calendar {
    pub registration: f64,
    pub quiet: f64,
    pub rank: f64,
}

pub struct Succession<P> {
    pub precinct: P,
    pub calendar: Calendar,
}

impl<P: Precinct> Succession<P> {
    pub async fn follow_desired(self) -> Result<(), Fault> {
        self.pause(self.calendar.registration).await?;
        loop {
            let change = self.precinct.desired_change();
            self.propose(self.precinct.desired()).await?;
            change.await?;
        }
    }

    pub async fn follow_proposals(self) -> Result<(), Fault> {
        let mut quiet = self.pause(self.calendar.quiet);
        let mut change = self.precinct.proposal_change();
        loop {
            match select(&mut change, &mut quiet).await {
                Either::Left((changed, _)) => {
                    changed?;
                    quiet = self.pause(self.calendar.quiet);
                    change = self.precinct.proposal_change();
                }
                Either::Right((elapsed, _)) => {
                    elapsed?;
                    quiet = Box::pin(pending());
                    change = self.precinct.proposal_change();
                    self.adopt(self.precinct.proposal()).await?;
                }
            }
        }
    }

    fn pause(&self, seconds: f64) -> Operation<()> {
        let host = self.precinct.host();
        host.pause(seconds, Priority::DEFAULT_DELAY)
    }

    fn report(&self, event: Event) {
        self.precinct.host().report(event);
    }

    async fn propose(&self, desired: Option<Preference>) -> Result<(), Fault> {
        match desired {
            None => {
                self.precinct.propose(&Proposal {
                    sequence: Sequence::OthersFirst,
                    preference: None,
                });
                Ok(())
            }
            Some(preference) => {
                let controller = self.precinct.controller();
                let proximity = preference.proximity(&controller.data_center);
                let sequence = Sequence::moving(controller.proximity, proximity);
                self.precinct.propose(&Proposal {
                    sequence,
                    preference: Some(preference.clone()),
                });
                self.report(
                    Event::info(c"UpdateChangingDatacenter")
                        .detail(c"OldFitness", controller.proximity as i64)
                        .detail(c"NewFitness", proximity as i64),
                );
                match sequence {
                    Sequence::ControllerFirst => {
                        self.precinct.inform_controller(proximity);
                        Ok(())
                    }
                    Sequence::OthersFirst => self.roll_out(&preference).await,
                }
            }
        }
    }

    async fn adopt(&self, proposal: Proposal) -> Result<(), Fault> {
        self.precinct.adopt(&proposal);
        if proposal.preference.is_some() {
            let first = i64::from(proposal.sequence == Sequence::ControllerFirst);
            self.report(Event::info(c"UpdateChangedDatacenter").detail(c"CCFirst", first));
        }
        match (proposal.preference, proposal.sequence) {
            (None, _) => Ok(()),
            (Some(preference), Sequence::OthersFirst) => {
                let controller = self.precinct.controller();
                let proximity = preference.proximity(&controller.data_center);
                match controller.proximity == proximity {
                    true => {}
                    false => self.precinct.inform_controller(proximity),
                }
                Ok(())
            }
            (Some(preference), Sequence::ControllerFirst) => self.roll_out(&preference).await,
        }
    }

    async fn roll_out(&self, preference: &Preference) -> Result<(), Fault> {
        for rank in Fitness::ALL {
            let announcements = preference.announcements(rank, self.precinct.others());
            announcements
                .iter()
                .for_each(|announcement| self.precinct.inform(*announcement));
            match (rank, announcements.as_slice()) {
                (Fitness::Never, _) | (_, []) => {}
                _ => self.pause(self.calendar.rank).await?,
            }
        }
        Ok(())
    }
}
