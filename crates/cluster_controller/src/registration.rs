use crate::{
    class::ProcessClass,
    precedence::{Preference, Proposal, Sequence},
    worker::WorkerId,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Generation(pub i64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Record {
    pub worker: WorkerId,
    pub generation: Generation,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Acquaintance {
    Stranger,
    Successor,
    Current,
    Outdated,
}

impl Record {
    pub fn acquaintance(self, known: Option<Self>) -> Acquaintance {
        match known {
            None => Acquaintance::Stranger,
            Some(known) if known.worker != self.worker => Acquaintance::Successor,
            Some(known) if self.generation >= known.generation => Acquaintance::Current,
            Some(_) => Acquaintance::Outdated,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClassSource {
    Process,
    Database,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClassDirectory {
    Unread,
    Unlisted,
    Listed(ClassSource),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClassChoice {
    Requested,
    Initial,
    Listed,
}

impl ClassDirectory {
    pub fn choice(self, acquaintance: Acquaintance, initial: ProcessClass) -> ClassChoice {
        match (acquaintance, self, initial) {
            (Acquaintance::Outdated, _, _) | (_, Self::Unread, _) => ClassChoice::Requested,
            (_, Self::Listed(ClassSource::Database), _)
            | (_, Self::Listed(ClassSource::Process), ProcessClass::Unset) => ClassChoice::Listed,
            (_, Self::Listed(ClassSource::Process) | Self::Unlisted, _) => ClassChoice::Initial,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Seat {
    Controller,
    Other,
}

impl Seat {
    pub fn preference<'a>(
        self,
        proposed: &'a Proposal,
        adopted: &'a Proposal,
    ) -> Option<&'a Preference> {
        let source = match (self, proposed.sequence) {
            (Self::Controller, Sequence::ControllerFirst)
            | (Self::Other, Sequence::OthersFirst) => proposed,
            (Self::Controller, Sequence::OthersFirst)
            | (Self::Other, Sequence::ControllerFirst) => adopted,
        };
        source.preference.as_ref()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Residence {
    Home,
    Abroad,
}

#[derive(Clone, Copy, Debug)]
pub struct Arrival {
    pub newcomer: WorkerId,
    pub residence: Residence,
    pub recruit: Option<WorkerId>,
    pub incumbent: Option<WorkerId>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reception {
    TurnedAway,
    Expected,
    AlreadySeated,
    Seated,
    Superseding,
}

impl Arrival {
    pub fn reception(&self) -> Reception {
        let known = |other: Option<WorkerId>| other.map(|other| other == self.newcomer);
        match (self.residence, known(self.recruit), known(self.incumbent)) {
            (Residence::Abroad, _, _) | (_, Some(false), _) => Reception::TurnedAway,
            (Residence::Home, Some(true), _) => Reception::Expected,
            (Residence::Home, None, None) => Reception::Seated,
            (Residence::Home, None, Some(true)) => Reception::AlreadySeated,
            (Residence::Home, None, Some(false)) => Reception::Superseding,
        }
    }
}
