use crustacean_runtime::fault::Fault;

use crate::{incumbents::Stage, refusal::Refusal, worker::WorkerId};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tenure {
    pub master: WorkerId,
    pub registrations: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admission {
    Current,
    Stale,
}

impl Tenure {
    pub fn admits(self, claimed: Self) -> Admission {
        match claimed.master == self.master && claimed.registrations > self.registrations {
            true => Admission::Current,
            false => Admission::Stale,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Proposal {
    Absent,
    Present,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Progress {
    stage: Stage,
}

impl Progress {
    pub fn new(stage: Stage, old_generations: usize) -> Result<Self, Refusal> {
        match (stage, old_generations) {
            (Stage::FullyRecovered, 1..) => Err(Refusal::contradiction(
                "a fully recovered database has no old generations of logs",
            )),
            _ => Ok(Self { stage }),
        }
    }

    pub fn durability(self) -> Durability {
        match self.stage >= Stage::AcceptingCommits {
            true => Durability::Committed,
            false => Durability::Tentative,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Durability {
    Tentative,
    Committed,
}

#[derive(Clone, Copy, Debug)]
pub struct Claim {
    pub tenure: Tenure,
    pub stage: Stage,
    pub old_generations: usize,
    pub proposal: Proposal,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Field {
    Stage,
    PriorLogServers,
    Clients,
    LogSystem,
    Resolvers,
    RecoveryCount,
}

impl Field {
    const ALL: [Self; 6] = [
        Self::Stage,
        Self::PriorLogServers,
        Self::Clients,
        Self::LogSystem,
        Self::Resolvers,
        Self::RecoveryCount,
    ];
}

pub trait Chancery {
    fn acknowledge(&self);
    fn known(&self) -> Tenure;
    fn turn_away(&self);
    fn count_generations(&self);
    fn record(&self);
    fn configure(&self, durability: Durability);
    fn draft(&self);
    fn differs(&self, field: Field) -> bool;
    fn amend(&self, field: Field);
    fn publish(&self);
    fn reconsider(&self);
}

pub fn register(chancery: &impl Chancery, claim: Claim) -> Result<(), Fault> {
    chancery.acknowledge();
    match chancery.known().admits(claim.tenure) {
        Admission::Stale => {
            chancery.turn_away();
            Ok(())
        }
        Admission::Current => adopt(chancery, claim),
    }
}

fn adopt(chancery: &impl Chancery, claim: Claim) -> Result<(), Fault> {
    chancery.count_generations();
    let progress = Progress::new(claim.stage, claim.old_generations)?;
    chancery.record();
    match claim.proposal {
        Proposal::Absent => {}
        Proposal::Present => chancery.configure(progress.durability()),
    }
    chancery.draft();
    let fields = Field::ALL.into_iter();
    let amended = fields.filter(|field| chancery.differs(*field));
    if amended.inspect(|field| chancery.amend(*field)).count() > 0 {
        chancery.publish();
    }
    chancery.reconsider();
    Ok(())
}
