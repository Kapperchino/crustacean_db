use crustacean_core::error::ErrorCode;
use crustacean_runtime::fault::Fault;

use crate::lineage::GranuleId;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Stage {
    Initialized,
    Assigned,
    Done,
    Unrecognized,
}

impl Stage {
    pub fn new(stored: u32) -> Result<Self, ErrorCode> {
        match stored {
            0 => Err(Fault::violated("a stored split state is known").code),
            1 => Ok(Self::Initialized),
            2 => Ok(Self::Assigned),
            3 => Ok(Self::Done),
            _ => Ok(Self::Unrecognized),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Heir {
    pub id: GranuleId,
    pub stage: Stage,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Step {
    Settled,
    Stale,
    Advance,
    StopParent,
    RetireParent,
}

fn at(heirs: &[Heir], stage: Stage) -> usize {
    heirs.iter().filter(|heir| heir.stage == stage).count()
}

fn advance(heirs: &[Heir], current: Stage, next: Stage) -> Step {
    let others = heirs.len() - 1;
    match (current, next) {
        (Stage::Assigned, Stage::Done) if at(heirs, Stage::Done) == others => Step::RetireParent,
        (Stage::Initialized, Stage::Assigned) if at(heirs, Stage::Initialized) == 1 => {
            Step::StopParent
        }
        _ => Step::Advance,
    }
}

impl Step {
    pub fn new(heirs: &[Heir], id: GranuleId, next: Stage) -> Result<Self, ErrorCode> {
        let mut own = heirs.iter().filter(|heir| heir.id == id);
        match (heirs.len(), own.next(), own.next()) {
            (0, _, _) if next == Stage::Done => Ok(Self::Settled),
            (2.., Some(heir), None) if heir.stage < next => Ok(advance(heirs, heir.stage, next)),
            (2.., Some(_), None) => Ok(Self::Stale),
            _ => Err(Fault::violated("a granule is split into several known heirs").code),
        }
    }
}
