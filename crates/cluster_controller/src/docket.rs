use std::ffi::CStr;

use crustacean_runtime::{event::Event, fault::Fault, host::Host};

use crate::refusal::Refusal;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Primary,
    Remote,
    Storage,
    BlobWorker,
}

impl Kind {
    fn excuses(self) -> &'static [Refusal] {
        match self {
            Self::Primary | Self::Remote => &[Refusal::NoMoreServers, Refusal::OperationFailed],
            Self::Storage | Self::BlobWorker => &[Refusal::NoMoreServers],
        }
    }

    fn alarm(self) -> &'static CStr {
        match self {
            Self::Primary => c"RecruitTLogsRequestError",
            Self::Remote => c"RecruitRemoteTLogsRequestError",
            Self::Storage => c"RecruitStorageError",
            Self::BlobWorker => c"RecruitBlobWorkerError",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Case {
    Expired,
    Premature,
    Open,
}

pub trait Docket {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn kind(&self) -> Kind;
    fn pending(&self) -> usize;
    fn case(&self, index: usize) -> Case;
    fn expire(&self, index: usize);
    fn grant(&self, index: usize) -> Result<(), Fault>;
    fn postpone(&self, index: usize, fault: Fault);
    fn strike(&self, index: usize);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ruling {
    Settled,
    Postponed,
}

pub fn clear(docket: &impl Docket) -> Result<(), Fault> {
    let mut index = 0;
    while index < docket.pending() {
        match hear(docket, index)? {
            Ruling::Settled => docket.strike(index),
            Ruling::Postponed => index += 1,
        }
    }
    Ok(())
}

fn hear(docket: &impl Docket, index: usize) -> Result<Ruling, Fault> {
    let heard = match docket.case(index) {
        Case::Premature => Err(Refusal::NoMoreServers.into()),
        Case::Open => docket.grant(index),
        Case::Expired => {
            docket.expire(index);
            Ok(())
        }
    };
    heard
        .map(|()| Ruling::Settled)
        .or_else(|fault| postpone(docket, index, fault))
}

fn postpone(docket: &impl Docket, index: usize, fault: Fault) -> Result<Ruling, Fault> {
    let mut excuses = docket.kind().excuses().iter();
    match excuses.any(|excuse| fault == Fault::from(*excuse)) {
        true => {
            docket.postpone(index, fault);
            Ok(Ruling::Postponed)
        }
        false => {
            let event = Event::error(docket.kind().alarm()).because(fault);
            docket.host().report(event);
            Err(fault)
        }
    }
}
