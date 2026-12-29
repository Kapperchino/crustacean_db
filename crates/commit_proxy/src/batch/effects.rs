use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Operation};

use super::{BatchDesk, Domain, Encryption};
use crate::ruling::Ruling;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Opening {
    Awaited,
    Passed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recovery {
    Unforced,
    Forced,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lock {
    Open,
    Locked,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Awareness {
    Unaware,
    Aware,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tenancy {
    Lenient,
    Required,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Unknown,
    Restricted,
    Admitted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Content {
    Empty,
    Filled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Requirement {
    Nothing,
    SystemKeys,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reach {
    Data,
    System,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Coordinators {
    Kept,
    Changed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum RestartStage {
    AwaitCommit,
    ProxyShutdown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Place {
    pub version: usize,
    pub transaction: usize,
}

pub trait Effects: BatchDesk {
    fn resolvers(&self) -> usize;
    fn versions(&self, resolver: usize) -> usize;
    fn transactions_at(&self, resolver: usize, version: usize) -> usize;
    fn foreign_ruling(&self, resolver: usize, place: Place) -> Ruling;
    fn foreign_content(&self, place: Place) -> Content;
    fn tenancy(&self) -> Tenancy;
    fn check_foreign_tenants(&self, place: Place) -> Result<Ruling, Fault>;
    fn apply_foreign(&self, place: Place) -> Result<Recovery, Fault>;
    fn keep_store_commit(&self);
    fn restart_store(&self) -> Result<(), Fault>;
    fn combine_rulings(&self) -> Result<Lock, Fault>;
    fn requirement(&self) -> Requirement;
    fn reach(&self, transaction: usize) -> Reach;
    fn ruling(&self, transaction: usize) -> Ruling;
    fn overrule(&self, transaction: usize, ruling: Ruling);
    fn awareness(&self, transaction: usize) -> Awareness;
    fn standing(&self, tenant: Domain) -> Standing;
    fn report_unknown(&self, tenant: Domain);
    fn note_writer(&self, tenant: Domain);
    fn split_raw_access(&self, transaction: usize) -> Result<(), Fault>;
    fn refuse_access(&self, transaction: usize, fault: &Fault);
    fn apply_own(&self, transaction: usize) -> Result<Recovery, Fault>;
    fn report_restart(&self, stage: RestartStage);
    fn adopt_private_mutations(&self);
    fn finish_effects(&self) -> Result<(), Fault>;
    fn coordinators(&self) -> Coordinators;
    fn change_coordinators(&self) -> Operation<()>;
    fn missing_domains(&self) -> Vec<Domain>;
    fn ask_missing_ciphers(&self, domains: &[Domain]) -> Operation<()>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct State {
    pub opening: Opening,
    pub recovery: Recovery,
}

impl State {
    pub fn new(opening: Opening) -> Self {
        Self {
            opening,
            recovery: Recovery::Unforced,
        }
    }

    fn pass(self, ruling: Ruling) -> Result<Self, Fault> {
        match (self.opening, ruling) {
            (Opening::Passed, _) => Ok(self),
            (Opening::Awaited, Ruling::Committed) => Ok(Self::new(Opening::Passed)),
            (Opening::Awaited, _) => Err(Fault::violated("the first state change commits")),
        }
    }
}

pub fn check_shapes(batch: &impl Effects) -> Result<(), Fault> {
    let shape = |resolver| -> Vec<usize> {
        (0..batch.versions(resolver))
            .map(|version| batch.transactions_at(resolver, version))
            .collect()
    };
    let first = shape(0);
    match (1..batch.resolvers()).all(|resolver| shape(resolver) == first) {
        true => Ok(()),
        false => Err(Fault::violated("resolvers agree on the state changes")),
    }
}

pub fn adopt_foreign(batch: &impl Effects, opening: Opening) -> Result<State, Fault> {
    (0..batch.versions(0)).try_fold(State::new(opening), |state, version| {
        let state = (0..batch.transactions_at(0, version))
            .map(|transaction| Place {
                version,
                transaction,
            })
            .try_fold(state, |state, place| match state.recovery {
                Recovery::Unforced => adopt_transaction(batch, state, place),
                Recovery::Forced => Ok(state),
            })?;
        batch.keep_store_commit();
        match (opening, version) {
            (Opening::Awaited, 0) => {
                batch.restart_store()?;
                let recovery = Recovery::Unforced;
                Ok(State { recovery, ..state })
            }
            _ => Ok(state),
        }
    })
}

fn adopt_transaction(batch: &impl Effects, state: State, place: Place) -> Result<State, Fault> {
    let is_committed = (0..batch.resolvers())
        .all(|resolver| batch.foreign_ruling(resolver, place) == Ruling::Committed);
    let ruling = match (is_committed, batch.tenancy()) {
        (false, _) => Ruling::Conflict,
        (true, Tenancy::Lenient) => Ruling::Committed,
        (true, Tenancy::Required) => batch.check_foreign_tenants(place)?,
    };
    let recovery = match ruling {
        Ruling::Committed => batch.apply_foreign(place)?,
        Ruling::Conflict | Ruling::TooOld | Ruling::TenantFailure => Recovery::Unforced,
    };
    let state = State { recovery, ..state };
    match batch.foreign_content(place) {
        Content::Empty => Ok(state),
        Content::Filled => state.pass(ruling),
    }
}

pub fn settle_rulings(batch: &impl Effects) -> Result<Lock, Fault> {
    let lock = batch.combine_rulings()?;
    match batch.requirement() {
        Requirement::Nothing => {}
        Requirement::SystemKeys => (0..batch.size())
            .filter(|index| batch.ruling(*index) == Ruling::Committed)
            .filter(|index| batch.reach(*index) == Reach::Data)
            .for_each(|index| batch.overrule(index, Ruling::Conflict)),
    }
    Ok(lock)
}

pub fn commits(batch: &impl Effects, lock: Lock, transaction: usize) -> bool {
    batch.ruling(transaction) == Ruling::Committed
        && (lock == Lock::Open || batch.awareness(transaction) == Awareness::Aware)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Applied {
    pub state: State,
    pub committed: usize,
}

pub async fn apply_own(
    batch: &impl Effects,
    first: Opening,
    state: State,
    lock: Lock,
) -> Result<Applied, Fault> {
    let start = Applied {
        state,
        committed: 0,
    };
    let applied =
        (0..batch.size()).try_fold(start, |applied, index| match applied.state.recovery {
            Recovery::Unforced => apply_transaction(batch, applied, lock, index),
            Recovery::Forced => {
                batch.overrule(index, Ruling::Conflict);
                Ok(applied)
            }
        })?;
    match applied.state.recovery {
        Recovery::Unforced => {}
        Recovery::Forced => batch.report_restart(RestartStage::AwaitCommit),
    }
    batch.adopt_private_mutations();
    batch.finish_effects()?;
    change_coordinators(batch, first).await?;
    fetch_missing_ciphers(batch).await?;
    Ok(applied)
}

fn apply_transaction(
    batch: &impl Effects,
    applied: Applied,
    lock: Lock,
    index: usize,
) -> Result<Applied, Fault> {
    let Applied { state, committed } = match check_access(batch, index) {
        Err(fault) => {
            batch.refuse_access(index, &fault);
            batch.overrule(index, Ruling::TenantFailure);
            applied
        }
        Ok(()) if commits(batch, lock, index) => Applied {
            state: State {
                recovery: batch.apply_own(index)?,
                ..applied.state
            },
            committed: applied.committed + 1,
        },
        Ok(()) => applied,
    };
    let state = state.pass(batch.ruling(index))?;
    Ok(Applied { state, committed })
}

fn check_access(batch: &impl Effects, transaction: usize) -> Result<(), Fault> {
    match (batch.tenant(transaction), batch.tenancy()) {
        (None, Tenancy::Lenient) => Ok(()),
        (None, Tenancy::Required) => batch.split_raw_access(transaction),
        (Some(tenant), _) => match (batch.standing(tenant), batch.awareness(transaction)) {
            (Standing::Unknown, _) => {
                batch.report_unknown(tenant);
                Err(Fault::genuine(ErrorCode::TENANT_NOT_FOUND))
            }
            (Standing::Restricted, Awareness::Unaware) => {
                Err(Fault::genuine(ErrorCode::TENANT_LOCKED))
            }
            (Standing::Restricted, Awareness::Aware) | (Standing::Admitted, _) => {
                batch.note_writer(tenant);
                Ok(())
            }
        },
    }
}

async fn change_coordinators(batch: &impl Effects, first: Opening) -> Result<(), Fault> {
    match first {
        Opening::Awaited => Ok(()),
        Opening::Passed => match batch.coordinators() {
            Coordinators::Kept => Ok(()),
            Coordinators::Changed => {
                batch.change_coordinators().await?;
                Err(Fault::violated("a change of coordinators ends the proxy"))
            }
        },
    }
}

async fn fetch_missing_ciphers(batch: &impl Effects) -> Result<(), Fault> {
    match batch.encryption() {
        Encryption::Disabled | Encryption::ClusterAware => Ok(()),
        Encryption::DomainAware => {
            let missing = batch.missing_domains();
            match missing.is_empty() {
                true => Ok(()),
                false => batch.ask_missing_ciphers(&missing).await,
            }
        }
    }
}
