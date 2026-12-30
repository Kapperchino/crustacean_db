use std::{
    cell::RefCell,
    collections::BTreeMap,
    rc::Rc,
    sync::{Mutex, MutexGuard, PoisonError},
};

use crustacean_core::error::ErrorCode;
use crustacean_native_client::lifetime::Flight;
use crustacean_native_network::station::Native;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Hosted, Operation},
};
use futures::FutureExt;

use crate::attempt::Attempt;

const USUAL_CHANCE: f64 = 0.25;
pub const RARE: f64 = 0.01;

const READ_FAULTS: [ErrorCode; 2] = [ErrorCode::TRANSACTION_TOO_OLD, ErrorCode::FUTURE_VERSION];
const COMMIT_FAULTS: [ErrorCode; 5] = [
    ErrorCode::NOT_COMMITTED,
    ErrorCode::TRANSACTION_TOO_OLD,
    ErrorCode::COMMIT_PROXY_MEMORY_LIMIT_EXCEEDED,
    ErrorCode::GRV_PROXY_MEMORY_LIMIT_EXCEEDED,
    ErrorCode::COMMIT_UNKNOWN_RESULT,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Spot {
    Value,
    Range,
    BeforeCommit,
    AfterCommit,
    CommitOfOwnWrites,
    CommitWithoutOwnWrites,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Power {
    #[default]
    Off,
    On,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Section {
    Dormant,
    Active,
}

struct Plan {
    power: Power,
    activation: f64,
    firing: f64,
    sections: BTreeMap<Spot, Section>,
}

pub struct Mischief(Mutex<Plan>);

impl Default for Mischief {
    fn default() -> Self {
        Self(Mutex::new(Plan {
            power: Power::Off,
            activation: USUAL_CHANCE,
            firing: USUAL_CHANCE,
            sections: BTreeMap::new(),
        }))
    }
}

impl Mischief {
    fn plan(&self) -> MutexGuard<'_, Plan> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn turn(&self, power: Power) {
        self.plan().power = power;
    }

    pub fn activate_with(&self, chance: f64) {
        let mut plan = self.plan();
        plan.sections.clear();
        plan.activation = chance;
    }

    pub fn fire_with(&self, chance: f64) {
        self.plan().firing = chance;
    }

    fn section(&self, spot: Spot, host: &impl Host) -> (Section, f64) {
        let mut plan = self.plan();
        let (activation, firing) = (plan.activation, plan.firing);
        match plan.power {
            Power::Off => (Section::Dormant, firing),
            Power::On => {
                let section = plan.sections.entry(spot).or_insert_with(|| {
                    match host.uniform() < activation {
                        true => Section::Active,
                        false => Section::Dormant,
                    }
                });
                (*section, firing)
            }
        }
    }

    pub fn strikes(&self, spot: Spot, host: &impl Host) -> bool {
        let (section, firing) = self.section(spot, host);
        section == Section::Active && host.uniform() < firing
    }

    pub fn strikes_with(&self, spot: Spot, chance: f64, host: &impl Host) -> bool {
        let (section, _) = self.section(spot, host);
        section == Section::Active && host.uniform() < chance
    }

    pub fn disturb_read(&self, spot: Spot, host: &impl Host) -> Result<(), Fault> {
        match self.strikes_with(spot, RARE, host) {
            true => Err(chosen(&READ_FAULTS, host)),
            false => Ok(()),
        }
    }

    pub fn disturb_commit(&self, host: &impl Host) -> Result<(), Fault> {
        match self.strikes(Spot::BeforeCommit, host) {
            true => Err(chosen(&COMMIT_FAULTS, host)),
            false => Ok(()),
        }
    }
}

fn chosen(codes: &[ErrorCode], host: &impl Host) -> Fault {
    Fault::genuine(codes[host.between(0..codes.len() as i64) as usize])
}

#[derive(Clone)]
pub struct LostCommit {
    attempt: Rc<Attempt>,
    sent: Rc<RefCell<Option<Rc<Attempt>>>>,
}

impl LostCommit {
    pub fn of(attempt: &Rc<Attempt>) -> Self {
        Self {
            attempt: attempt.clone(),
            sent: Rc::default(),
        }
    }
}

impl Hosted for LostCommit {
    type Host = Native;

    fn host(&self) -> &Native {
        self.attempt.database().host()
    }
}

impl Flight for LostCommit {
    fn read_version(&self) -> Operation<()> {
        let version = self.attempt.version().promised();
        async move { version.await.map(drop) }.boxed_local()
    }

    fn interrupt(&self, fault: Fault) {
        let sent = self.attempt.sent_at(self.attempt.known_version());
        self.sent.replace(Some(sent));
        self.attempt.interrupt(fault);
    }

    fn commit(&self) -> Operation<()> {
        let sent = self.sent.borrow_mut().take();
        async move { sent.ok_or(Fault::INTERNAL)?.commit().await }.boxed_local()
    }
}

#[cfg(test)]
mod tests {
    use crustacean_reactor::{journal::Silence, reactor::Reactor};

    use super::*;

    #[test]
    fn mischief_is_done_only_when_asked_for() {
        let host = Reactor::new(Default::default(), Silence).unwrap();
        let mischief = Mischief::default();
        mischief.activate_with(1.0);
        mischief.fire_with(1.0);
        assert!(!mischief.strikes(Spot::AfterCommit, &host));
        mischief.turn(Power::On);
        assert!(mischief.strikes(Spot::AfterCommit, &host));
        assert!(mischief.disturb_commit(&host).is_err());
        mischief.activate_with(0.0);
        assert!(!mischief.strikes(Spot::AfterCommit, &host));
    }
}
