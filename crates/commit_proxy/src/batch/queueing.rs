use crustacean_runtime::{
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
};

use super::{BatchDesk, COMPONENT, Measure, Milestone, Phase, Queue, Visit};

const REJECTION: Site = Site {
    component: COMPONENT,
    number: 844,
};
const REJECTION_CHANCE: f64 = 0.01;

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct ResetRule {
    pub most_batches: i64,
    pub pause: f64,
}

impl ResetRule {
    pub fn is_due(&self, behind: i64, since_reset: f64) -> bool {
        behind > self.most_batches && since_reset > self.pause
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusals {
    Allowed,
    Forbidden,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct QueueRule {
    pub reset: ResetRule,
    pub longest_wait: f64,
    pub refusals: Refusals,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lead {
    Nothing,
    SystemKey,
    Blind,
    Checked,
    Tenant,
}

impl Lead {
    fn may_be_refused(self) -> bool {
        match self {
            Self::SystemKey | Self::Blind => false,
            Self::Nothing | Self::Checked | Self::Tenant => true,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admission {
    Granted,
    Refused,
}

pub trait Queueing: BatchDesk {
    fn queue_rule(&self) -> QueueRule;
    fn last_master_reset(&self) -> f64;
    fn reset_master(&self);
    fn lead(&self, transaction: usize) -> Lead;
    fn refuse(&self, waited: f64);
    fn answer_refused(&self);
    fn time_release(&self);
    fn ask_version(&self) -> Operation<()>;
    fn adopt_version(&self);
}

pub async fn queue(batch: &impl Queueing) -> Result<Admission, Fault> {
    let host = batch.host();
    let rule = batch.queue_rule();
    let _visit = Visit::begin(batch, Phase::Queueing);
    let entered = host.now();
    let since_reset = entered - batch.last_master_reset();
    if rule
        .reset
        .is_due(batch.behind(Queue::Versions), since_reset)
    {
        batch.reset_master();
    }
    batch.turn(Queue::Versions).await?;
    let waited = host.now() - entered;
    batch.measure(Measure::Queueing, waited);
    let admission = admission(batch, &rule, waited);
    match admission {
        Admission::Refused => {
            batch.refuse(waited);
            batch.turn(Queue::Logs).await?;
            batch.answer_refused();
        }
        Admission::Granted => {
            batch.time_release();
            batch.mark(Milestone::GettingVersion);
            let asked = host.now();
            batch.ask_version().await?;
            batch.measure(Measure::CommitVersion, host.now() - asked);
            batch.adopt_version();
            batch.mark(Milestone::GotVersion);
        }
    }
    Ok(admission)
}

fn admission(batch: &impl Queueing, rule: &QueueRule, waited: f64) -> Admission {
    let host = batch.host();
    let is_stale = match (waited > rule.longest_wait, host.setting()) {
        (true, _) => true,
        (false, Setting::Simulated) => host.misbehaves(REJECTION, Odds::Chance(REJECTION_CHANCE)),
        (false, Setting::Real) => false,
    };
    let may_be_refused = || (0..batch.size()).all(|index| batch.lead(index).may_be_refused());
    match (is_stale, rule.refusals) {
        (true, Refusals::Allowed) if may_be_refused() => Admission::Refused,
        _ => Admission::Granted,
    }
}
