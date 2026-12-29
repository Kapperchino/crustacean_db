use crustacean_core::{chained::ChainedMap, error::ErrorCode};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
};

use super::{
    Measure, Milestone, Phase, Visit,
    effects::{Effects, Recovery, RestartStage, commits},
    processing::Processed,
};
use crate::{pipeline::Announcement, ruling::Ruling};

const PAGE: usize = 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Identity {
    Anonymous,
    Repeatable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Curiosity {
    Satisfied,
    WantsConflicts,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Refusal {
    TooOld,
    Conflict,
}

pub trait Answering: Effects {
    fn confirm_version(&self);
    fn acknowledge_store(&self) -> Result<(), Fault>;
    fn announcement(&self) -> Announcement;
    fn announce(&self) -> Operation<()>;
    fn advance_committed(&self) -> Result<(), Fault>;
    fn begin_answers(&self);
    fn identity(&self, transaction: usize) -> Identity;
    fn curiosity(&self, transaction: usize) -> Curiosity;
    fn answer_committed(&self, transaction: usize);
    fn answer_conflicts(&self, transaction: usize) -> Result<(), Fault>;
    fn refuse_commit(&self, transaction: usize, refusal: Refusal);
    fn check_answered(&self, transaction: usize) -> Result<(), Fault>;
    fn record_latency(&self, transaction: usize, ended: f64);
    fn expect_ids(&self, page: u8, count: i16);
    fn count_answers(&self, committed: usize);
    fn since_coalesced(&self) -> f64;
    fn coalesce_interval(&self) -> f64;
    fn regions(&self) -> usize;
    fn coalesce(&self);
    fn report_regions(&self);
    fn adapt_interval(&self);
    fn released(&self) -> Operation<()>;
}

pub async fn answer(batch: &impl Answering, processed: Processed) -> Result<(), Fault> {
    let host = batch.host();
    let began = host.now();
    let _visit = Visit::begin(batch, Phase::Replies);
    batch.confirm_version();
    batch.mark(Milestone::Logged);
    batch.acknowledge_store()?;
    match batch.announcement() {
        Announcement::Superseded => {}
        Announcement::Needed => batch.announce().await?,
    }
    batch.mark(Milestone::Announced);
    batch.advance_committed()?;
    match processed.recovery {
        Recovery::Unforced => {}
        Recovery::Forced => {
            batch.report_restart(RestartStage::ProxyShutdown);
            Err(Fault::genuine(ErrorCode::WORKER_REMOVED))?;
        }
    }
    answer_all(batch, processed)?;
    batch.count_answers(processed.committed);
    if batch.since_coalesced() > batch.coalesce_interval() {
        coalesce(batch);
    }
    batch.adapt_interval();
    batch.release_memory();
    batch.released().await?;
    batch.measure(Measure::Replies, host.now() - began);
    Ok(())
}

fn answer_all(batch: &impl Answering, processed: Processed) -> Result<(), Fault> {
    batch.begin_answers();
    let ended = batch.host().timer();
    let mut repeatable: ChainedMap<i64, i16> = ChainedMap::default();
    for transaction in 0..batch.size() {
        match commits(batch, processed.lock, transaction) {
            true => {
                match batch.identity(transaction) {
                    Identity::Anonymous => {}
                    Identity::Repeatable => {
                        let page = (transaction / PAGE) as i64;
                        let count = repeatable.get(&page).copied().unwrap_or_default();
                        repeatable.insert(page, count + 1);
                    }
                }
                batch.answer_committed(transaction);
            }
            false => refuse(batch, transaction)?,
        }
        batch.record_latency(transaction, ended);
    }
    repeatable
        .iter()
        .for_each(|(page, count)| batch.expect_ids(*page as u8, *count));
    Ok(())
}

fn refuse(batch: &impl Answering, transaction: usize) -> Result<(), Fault> {
    match batch.ruling(transaction) {
        Ruling::TooOld => {
            batch.refuse_commit(transaction, Refusal::TooOld);
            Ok(())
        }
        Ruling::TenantFailure => batch.check_answered(transaction),
        Ruling::Conflict | Ruling::Committed => match batch.curiosity(transaction) {
            Curiosity::Satisfied => {
                batch.refuse_commit(transaction, Refusal::Conflict);
                Ok(())
            }
            Curiosity::WantsConflicts => batch.answer_conflicts(transaction),
        },
    }
}

fn coalesce(batch: &impl Answering) {
    let known = batch.regions();
    batch.coalesce();
    if batch.regions() != known {
        batch.report_regions();
    }
}
