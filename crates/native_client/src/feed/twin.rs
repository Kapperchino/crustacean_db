use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::{TryFutureExt, future::pending};

use super::check::{FeedCheck, Mismatch, Side, Verdict};
use crate::race::first;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Difference {
    pub storage: Version,
    pub test: Version,
    pub matches: i64,
    pub last_match: Version,
    pub popped: Version,
}

pub trait TwinFeed: Host {
    fn consult<T>(&self, question: impl FnOnce(&mut FeedCheck) -> T) -> T;
    fn hear_storage(&self) -> Operation<i64>;
    fn hear_test(&self) -> Operation<()>;
    fn adopt_test(&self);
    fn count_timeout(&self);
    fn blame(&self, side: Side, fault: Fault);
    fn record(&self, difference: Difference);
    fn complete(&self);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Comparing,
    Complete,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Heard {
    Reply,
    Silence,
}

fn completed(twin: &impl TwinFeed) -> Stage {
    twin.complete();
    Stage::Complete
}

fn close(twin: &impl TwinFeed, side: Side) -> Stage {
    let is_over = twin.consult(|check| {
        check.end(side);
        check.has_ended(side.other())
    });
    match is_over {
        true => completed(twin),
        false => Stage::Comparing,
    }
}

async fn hear_storage(twin: &impl TwinFeed) -> Result<Stage, Fault> {
    match twin.hear_storage().await {
        Ok(version) => {
            twin.consult(|check| check.add(Side::Storage, Version(version)));
            Ok(Stage::Comparing)
        }
        Err(fault) => match fault.code {
            ErrorCode::END_OF_STREAM => Ok(close(twin, Side::Storage)),
            ErrorCode::OPERATION_CANCELLED => Err(fault),
            _ => {
                twin.complete();
                twin.blame(Side::Storage, fault);
                Err(fault)
            }
        },
    }
}

async fn silence(twin: &impl TwinFeed, patience: f64) -> Result<Heard, Fault> {
    match twin.consult(|check| check.is_waiting_for_test()) {
        true => twin.pause(patience, Priority::DEFAULT_DELAY).await?,
        false => pending().await,
    }
    Ok(Heard::Silence)
}

async fn hear_test(twin: &impl TwinFeed, patience: f64) -> Result<Stage, Fault> {
    let reply = twin.hear_test().map_ok(|()| Heard::Reply);
    match first(reply, silence(twin, patience)).await {
        Ok(Heard::Reply) => {
            twin.adopt_test();
            Ok(Stage::Comparing)
        }
        Ok(Heard::Silence) => {
            twin.count_timeout();
            Ok(completed(twin))
        }
        Err(fault) => match fault.code {
            ErrorCode::END_OF_STREAM => Ok(close(twin, Side::Test)),
            ErrorCode::OPERATION_CANCELLED => Err(fault),
            _ => {
                twin.blame(Side::Test, fault);
                Ok(completed(twin))
            }
        },
    }
}

fn judge(twin: &impl TwinFeed) -> Stage {
    let difference = twin.consult(|check| match check.compare() {
        Verdict::Alike => None,
        Verdict::Different(Mismatch { storage, test }) => Some(Difference {
            storage,
            test,
            matches: check.matches(),
            last_match: check.last_match(),
            popped: check.popped(),
        }),
    });
    match difference {
        Some(difference) => {
            twin.record(difference);
            completed(twin)
        }
        None => Stage::Comparing,
    }
}

async fn compare_once(twin: &impl TwinFeed, patience: f64) -> Result<Stage, Fault> {
    let lacks = |side| twin.consult(|check| check.wants_more(side));
    let stage = match lacks(Side::Storage) {
        true => hear_storage(twin).await?,
        false => Stage::Comparing,
    };
    let stage = match stage == Stage::Comparing && lacks(Side::Test) {
        true => hear_test(twin, patience).await?,
        false => stage,
    };
    Ok(match stage {
        Stage::Comparing => judge(twin),
        Stage::Complete => stage,
    })
}

pub async fn compare_feeds(twin: impl TwinFeed, patience: f64) -> Result<(), Fault> {
    while compare_once(&twin, patience).await? == Stage::Comparing {}
    Ok(())
}
