use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    witness::witnessed,
};
use futures::TryFutureExt;

use crate::race::first;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Agreement {
    Different,
    Same,
}

pub trait Comparing: Host {
    fn hear_primary(&self) -> Operation<()>;
    fn hear_twin(&self) -> Operation<()>;
    fn blame_primary(&self, fault: Fault);
    fn blame_twin(&self, fault: Fault);
    fn count_timeout(&self);
    fn count_comparison(&self);
    fn compare(&self) -> Agreement;
    fn finish(&self);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Answer {
    Reply,
    End,
    Missing,
}

impl Answer {
    fn heard(outcome: Result<Self, Fault>, blame: impl FnOnce(Fault)) -> Result<Self, Fault> {
        match outcome {
            Err(fault) if fault.code == ErrorCode::END_OF_STREAM => Ok(Self::End),
            Err(fault) if fault.code != ErrorCode::OPERATION_CANCELLED => {
                blame(fault);
                Ok(Self::Missing)
            }
            heard => heard,
        }
    }
}

async fn hear_twin(comparing: &impl Comparing, patience: f64) -> Result<Answer, Fault> {
    let late = async { comparing.pause(patience, Priority::DEFAULT_DELAY).await };
    let twin = first(
        comparing.hear_twin().map_ok(|()| Answer::Reply),
        late.map_ok(|()| {
            comparing.count_timeout();
            Answer::Missing
        }),
    );
    Answer::heard(twin.await, |fault| comparing.blame_twin(fault))
}

async fn compare_once(comparing: &impl Comparing, timeout: f64) -> Result<Agreement, Fault> {
    let start = comparing.now();
    let primary = comparing.hear_primary().await.map(|()| Answer::Reply);
    let primary = Answer::heard(primary, |fault| comparing.blame_primary(fault))?;
    let patience = (start + timeout - comparing.now()).max(0.0);
    let twin = hear_twin(comparing, patience).await?;
    if (primary, twin) != (Answer::End, Answer::End) {
        comparing.count_comparison();
    }
    Ok(match (primary, twin) {
        (Answer::Reply, Answer::Reply) => comparing.compare(),
        _ => Agreement::Different,
    })
}

async fn compare_all(comparing: &impl Comparing, timeout: f64) -> Result<(), Fault> {
    while compare_once(comparing, timeout).await? == Agreement::Same {}
    comparing.finish();
    Ok(())
}

pub async fn compare(comparing: impl Comparing, timeout: f64) -> Result<(), Fault> {
    witnessed(|_| comparing.finish(), compare_all(&comparing, timeout)).await
}
