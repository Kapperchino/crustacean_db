use std::ffi::CStr;

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    trigger::Watched,
};
use futures::future::{Either, select};

const LATE: Fault = Fault::genuine(ErrorCode::IO_TIMEOUT);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Condition {
    Sound,
    Degraded,
}

#[derive(Clone, Copy, Debug)]
pub struct Limit {
    pub seconds: f64,
    pub activity: &'static CStr,
}

pub async fn within<T: 'static>(
    host: impl Host,
    limit: Limit,
    work: Operation<T>,
) -> Result<T, Fault> {
    let started = host.now();
    let end = host.pause(limit.seconds, Priority::LOW);
    match select(work, end).await {
        Either::Left((finished, _)) => finished,
        Either::Right((elapsed, _)) => {
            elapsed?;
            host.report(
                Event::error(c"IoTimeoutError")
                    .because(LATE)
                    .detail(c"Context", limit.activity.to_string_lossy().into_owned())
                    .detail(c"OrigTime", started),
            );
            Err(LATE)
        }
    }
}

pub async fn watched<T: 'static>(
    host: impl Host,
    limit: Limit,
    patience: f64,
    condition: &Watched<Condition>,
    work: Operation<T>,
) -> Result<T, Fault> {
    let alarm = host.pause(patience, Priority::LOW);
    match select(work, alarm).await {
        Either::Left((finished, _)) => finished,
        Either::Right((elapsed, work)) => {
            elapsed?;
            host.report(Event::new(Severity::Alarm, c"IoDegraded"));
            condition.set(Condition::Degraded);
            let rest = Limit {
                seconds: limit.seconds - patience,
                ..limit
            };
            within(host, rest, work).await
        }
    }
}
