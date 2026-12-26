use std::pin::pin;

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{eventual::Eventual, fault::Fault, host::Host, priority::Priority};
use futures::future::{Either, select};

pub const EXPIRED: Fault = Fault::genuine(ErrorCode::TIMED_OUT);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Arrival<T> {
    Timely(T),
    Late,
}

impl<T> Arrival<T> {
    pub fn timely(self) -> Result<T, Fault> {
        match self {
            Self::Timely(value) => Ok(value),
            Self::Late => Err(EXPIRED),
        }
    }
}

pub fn deadline(host: &impl Host, seconds: f64) -> Eventual<()> {
    Eventual::launch(host.pause(seconds, Priority::DEFAULT_DELAY))
}

pub async fn before<T>(
    deadline: &Eventual<()>,
    work: impl Future<Output = Result<T, Fault>>,
) -> Result<Arrival<T>, Fault> {
    match select(pin!(work), deadline.clone().into_future()).await {
        Either::Left((outcome, _)) => outcome.map(Arrival::Timely),
        Either::Right((elapsed, _)) => elapsed.map(|()| Arrival::Late),
    }
}

pub async fn unless_late<T>(
    host: &impl Host,
    seconds: f64,
    work: impl Future<Output = T>,
) -> Result<Arrival<T>, Fault> {
    let limit = async { host.pause(seconds, Priority::DEFAULT_DELAY).await };
    match select(pin!(work), pin!(limit)).await {
        Either::Left((outcome, _)) => Ok(Arrival::Timely(outcome)),
        Either::Right((elapsed, _)) => elapsed.map(|()| Arrival::Late),
    }
}

pub async fn within<T>(
    host: &impl Host,
    seconds: f64,
    work: impl Future<Output = Result<T, Fault>>,
) -> Result<T, Fault> {
    let limit = host.pause(seconds, Priority::DEFAULT_DELAY);
    match select(pin!(work), limit).await {
        Either::Left((outcome, _)) => outcome,
        Either::Right((elapsed, _)) => elapsed.and(Err(EXPIRED)),
    }
}
