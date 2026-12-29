use std::pin::pin;

use crate::{fault::Fault, host::Host, priority::Priority};
use crustacean_core::error::ErrorCode;
use futures::future::{Either, select};

pub const TIMED_OUT: Fault = Fault::genuine(ErrorCode::TIMED_OUT);

pub async fn within<T>(
    host: &impl Host,
    seconds: f64,
    work: impl Future<Output = Result<T, Fault>>,
) -> Result<T, Fault> {
    let deadline = host.pause(seconds, Priority::DEFAULT_DELAY);
    match select(pin!(work), deadline).await {
        Either::Left((outcome, _)) => outcome,
        Either::Right((elapsed, _)) => elapsed.and(Err(TIMED_OUT)),
    }
}
