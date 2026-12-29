use std::{pin::pin, task::Poll};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Operation, tasks::outlast};
use futures::{
    TryFutureExt,
    future::{Either, select},
    poll,
};

pub async fn first<T>(preferred: impl Future<Output = T>, other: impl Future<Output = T>) -> T {
    match select(pin!(preferred), pin!(other)).await {
        Either::Left((outcome, _)) | Either::Right((outcome, _)) => outcome,
    }
}

pub async fn unless_interrupted<T>(
    work: impl Future<Output = Result<T, Fault>>,
    interruption: impl Future<Output = Result<(), Fault>>,
) -> Result<T, Fault> {
    let interrupted =
        interruption.and_then(|()| async { Err(Fault::genuine(ErrorCode::INTERNAL_ERROR)) });
    first(work, interrupted).await
}

pub async fn choose<T: 'static>(
    mut preferred: Operation<T>,
    other: impl FnOnce() -> Operation<T>,
) -> Result<T, Fault> {
    match poll!(&mut preferred) {
        Poll::Ready(outcome) => outcome,
        Poll::Pending => {
            let mut other = other();
            match poll!(&mut other) {
                Poll::Ready(outcome) => {
                    outlast(preferred);
                    outcome
                }
                Poll::Pending => first(preferred, other).await,
            }
        }
    }
}
