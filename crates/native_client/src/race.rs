use std::pin::pin;

use crustacean_core::error::ErrorCode;
use crustacean_runtime::fault::Fault;
use futures::{
    TryFutureExt,
    future::{Either, select},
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
