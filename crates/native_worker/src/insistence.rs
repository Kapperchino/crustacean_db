use std::task::{Context, Poll, Waker};

use crustacean_core::error::ErrorCode;
use crustacean_native_network::{
    service::{Place, Remote},
    station::NativeNetwork,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use crustacean_transport::failure::Endurance;
use crustacean_wire::reply::{ReplyPromise, Request};
use futures::{
    FutureExt,
    future::{Either, pending, ready, select},
};

const RETRY: f64 = 0.1;
const LOST: Fault = Fault::genuine(ErrorCode::REQUEST_MAYBE_DELIVERED);

pub async fn insist<Q: Request>(
    network: NativeNetwork,
    place: Place,
    request: impl Fn(ReplyPromise<Q::Reply>) -> Q,
) -> Result<Q::Reply, Fault>
where
    Q::Reply: Clone + 'static,
{
    let remote: Remote<Q> = Remote::at(&network, place);
    let mut answer = remote.ask(&request).await;
    while let Err(Fault {
        code: ErrorCode::REQUEST_MAYBE_DELIVERED,
        ..
    }) = answer
    {
        let breach = network.failures().breach(place.endpoint());
        let host = network.station();
        match breach {
            Some(_) => pending().await,
            None => host.pause(RETRY, Priority::DEFAULT_DELAY).await?,
        }
        answer = remote.ask(&request).await;
    }
    answer
}

pub async fn insist_unless_failed<Q: Request>(
    network: NativeNetwork,
    place: Place,
    patience: Endurance,
    request: impl Fn(ReplyPromise<Q::Reply>) -> Q,
) -> Result<Q::Reply, Fault>
where
    Q::Reply: Clone + 'static,
{
    let failures = network.failures().clone();
    let failed = failures
        .clone()
        .until_failed_for(place.endpoint(), patience);
    let answer = Box::pin(insist(network, place, request));
    match select(answer, Box::pin(failed)).await {
        Either::Left((Err(fault), _)) if fault.code == ErrorCode::BROKEN_PROMISE => {
            failures.note_missing(place.endpoint());
            Err(LOST)
        }
        Either::Left((answer, _)) => answer,
        Either::Right((failed, _)) => failed.and(Err(LOST)),
    }
}

pub fn begun<T: 'static>(mut operation: Operation<T>) -> Operation<T> {
    match operation.poll_unpin(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(outcome) => ready(outcome).boxed_local(),
        Poll::Pending => operation,
    }
}

pub async fn unless_gone<T>(answer: Result<T, Fault>) -> Result<T, Fault> {
    match answer {
        Err(Fault {
            code: ErrorCode::BROKEN_PROMISE,
            ..
        }) => pending().await,
        answer => answer,
    }
}
