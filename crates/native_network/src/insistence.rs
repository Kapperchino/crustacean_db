use std::task::{Context, Poll, Waker};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use crustacean_transport::{failure::Endurance, station::Availability};
use crustacean_wire::{
    interface::common::Void,
    reply::{ReplyPromise, Request},
};
use futures::{
    FutureExt,
    future::{Either, pending, ready, select},
};

use crate::{
    service::{Place, Remote},
    station::NativeNetwork,
};

const LONGEST_REST: f64 = 1.0;
const RETRY: f64 = 0.1;
const BETWEEN_CHECKS: f64 = 1.0;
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
            None => {
                host.pause(RETRY, Priority::DEFAULT_DELAY).await?;
                let failures = network.failures().clone();
                let back = failures.until(place.endpoint(), Availability::Available);
                let rest = host.pause(LONGEST_REST, Priority::DEFAULT_DELAY);
                select(Box::pin(back), rest).await.factor_first().0?;
            }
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

pub async fn until_failed(network: NativeNetwork, place: Place, seconds: f64) -> Result<(), Fault> {
    let host = network.station().clone();
    let patience = Endurance {
        seconds,
        slope: 0.0,
    };
    let mut is_alive = true;
    while is_alive {
        let begun = host.now();
        let request = |reply: ReplyPromise<Void>| reply;
        let asked = insist_unless_failed(network.clone(), place, patience, request);
        is_alive = asked.await.is_ok();
        let rest = begun + BETWEEN_CHECKS - host.now();
        if is_alive && rest > 0.0 {
            host.pause(rest, Priority::DEFAULT_ENDPOINT).await?;
        }
    }
    Ok(())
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
