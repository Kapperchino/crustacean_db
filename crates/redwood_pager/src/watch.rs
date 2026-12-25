use std::future::IntoFuture;

use crustacean_runtime::{
    eventual::{Eventual, Settler},
    fault::Fault,
};
use futures::future::{Either, select};

pub async fn unless_failed<T: Clone>(work: Eventual<T>, failure: Eventual<()>) -> Result<T, Fault> {
    match select(work.into_future(), failure.into_future()).await {
        Either::Left((outcome, _)) => outcome,
        Either::Right((alarm, _)) => Err(alarm
            .err()
            .unwrap_or_else(|| Fault::violated("a pager ends by failing"))),
    }
}

pub fn sound<T: Clone + 'static>(
    work: impl Future<Output = Result<T, Fault>> + 'static,
    failure: &Settler<()>,
) -> Eventual<T> {
    let failure = failure.clone();
    Eventual::launch_reported(work, move |outcome| {
        if let Some(fault) = outcome
            .as_ref()
            .err()
            .filter(|fault| fault.code != Fault::CANCELLED.code)
        {
            failure.settle(Err(*fault));
        }
    })
}
