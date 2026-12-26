use std::{future::poll_fn, task::Poll};

use crustacean_runtime::{fault::Fault, host::Operation};
use futures::FutureExt;

pub async fn choose<T>(options: impl IntoIterator<Item = Operation<T>>) -> Result<T, Fault> {
    let mut untried = options.into_iter();
    let mut waiting: Vec<Operation<T>> = Vec::new();
    poll_fn(|context| {
        let settled = waiting
            .iter_mut()
            .find_map(|option| match option.poll_unpin(context) {
                Poll::Ready(outcome) => Some(outcome),
                Poll::Pending => None,
            });
        let settled = settled.or_else(|| {
            untried.find_map(|mut option| match option.poll_unpin(context) {
                Poll::Ready(outcome) => Some(outcome),
                Poll::Pending => {
                    waiting.push(option);
                    None
                }
            })
        });
        settled.map_or(Poll::Pending, Poll::Ready)
    })
    .await
}
