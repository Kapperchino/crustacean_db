use std::{
    future::poll_fn,
    ops::{Deref, DerefMut},
    task::Poll,
};

use futures::future::{TryMaybeDone, maybe_done, try_maybe_done};

use crate::{eventual::Eventual, fault::Fault};

pub struct LastFirst<T>(Vec<T>);

impl<T> LastFirst<T> {
    pub fn push(&mut self, item: T) {
        self.0.push(item);
    }

    pub fn clear(&mut self) {
        while self.0.pop().is_some() {}
    }
}

impl<T> Default for LastFirst<T> {
    fn default() -> Self {
        Self(Vec::new())
    }
}

impl<T> FromIterator<T> for LastFirst<T> {
    fn from_iter<I: IntoIterator<Item = T>>(items: I) -> Self {
        Self(items.into_iter().collect())
    }
}

impl<T> Deref for LastFirst<T> {
    type Target = [T];

    fn deref(&self) -> &[T] {
        &self.0
    }
}

impl<T> DerefMut for LastFirst<T> {
    fn deref_mut(&mut self) -> &mut [T] {
        &mut self.0
    }
}

impl<T> Drop for LastFirst<T> {
    fn drop(&mut self) {
        self.clear();
    }
}

pub async fn every<T: Clone + 'static>(
    works: impl IntoIterator<Item = impl Future<Output = Result<T, Fault>> + 'static>,
) -> Result<Vec<T>, Fault> {
    let running: LastFirst<_> = works.into_iter().map(Eventual::launch).collect();
    Eventual::all(running.to_vec()).await?;
    running
        .iter()
        .map(|work| work.outcome().cloned().unwrap_or(Err(Fault::INTERNAL)))
        .collect()
}

pub async fn settled<F: Future>(works: impl IntoIterator<Item = F>) -> Vec<F::Output> {
    let mut running: LastFirst<_> = works
        .into_iter()
        .map(|work| Box::pin(maybe_done(work)))
        .collect();
    poll_fn(|context| {
        let pending = running
            .iter_mut()
            .filter_map(|work| work.as_mut().poll(context).is_pending().then_some(()))
            .count();
        match pending {
            0 => Poll::Ready(()),
            _ => Poll::Pending,
        }
    })
    .await;
    running
        .iter_mut()
        .filter_map(|work| work.as_mut().take_output())
        .collect()
}

pub async fn gathered<T, F>(works: impl IntoIterator<Item = F>) -> Result<Vec<T>, Fault>
where
    F: Future<Output = Result<T, Fault>>,
{
    let mut running: LastFirst<_> = works
        .into_iter()
        .map(|work| Box::pin(try_maybe_done(work)))
        .collect();
    poll_fn(|context| {
        let pending = running.iter_mut().try_fold(0, |pending, work| {
            match TryMaybeDone::poll(work.as_mut(), context) {
                Poll::Pending => Ok(pending + 1),
                Poll::Ready(outcome) => outcome.map(|()| pending),
            }
        });
        match pending {
            Ok(0) => Poll::Ready(Ok(())),
            Ok(_) => Poll::Pending,
            Err(fault) => Poll::Ready(Err(fault)),
        }
    })
    .await?;
    Ok(running
        .iter_mut()
        .filter_map(|work| work.as_mut().take_output())
        .collect())
}
