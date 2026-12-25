use std::{
    future::poll_fn,
    task::{Context, Poll},
};

use crustacean_runtime::fault::Fault;
use futures::FutureExt;

enum Answer<F, T> {
    Awaited(F),
    Given(T),
}

pub struct Tally<F, T>(Vec<Answer<F, T>>);

impl<F, T> Tally<F, T>
where
    F: Future<Output = Result<T, Fault>> + Unpin,
{
    pub fn new(questions: impl IntoIterator<Item = F>) -> Self {
        Self(questions.into_iter().map(Answer::Awaited).collect())
    }

    pub fn renew(&mut self, questions: impl IntoIterator<Item = F>) {
        self.0.clear();
        self.0.extend(questions.into_iter().map(Answer::Awaited));
    }

    pub fn answers(&self) -> impl Iterator<Item = Option<&T>> {
        self.0.iter().map(|answer| match answer {
            Answer::Awaited(_) => None,
            Answer::Given(answer) => Some(answer),
        })
    }

    pub fn given(&self) -> impl Iterator<Item = &T> {
        self.answers().flatten()
    }

    pub async fn until<R>(&mut self, decide: impl Fn(&Self) -> Option<R>) -> Result<R, Fault> {
        poll_fn(|context| {
            self.collect(context)
                .map_or_else(|fault| Some(Err(fault)), |()| decide(self).map(Ok))
                .map_or(Poll::Pending, Poll::Ready)
        })
        .await
    }

    pub async fn until_given(&mut self, needed: usize) -> Result<(), Fault> {
        self.until(|tally| (tally.given().count() >= needed).then_some(()))
            .await
    }

    fn collect(&mut self, context: &mut Context<'_>) -> Result<(), Fault> {
        self.0.iter_mut().try_for_each(|answer| {
            let polled = match answer {
                Answer::Awaited(question) => question.poll_unpin(context),
                Answer::Given(_) => Poll::Pending,
            };
            match polled {
                Poll::Pending => Ok(()),
                Poll::Ready(outcome) => outcome.map(|given| *answer = Answer::Given(given)),
            }
        })
    }
}
