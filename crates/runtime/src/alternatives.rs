use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

use crate::{fault::Fault, host::Operation};

pub struct Alternatives {
    later: Option<Operation<()>>,
    earlier: Option<Operation<()>>,
}

impl Alternatives {
    pub fn of(earlier: Operation<()>, later: Operation<()>) -> Self {
        Self {
            later: Some(later),
            earlier: Some(earlier),
        }
    }

    fn release(&mut self) {
        drop(self.later.take());
        drop(self.earlier.take());
    }
}

fn polled(side: &mut Option<Operation<()>>, context: &mut Context<'_>) -> Poll<Result<(), Fault>> {
    side.as_mut()
        .map_or(Poll::Pending, |side| side.as_mut().poll(context))
}

impl Future for Alternatives {
    type Output = Result<(), Fault>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let outcome = match polled(&mut self.earlier, context) {
            Poll::Pending => polled(&mut self.later, context),
            settled => settled,
        };
        if outcome.is_ready() {
            self.release();
        }
        outcome
    }
}
