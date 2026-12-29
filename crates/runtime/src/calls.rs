use std::{
    future::poll_fn,
    ops::ControlFlow,
    task::{Context, Poll},
};

use crate::{fault::Fault, host::Operation};

struct Listening<C> {
    call: C,
    arrival: Operation<()>,
}

impl<C: Copy> Listening<C> {
    fn poll(&mut self, context: &mut Context<'_>) -> Option<(C, Result<(), Fault>)> {
        match self.arrival.as_mut().poll(context) {
            Poll::Ready(arrived) => Some((self.call, arrived)),
            Poll::Pending => None,
        }
    }
}

pub async fn next_call<C: Copy>(
    calls: &[C],
    listen: impl Fn(C) -> Operation<()>,
) -> (C, Result<(), Fault>) {
    let mut unopened = calls.iter();
    let mut listening: Vec<Listening<C>> = Vec::with_capacity(calls.len());
    poll_fn(move |context| {
        let arrived = listening
            .iter_mut()
            .find_map(|listening| listening.poll(context))
            .or_else(|| {
                unopened.find_map(|call| {
                    let mut opened = Listening {
                        call: *call,
                        arrival: listen(*call),
                    };
                    let arrived = opened.poll(context);
                    listening.push(opened);
                    arrived
                })
            });
        arrived.map_or(Poll::Pending, |arrived| {
            listening.clear();
            Poll::Ready(arrived)
        })
    })
    .await
}

pub trait Duty {
    type Call: Copy + 'static;

    const CALLS: &'static [Self::Call];

    fn listen(&self, call: Self::Call) -> Operation<()>;
    fn answer(&self, call: Self::Call) -> Result<ControlFlow<()>, Fault>;
}

pub async fn serve<D: Duty>(duty: &D) -> Result<(), Fault> {
    let mut serving = ControlFlow::Continue(());
    while let ControlFlow::Continue(()) = serving {
        let (call, arrived) = next_call(D::CALLS, |call| duty.listen(call)).await;
        arrived?;
        serving = duty.answer(call)?;
    }
    Ok(())
}
