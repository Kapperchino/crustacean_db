use std::rc::Rc;

use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    term::{Farewell, attend},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Queue {
    Empty,
    Waiting,
}

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct StatusPace {
    pub interval: f64,
    pub requests_per_second: f64,
}

impl StatusPace {
    fn holds(&self, requests: usize) -> bool {
        self.interval <= 0.0 || requests as f64 <= self.interval * self.requests_per_second
    }
}

pub trait StatusDesk: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn pace(&self) -> StatusPace;
    fn request(&self) -> Operation<()>;
    fn count_first(&self);
    fn accept(&self);
    fn queue(&self) -> Queue;
    fn take(&self);
    fn refuse(&self);
    fn accepted(&self) -> usize;
    fn survey(&self) -> Operation<()>;
    fn answer_last(&self);
    fn report_failure(&self, fault: &Fault);
}

struct Clerk<D>(Rc<D>);

impl<D: StatusDesk> Farewell for Clerk<D> {
    fn part(&self, outcome: Result<(), Fault>) -> Result<(), Fault> {
        outcome.inspect_err(|fault| self.0.report_failure(fault))
    }
}

async fn serve_batch(desk: &impl StatusDesk, last: f64) -> Result<f64, Fault> {
    let host = desk.host();
    desk.request().await?;
    desk.count_first();
    desk.accept();
    let pause = (last + desk.pace().interval - host.now()).max(0.0);
    host.pause(pause, Priority::DEFAULT_DELAY).await?;
    while desk.queue() == Queue::Waiting {
        desk.take();
        match desk.pace().holds(desk.accepted() + 1) {
            true => desk.accept(),
            false => desk.refuse(),
        }
    }
    desk.survey().await?;
    let surveyed = host.now();
    while desk.accepted() > 0 {
        desk.answer_last();
        if let Some(turn) = host.give_way(Priority::DEFAULT_YIELD) {
            turn.await?;
        }
    }
    Ok(surveyed)
}

pub async fn serve_status(desk: impl StatusDesk) -> Result<(), Fault> {
    let desk = Rc::new(desk);
    attend(Rc::new(Clerk(desk.clone())), async {
        let mut last = 0.0;
        loop {
            last = serve_batch(desk.as_ref(), last).await?;
        }
    })
    .await
}
