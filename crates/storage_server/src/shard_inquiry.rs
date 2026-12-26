use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation, Setting},
    priority::Priority,
};
use futures::future::{Either, select};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Standing {
    Unassigned,
    Pending,
    Satisfied,
}

pub trait ShardInquiry: 'static {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn standings(&self) -> Vec<Standing>;
    fn await_shard(&self, index: usize);
    fn await_assignment(&self);
    fn settled(&self) -> Operation<()>;
    fn answer(&self);
    fn expire(&self);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Readiness {
    Ready,
    Waiting,
}

pub async fn inquire(inquiry: impl ShardInquiry) -> Result<(), Fault> {
    let answered = Box::pin(answer_when_ready(&inquiry));
    let expired = async {
        inquiry
            .host()
            .pause(patience(&inquiry), Priority::DEFAULT_DELAY)
            .await
    };
    match select(answered, Box::pin(expired)).await {
        Either::Left((answered, _)) => answered,
        Either::Right((expired, _)) => expired.map(|()| inquiry.expire()),
    }
}

fn patience(inquiry: &impl ShardInquiry) -> f64 {
    match inquiry.host().setting() {
        Setting::Simulated => 10.0,
        Setting::Real => 60.0,
    }
}

async fn answer_when_ready(inquiry: &impl ShardInquiry) -> Result<(), Fault> {
    while let Readiness::Waiting = survey(inquiry) {
        inquiry.settled().await?;
        inquiry.host().pause(0.0, Priority::DEFAULT_DELAY).await?;
    }
    inquiry.answer();
    Ok(())
}

fn survey(inquiry: &impl ShardInquiry) -> Readiness {
    let standings = inquiry.standings();
    let assigned = standings
        .iter()
        .take_while(|standing| **standing != Standing::Unassigned)
        .count();
    standings[..assigned]
        .iter()
        .enumerate()
        .filter(|(_, standing)| **standing == Standing::Pending)
        .for_each(|(index, _)| inquiry.await_shard(index));
    standings[assigned..]
        .iter()
        .take(1)
        .for_each(|_| inquiry.await_assignment());
    match standings
        .iter()
        .all(|standing| *standing == Standing::Satisfied)
    {
        true => Readiness::Ready,
        false => Readiness::Waiting,
    }
}
