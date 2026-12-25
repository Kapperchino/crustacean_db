use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::future::{Either, select};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Knowledge {
    Current,
    Outdated,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reader {
    Waiting,
    Due,
}

impl From<Knowledge> for Reader {
    fn from(knowledge: Knowledge) -> Self {
        match knowledge {
            Knowledge::Current => Self::Waiting,
            Knowledge::Outdated => Self::Due,
        }
    }
}

pub trait Subscription {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn knowledge(&self) -> Knowledge;
    fn change(&self) -> Operation<()>;
    fn deliver(&self);
}

pub async fn deliver(subscription: impl Subscription, patience: f64) -> Result<(), Fault> {
    let mut reader = Reader::from(subscription.knowledge());
    while reader == Reader::Waiting {
        let change = subscription.change();
        let host = subscription.host();
        let limit = host.pause_about(patience, Priority::DEFAULT_DELAY);
        reader = match select(change, limit).await {
            Either::Left((changed, _)) => {
                changed?;
                Reader::from(subscription.knowledge())
            }
            Either::Right((expired, _)) => {
                expired?;
                Reader::Due
            }
        };
    }
    subscription.deliver();
    Ok(())
}
