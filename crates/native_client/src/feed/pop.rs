use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    tasks::awaited,
};
use futures::future::{Either, select};

use super::route::falls_back_to_transaction;

const MOST_PLACES: i64 = 2;

pub trait Popping: Host {
    fn pop_cached(&self);
    fn find_range(&self) -> Operation<()>;
    fn locate(&self) -> Operation<i64>;
    fn is_everyone_reachable(&self) -> bool;
    fn ask(&self) -> Operation<()>;
    fn pop_by_transaction(&self) -> Operation<()>;
    fn forget(&self);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Answer {
    Popped,
    Late,
}

async fn hear_servers(popping: &impl Popping, patience: f64) -> Result<Answer, Fault> {
    let limit = Box::pin(async { popping.pause(patience, Priority::DEFAULT_DELAY).await });
    match select(popping.ask(), limit).await {
        Either::Left((popped, _)) => popped.map(|()| Answer::Popped),
        Either::Right((expired, _)) => expired.map(|()| Answer::Late),
    }
}

async fn pop_on_servers(popping: &impl Popping, patience: f64) -> Result<(), Fault> {
    match hear_servers(popping, patience).await? {
        Answer::Popped => Ok(()),
        Answer::Late => popping.pop_by_transaction().await,
    }
}

pub async fn pop(popping: impl Popping, patience: f64) -> Result<(), Fault> {
    popping.pop_cached();
    awaited(popping.find_range()).await?;
    let places = awaited(popping.locate()).await?;
    match places <= MOST_PLACES && popping.is_everyone_reachable() {
        false => popping.pop_by_transaction().await,
        true => match pop_on_servers(&popping, patience).await {
            Err(fault) if falls_back_to_transaction(fault.code) => {
                popping.forget();
                popping.pop_by_transaction().await
            }
            outcome => outcome,
        },
    }
}
