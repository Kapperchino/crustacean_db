use crustacean_runtime::fault::Fault;

use crate::{
    booking::{Booking, book},
    delivery::deliver,
    jobs::Job,
    mover::Mover,
    settlement::settle,
    transfer::{announce_fetching, launch},
};

pub async fn start<M: Mover>(mover: M, order: Booking) -> Result<(), Fault> {
    match mover.rules().encoded_locations.is_on() {
        true => book(mover, order).await,
        false => launch(mover, order.shipment).await,
    }
}

pub async fn finish<M: Mover>(mover: M, order: Booking) -> Result<(), Fault> {
    match mover.rules().encoded_locations.is_on() {
        true => deliver(mover, order).await,
        false => settle(mover, order.shipment).await,
    }
}

pub async fn transfer<M: Mover>(mover: M, order: Booking) -> Result<(), Fault> {
    assert!(!order.shipment.team.is_empty(), "a move has destinations");
    let order = order.with_sorted_team();
    start(mover.clone(), order.clone()).await?;
    let announcing = Job::start(announce_fetching(mover.clone(), order.shipment.clone()));
    finish(mover.clone(), order).await?;
    drop(announcing);
    mover.announce();
    Ok(())
}
