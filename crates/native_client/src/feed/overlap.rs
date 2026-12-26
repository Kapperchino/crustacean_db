use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    tasks::awaited,
};

const REST_AFTER_TOO_MANY: f64 = 1.0;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Bounds {
    pub most_places: i64,
    pub rest: f64,
}

pub trait Overlap: Host {
    fn locate(&self) -> Operation<i64>;
    fn complain(&self);
    fn ask(&self) -> Operation<()>;
    fn forget(&self);
}

async fn ask_everyone(overlap: &impl Overlap, bounds: Bounds) -> Result<(), Fault> {
    match awaited(overlap.locate()).await? >= bounds.most_places {
        true => {
            overlap.complain();
            overlap
                .pause(REST_AFTER_TOO_MANY, Priority::DEFAULT_DELAY)
                .await?;
            Err(Fault::genuine(ErrorCode::ALL_ALTERNATIVES_FAILED))
        }
        false => overlap.ask().await,
    }
}

pub async fn find_overlapping(overlap: impl Overlap, bounds: Bounds) -> Result<(), Fault> {
    let mut outcome = ask_everyone(&overlap, bounds).await;
    while let Err(fault) = outcome {
        match fault.code {
            ErrorCode::WRONG_SHARD_SERVER
            | ErrorCode::ALL_ALTERNATIVES_FAILED
            | ErrorCode::FUTURE_VERSION => {
                overlap.forget();
                overlap.pause(bounds.rest, Priority::DEFAULT_DELAY).await?;
                outcome = ask_everyone(&overlap, bounds).await;
            }
            _ => Err(fault)?,
        }
    }
    Ok(())
}
