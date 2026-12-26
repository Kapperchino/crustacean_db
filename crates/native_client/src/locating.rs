use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    tasks::awaited,
};
use futures::TryFutureExt;

use crate::race::first;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Reach {
    Key,
    Range,
}

pub trait Locating: Host {
    fn back_off(&self) -> Operation<()>;
    fn count_request(&self);
    fn proxies_changed(&self) -> Operation<()>;
    fn ask(&self) -> Operation<()>;
    fn accept(&self) -> Result<usize, Fault>;
    fn remember(&self, shard: usize) -> Result<(), Fault>;
    fn conclude(&self);
    fn lament_overload(&self, fault: Fault);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    Asking,
    Answered,
    Located,
}

async fn remember_all(locating: &impl Locating, reach: Reach) -> Result<(), Fault> {
    for shard in 0..locating.accept()? {
        locating.remember(shard)?;
        let turn = match reach {
            Reach::Key => None,
            Reach::Range => locating.give_way(Priority::DEFAULT_YIELD),
        };
        if let Some(turn) = turn {
            turn.await?;
        }
    }
    locating.conclude();
    Ok(())
}

async fn attempt(locating: &impl Locating, reach: Reach) -> Result<Stage, Fault> {
    awaited(locating.back_off()).await?;
    locating.count_request();
    let answer = first(
        locating.proxies_changed().map_ok(|()| Stage::Asking),
        locating.ask().map_ok(|()| Stage::Answered),
    )
    .await?;
    match answer {
        Stage::Answered => remember_all(locating, reach).await.map(|()| Stage::Located),
        stage => Ok(stage),
    }
}

pub async fn locate(locating: impl Locating, reach: Reach) -> Result<(), Fault> {
    let mut stage = Stage::Asking;
    while stage != Stage::Located {
        stage = match attempt(&locating, reach).await {
            Err(fault) if fault.code == ErrorCode::COMMIT_PROXY_MEMORY_LIMIT_EXCEEDED => {
                locating.lament_overload(fault);
                Stage::Asking
            }
            outcome => outcome?,
        };
    }
    Ok(())
}

const REQUESTS_BETWEEN_VERSIONS: usize = 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Remainder {
    Nothing,
    Some,
}

pub trait Warming: Host {
    fn start(&self) -> Operation<()>;
    fn locate(&self) -> Operation<()>;
    fn remainder(&self) -> Remainder;
    fn most_ranges(&self) -> i64;
    fn advance(&self);
    fn begin_reading(&self);
    fn read_version(&self) -> Operation<()>;
    fn recover(&self, fault: Fault) -> Operation<()>;
}

async fn let_others_start(warming: &impl Warming) -> Result<(), Fault> {
    warming.begin_reading();
    let mut outcome = awaited(warming.read_version()).await;
    while let Err(fault) = outcome {
        awaited(warming.recover(fault)).await?;
        outcome = awaited(warming.read_version()).await;
    }
    Ok(())
}

pub async fn warm(warming: impl Warming, ranges_per_request: i64) -> Result<(), Fault> {
    awaited(warming.start()).await?;
    let mut requests = 0;
    let mut ranges = 0;
    let mut remainder = Remainder::Some;
    while remainder == Remainder::Some {
        awaited(warming.locate()).await?;
        ranges += ranges_per_request;
        requests += 1;
        remainder = match ranges >= warming.most_ranges() {
            true => Remainder::Nothing,
            false => warming.remainder(),
        };
        if remainder == Remainder::Some {
            warming.advance();
            if requests % REQUESTS_BETWEEN_VERSIONS == 0 {
                let_others_start(&warming).await?;
            }
        }
    }
    Ok(())
}
