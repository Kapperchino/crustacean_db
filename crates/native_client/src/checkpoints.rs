use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    witness::witnessed,
};
use futures::TryFutureExt;

use crate::race::first;

pub trait Shard: Host {
    fn ask_all(&self) -> Operation<()>;
    fn replicas(&self) -> usize;
    fn outcome(&self, replica: usize) -> Result<(), Fault>;
    fn complain(&self, replica: usize, fault: Fault);
    fn settle(&self, replica: usize);
}

fn worse(known: Option<Fault>, fault: Fault) -> Option<Fault> {
    match fault.code {
        ErrorCode::CHECKPOINT_NOT_FOUND => known.or(Some(fault)),
        _ => Some(fault),
    }
}

pub async fn inspect(shard: impl Shard) -> Result<(), Fault> {
    shard.ask_all().await?;
    let mut trouble = None;
    let found = (0..shard.replicas()).find(|&replica| {
        let outcome = shard.outcome(replica);
        if let Err(fault) = outcome {
            shard.complain(replica, fault);
            trouble = worse(trouble, fault);
        }
        outcome.is_ok()
    });
    match found {
        Some(replica) => {
            shard.settle(replica);
            Ok(())
        }
        None => Err(trouble.unwrap_or(Fault::genuine(ErrorCode::INTERNAL_ERROR))),
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Rests {
    pub patience: f64,
    pub moved: f64,
}

pub trait Sweep: Host {
    fn begin(&self);
    fn locate(&self) -> Operation<()>;
    fn ask_all(&self);
    fn cluster_changed(&self) -> Operation<()>;
    fn answered(&self) -> Operation<()>;
    fn forget(&self);
    fn lament_silence(&self);
    fn complain(&self, fault: Fault);
    fn conclude(&self);
}

enum Event {
    ClusterChanged,
    Answered,
    Silence,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    Asking,
    Answered,
}

async fn hear(sweep: &impl Sweep, patience: f64) -> Result<Stage, Fault> {
    sweep.locate().await?;
    sweep.ask_all();
    let answered = async { sweep.answered().await };
    let silence = async { sweep.pause(patience, Priority::DEFAULT_DELAY).await };
    let event = first(
        sweep.cluster_changed().map_ok(|()| Event::ClusterChanged),
        first(
            answered.map_ok(|()| Event::Answered),
            silence.map_ok(|()| Event::Silence),
        ),
    );
    Ok(match event.await? {
        Event::Answered => Stage::Answered,
        Event::ClusterChanged => {
            sweep.forget();
            Stage::Asking
        }
        Event::Silence => {
            sweep.lament_silence();
            Stage::Asking
        }
    })
}

async fn recover(sweep: &impl Sweep, fault: Fault, rests: Rests) -> Result<Stage, Fault> {
    match fault.code {
        ErrorCode::WRONG_SHARD_SERVER
        | ErrorCode::ALL_ALTERNATIVES_FAILED
        | ErrorCode::CONNECTION_FAILED
        | ErrorCode::BROKEN_PROMISE => {
            sweep.forget();
            sweep.pause(rests.moved, Priority::DEFAULT_DELAY).await?;
            Ok(Stage::Asking)
        }
        _ => Err(fault),
    }
}

pub async fn sweep(sweep: impl Sweep, rests: Rests) -> Result<(), Fault> {
    let mut stage = Stage::Asking;
    while stage == Stage::Asking {
        sweep.begin();
        let heard = hear(&sweep, rests.patience);
        stage = match witnessed(|fault| sweep.complain(fault), heard).await {
            Ok(stage) => stage,
            Err(fault) => recover(&sweep, fault, rests).await?,
        };
    }
    sweep.conclude();
    Ok(())
}
