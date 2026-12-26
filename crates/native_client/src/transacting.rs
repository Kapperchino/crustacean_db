use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    witness::witnessed,
};
use futures::TryFutureExt;

use crate::race::first;

pub trait Retried: Host {
    fn begin(&self);
    fn prepare(&self) -> Result<(), Fault>;
    fn read(&self) -> Operation<()>;
    fn commit(&self) -> Operation<()>;
    fn conclude(&self) -> Result<(), Fault>;
    fn complain(&self, fault: Fault);
    fn recover(&self, fault: Fault) -> Operation<()>;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    Trying,
    Done,
}

async fn attempt(retried: &impl Retried) -> Result<Stage, Fault> {
    retried.prepare()?;
    retried.read().await?;
    retried.commit().await?;
    retried.conclude().map(|()| Stage::Done)
}

pub async fn persevere(retried: impl Retried) -> Result<(), Fault> {
    retried.begin();
    let mut stage = Stage::Trying;
    while stage == Stage::Trying {
        let attempted = witnessed(|fault| retried.complain(fault), attempt(&retried)).await;
        stage = match attempted {
            Ok(stage) => stage,
            Err(fault) => {
                retried.recover(fault).await?;
                Stage::Trying
            }
        };
    }
    Ok(())
}

pub trait Vigil: Host {
    fn overwritten(&self) -> Operation<()>;
    fn armed(&self) -> Operation<()>;
    fn tenant(&self) -> Operation<()>;
    fn fired(&self) -> Operation<()>;
    fn cluster_changed(&self) -> Operation<()>;
    fn restart(&self);
    fn let_go(&self);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Watch {
    Armed,
    Restarted,
    Over,
}

async fn guard(vigil: &impl Vigil) -> Result<(), Fault> {
    let mut watch = first(
        vigil.overwritten().map_ok(|()| Watch::Over),
        vigil.armed().map_ok(|()| Watch::Armed),
    )
    .await?;
    if watch == Watch::Armed {
        vigil.tenant().await?;
    }
    while watch != Watch::Over {
        watch = first(
            vigil.fired().map_ok(|()| Watch::Over),
            vigil.cluster_changed().map_ok(|()| Watch::Restarted),
        )
        .await?;
        if watch == Watch::Restarted {
            vigil.restart();
        }
    }
    Ok(())
}

pub async fn keep_vigil(vigil: impl Vigil) -> Result<(), Fault> {
    witnessed(|_| vigil.let_go(), guard(&vigil)).await?;
    vigil.let_go();
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Effort {
    Free,
    Write,
    ClearByShards,
    ClearByBytes,
}

pub trait Costing: Host {
    fn mutations(&self) -> usize;
    fn effort(&self, place: usize) -> Effort;
    fn count_write(&self, place: usize);
    fn begin_clear(&self, place: usize);
    fn tenant(&self) -> Operation<()>;
    fn weigh(&self) -> Operation<()>;
    fn count_bytes(&self, place: usize);
    fn locate(&self) -> Operation<()>;
    fn count_shards(&self, place: usize);
    fn conclude(&self);
}

pub async fn estimate(costing: impl Costing) -> Result<(), Fault> {
    for place in 0..costing.mutations() {
        match costing.effort(place) {
            Effort::Free => (),
            Effort::Write => costing.count_write(place),
            Effort::ClearByBytes => {
                costing.begin_clear(place);
                costing.weigh().await?;
                costing.count_bytes(place);
            }
            Effort::ClearByShards => {
                costing.begin_clear(place);
                costing.tenant().await?;
                costing.locate().await?;
                costing.count_shards(place);
            }
        }
    }
    costing.conclude();
    Ok(())
}

pub trait Charting: Host {
    fn begin(&self) -> Result<(), Fault>;
    fn ask_tags(&self) -> Operation<()>;
    fn ranges(&self) -> Result<usize, Fault>;
    fn ask_shards(&self, place: usize) -> Operation<()>;
    fn note_shards(&self) -> Result<(), Fault>;
    fn conclude(&self) -> Result<(), Fault>;
}

pub async fn chart(charting: impl Charting) -> Result<(), Fault> {
    charting.begin()?;
    charting.ask_tags().await?;
    for place in 0..charting.ranges()? {
        charting.ask_shards(place).await?;
        charting.note_shards()?;
    }
    charting.conclude()
}
