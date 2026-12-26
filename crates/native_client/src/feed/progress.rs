use crustacean_core::version::Version;
use crustacean_runtime::{
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    tasks::awaited,
};
use futures::{
    FutureExt,
    future::{Either, pending, select},
};

pub trait Progress: Host + Clone + 'static {
    fn end(&self) -> Version;
    fn returned(&self) -> Version;
    fn most_seen(&self) -> Version;
    fn is_caught_up(&self) -> bool;
    fn is_consumed(&self) -> bool;
    fn servers_reach(&self, version: Version) -> Operation<()>;
    fn servers_drained(&self) -> Option<Operation<()>>;
    fn returns(&self, version: Version) -> Operation<()>;
    fn consumed(&self) -> Operation<()>;
    fn restarted(&self) -> Operation<()>;
    fn standing_changed(&self) -> Operation<()>;
    fn advance(&self, version: Version);
}

async fn reach_latest(progress: impl Progress, version: Version) -> Result<(), Fault> {
    awaited(progress.servers_reach(version)).await?;
    if let Some(drained) = progress.servers_drained() {
        awaited(drained).await?;
    }
    if progress.is_consumed() {
        progress.pause(0.0, Priority::DEFAULT_DELAY).await?;
    }
    while progress.returned() < progress.most_seen().min(version) {
        let target = progress.most_seen().min(version);
        progress.returns(target).await?;
    }
    if progress.most_seen() >= version {
        progress.returns(version).await?;
    } else {
        while !progress.is_consumed() {
            progress.consumed().await?;
            progress.pause(0.0, Priority::DEFAULT_DELAY).await?;
        }
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    Waiting,
    Reached,
}

pub async fn reach(progress: impl Progress, version: Version) -> Result<(), Fault> {
    match (version >= progress.end(), version <= progress.returned()) {
        (true, _) => {
            drop(progress);
            pending().await
        }
        (false, true) => Ok(()),
        (false, false) => {
            let mut returned = progress.returns(version);
            let mut stage = Stage::Waiting;
            while stage == Stage::Waiting {
                stage = next_stage(&progress, version, &mut returned).await?;
            }
            if progress.returned() < version {
                progress.advance(version);
            }
            Ok(())
        }
    }
}

async fn next_stage(
    progress: &impl Progress,
    version: Version,
    returned: &mut Operation<()>,
) -> Result<Stage, Fault> {
    let latest = match progress.is_caught_up() {
        true => Eventual::launch(reach_latest(progress.clone(), version))
            .into_future()
            .boxed_local(),
        false => pending().boxed_local(),
    };
    let reached = async {
        let (Either::Left((outcome, _)) | Either::Right((outcome, _))) =
            select(latest, returned).await;
        outcome.map(|()| Stage::Reached)
    };
    let changed = async {
        let (Either::Left((outcome, _)) | Either::Right((outcome, _))) =
            select(progress.restarted(), progress.standing_changed()).await;
        outcome.map(|()| Stage::Waiting)
    };
    let (Either::Left((stage, _)) | Either::Right((stage, _))) =
        select(Box::pin(reached), Box::pin(changed)).await;
    stage
}
