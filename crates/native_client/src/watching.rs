use crustacean_core::version::Version;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    tasks::awaited,
    witness::witnessed,
};
use futures::{TryFutureExt, future::pending};

use crate::{race::first, watch::Trouble};

const FARTHEST_COMMIT: i64 = 50_000_000;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Rests {
    pub moved: f64,
    pub overloaded: f64,
    pub repeated: f64,
    pub priority: Priority,
}

pub trait Watching: Host {
    fn locate(&self) -> Operation<()>;
    fn begin(&self);
    fn ask(&self, version: Version) -> Operation<i64>;
    fn cluster_changed(&self) -> Operation<()>;
    fn answered(&self);
    fn committed(&self, version: Version) -> Operation<i64>;
    fn forget(&self);
    fn explain(&self, fault: Fault);
    fn settle(&self, version: Version);
}

enum Event {
    Replied(Version),
    ClusterChanged,
}

enum Stage {
    Asking(Version),
    Changed(Version),
}

async fn hear(watching: &impl Watching, version: Version) -> Result<Version, Fault> {
    let replied = async { watching.ask(version).await };
    let changed = async { watching.cluster_changed().await };
    let event = first(
        replied.map_ok(|version| Event::Replied(Version(version))),
        changed.map_ok(|()| Event::ClusterChanged),
    );
    match event.await? {
        Event::Replied(version) => Ok(version),
        Event::ClusterChanged => pending().await,
    }
}

async fn watch_once(watching: &impl Watching, version: Version) -> Result<Stage, Fault> {
    watching.begin();
    let changed = hear(watching, version).await?;
    watching.answered();
    let committed = watching.committed(changed).await?;
    Ok(match committed - changed.0 < FARTHEST_COMMIT {
        true => Stage::Changed(changed),
        false => Stage::Asking(Version(committed)),
    })
}

async fn recover(watching: &impl Watching, fault: Fault, rests: Rests) -> Result<(), Fault> {
    let trouble = Trouble::from(fault.code);
    watching.explain(fault);
    let rest = match trouble {
        Trouble::Moved => {
            watching.forget();
            rests.moved
        }
        Trouble::Overloaded => rests.overloaded,
        Trouble::TimedOut | Trouble::Fatal => rests.repeated,
    };
    watching.pause(rest, rests.priority).await?;
    match trouble {
        Trouble::Fatal => Err(fault),
        Trouble::Moved | Trouble::Overloaded | Trouble::TimedOut => Ok(()),
    }
}

pub async fn watch(watching: impl Watching, version: Version, rests: Rests) -> Result<(), Fault> {
    let mut stage = Stage::Asking(version);
    while let Stage::Asking(version) = stage {
        awaited(watching.locate()).await?;
        let shrug = |fault| {
            if fault == Fault::CANCELLED {
                drop(watching.pause(rests.repeated, rests.priority));
            }
        };
        stage = match witnessed(shrug, watch_once(&watching, version)).await {
            Ok(stage) => stage,
            Err(fault) => {
                recover(&watching, fault, rests).await?;
                Stage::Asking(version)
            }
        };
        if let Stage::Changed(version) = stage {
            watching.settle(version);
        }
    }
    Ok(())
}
