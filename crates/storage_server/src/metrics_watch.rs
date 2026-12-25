use std::ops::ControlFlow;

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::future::{Either, select};

use crate::{feed_copy::Custody, load::Load};

pub trait Application: 'static {
    fn find_tenant(&self) -> Option<Operation<()>>;
    fn admit_tenant(&self) -> Result<(), Fault>;
    fn reply_error(&self, fault: &Fault) -> Result<(), Fault>;
    fn custody(&self) -> Custody;
    fn refuse(&self);
    fn watch(&self) -> Operation<()>;
}

pub async fn apply_for_watch(application: impl Application) -> Result<(), Fault> {
    match enter_tenant(&application).await {
        Err(fault) => application.reply_error(&fault),
        Ok(()) => match application.custody() {
            Custody::Kept => application.watch().await,
            Custody::Leaving => {
                application.refuse();
                Ok(())
            }
        },
    }
}

async fn enter_tenant(application: &impl Application) -> Result<(), Fault> {
    match application.find_tenant() {
        None => Ok(()),
        Some(found) => {
            found.await?;
            application.admit_tenant()
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Bounds {
    pub least: Load,
    pub most: Load,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Position {
    Within,
    Outside,
}

impl Bounds {
    fn place(&self, load: Load) -> Position {
        match self.least.fits(load) && load.fits(self.most) {
            true => Position::Within,
            false => Position::Outside,
        }
    }
}

pub trait LoadWatch: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn bounds(&self) -> Bounds;
    fn load(&self) -> Load;
    fn start(&self);
    fn changed(&self) -> Operation<()>;
    fn change(&self) -> Load;
    fn expired(&self) -> Operation<()>;
    fn denial_chance(&self) -> f64;
    fn reply(&self, load: Load);
    fn deny(&self);
    fn stop(&self);
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Ending {
    Exceeded(Load),
    Expired(Load),
    Failed(Fault),
}

pub async fn watch_load(watch: impl LoadWatch) -> Result<(), Fault> {
    let bounds = watch.bounds();
    let load = watch.load();
    match bounds.place(load) {
        Position::Outside => {
            watch.reply(load);
            Ok(())
        }
        Position::Within => {
            watch.start();
            let ending = follow(&watch, bounds, load).await?;
            answer(&watch, ending);
            watch.host().pause(0.0, Priority::DEFAULT_DELAY).await?;
            watch.stop();
            conclude(&watch, ending)
        }
    }
}

async fn follow(watch: &impl LoadWatch, bounds: Bounds, load: Load) -> Result<Ending, Fault> {
    let mut followed = ControlFlow::Continue(load);
    while let ControlFlow::Continue(load) = followed {
        followed = follow_once(watch, bounds, load).await;
    }
    match followed {
        ControlFlow::Break(Ending::Failed(fault))
            if fault.code == ErrorCode::OPERATION_CANCELLED =>
        {
            Err(fault)
        }
        ControlFlow::Break(ending) => Ok(ending),
        ControlFlow::Continue(load) => Ok(Ending::Exceeded(load)),
    }
}

async fn follow_once(
    watch: &impl LoadWatch,
    bounds: Bounds,
    load: Load,
) -> ControlFlow<Ending, Load> {
    let expired = Box::pin(async { watch.expired().await });
    match select(watch.changed(), expired).await {
        Either::Left((Ok(()), _)) => {
            let load = load + watch.change();
            match bounds.place(load) {
                Position::Within => ControlFlow::Continue(load),
                Position::Outside => ControlFlow::Break(Ending::Exceeded(load)),
            }
        }
        Either::Right((Ok(()), _)) => ControlFlow::Break(Ending::Expired(load)),
        Either::Left((Err(fault), _)) | Either::Right((Err(fault), _)) => {
            ControlFlow::Break(Ending::Failed(fault))
        }
    }
}

fn answer(watch: &impl LoadWatch, ending: Ending) {
    match ending {
        Ending::Exceeded(load) => watch.reply(load),
        Ending::Expired(load) => match watch.host().uniform() < watch.denial_chance() {
            true => watch.deny(),
            false => watch.reply(load),
        },
        Ending::Failed(_) => {}
    }
}

fn conclude(watch: &impl LoadWatch, ending: Ending) -> Result<(), Fault> {
    match ending {
        Ending::Failed(fault) if fault.code == ErrorCode::WRONG_SHARD_SERVER => {
            watch.deny();
            Ok(())
        }
        Ending::Failed(fault) => Err(fault),
        Ending::Exceeded(_) | Ending::Expired(_) => Ok(()),
    }
}
