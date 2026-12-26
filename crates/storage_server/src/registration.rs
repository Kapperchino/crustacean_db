use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Odds, Operation, Site},
    priority::Priority,
};
use futures::TryFutureExt;

use crate::choice::choose;

const RESTART_WITH_HISTORY: Site = Site {
    component: "storage registration",
    number: 1,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Regular,
    Testing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum History {
    Empty,
    Moved,
}

pub trait Transactor {
    fn recover(&self, fault: Fault) -> Operation<()>;
}

pub trait Registrar: Transactor {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn admission(&self) -> Option<Operation<()>>;
    fn accept_requests(&self);
    fn refuse_requests(&self);
    fn kind(&self) -> Result<Kind, Fault>;
    fn learn_encryption(&self) -> Operation<()>;
    fn open(&self);
    fn follow_proxies(&self);
    fn proxies_changed(&self) -> Operation<()>;
    fn ask(&self) -> Operation<()>;
    fn check_encryption(&self) -> Result<(), Fault>;
    fn propose(&self) -> Result<(), Fault>;
    fn commit(&self) -> Operation<()>;
    fn adopt(&self) -> History;
    fn report_restart(&self);
    fn read_pair_tag(&self) -> Operation<()>;
    fn propose_testing(&self) -> Result<(), Fault>;
    fn adopt_pair_tag(&self);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Progress {
    Settled,
    Outdated,
}

async fn unless_outdated(
    registrar: &impl Registrar,
    step: impl Fn() -> Operation<()>,
) -> Result<Progress, Fault> {
    choose([Progress::Settled, Progress::Outdated].into_iter().map(
        |progress| -> Operation<Progress> {
            let settled = match progress {
                Progress::Settled => step(),
                Progress::Outdated => registrar.proxies_changed(),
            };
            Box::pin(settled.map_ok(move |()| progress))
        },
    ))
    .await
}

async fn enter(registrar: &impl Registrar) -> Result<Progress, Fault> {
    registrar.propose()?;
    let progress = unless_outdated(registrar, || registrar.commit()).await?;
    let history = match progress {
        Progress::Outdated => History::Empty,
        Progress::Settled => registrar.adopt(),
    };
    match history == History::Moved
        && registrar
            .host()
            .misbehaves(RESTART_WITH_HISTORY, Odds::Usual)
    {
        true => {
            registrar.report_restart();
            Err(Fault::genuine(ErrorCode::PLEASE_REBOOT))
        }
        false => Ok(progress),
    }
}

async fn recovered(
    transactor: &impl Transactor,
    attempt: Result<Progress, Fault>,
) -> Result<Progress, Fault> {
    match attempt {
        Ok(progress) => Ok(progress),
        Err(fault) => transactor.recover(fault).await.map(|()| Progress::Outdated),
    }
}

async fn register_regular(registrar: &impl Registrar) -> Result<(), Fault> {
    registrar.learn_encryption().await?;
    registrar.open();
    let mut progress = Progress::Outdated;
    while progress == Progress::Outdated {
        registrar.follow_proxies();
        progress = match unless_outdated(registrar, || registrar.ask()).await? {
            Progress::Outdated => Progress::Outdated,
            Progress::Settled => {
                registrar.check_encryption()?;
                let attempt = enter(registrar).await;
                recovered(registrar, attempt).await?
            }
        };
    }
    Ok(())
}

async fn enter_testing(registrar: &impl Registrar) -> Result<Progress, Fault> {
    registrar.read_pair_tag().await?;
    registrar.propose_testing()?;
    registrar.commit().await?;
    registrar.adopt_pair_tag();
    Ok(Progress::Settled)
}

async fn register_testing(registrar: &impl Registrar) -> Result<(), Fault> {
    let mut progress = Progress::Outdated;
    while progress == Progress::Outdated {
        let attempt = enter_testing(registrar).await;
        progress = recovered(registrar, attempt).await?;
    }
    Ok(())
}

pub async fn register(registrar: impl Registrar) -> Result<(), Fault> {
    match registrar.admission() {
        Some(admission) => {
            admission.await?;
            registrar.accept_requests();
        }
        None => registrar.refuse_requests(),
    }
    match registrar.kind()? {
        Kind::Testing => register_testing(&registrar).await,
        Kind::Regular => register_regular(&registrar).await,
    }
}

pub trait TenantLoader: Transactor {
    fn read_version(&self) -> Operation<()>;
    fn read_tenants(&self) -> Operation<()>;
    fn adopt(&self) -> Result<(), Fault>;
}

async fn load(loader: &impl TenantLoader) -> Result<Progress, Fault> {
    loader.read_version().await?;
    loader.read_tenants().await?;
    loader.adopt()?;
    Ok(Progress::Settled)
}

pub async fn load_tenants(loader: impl TenantLoader) -> Result<(), Fault> {
    let mut progress = Progress::Outdated;
    while progress == Progress::Outdated {
        let attempt = load(&loader).await;
        progress = recovered(&loader, attempt).await?;
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Membership {
    Possible,
    Gone,
}

pub trait Outcast: Transactor {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn membership(&self) -> Operation<Membership>;
    fn retry_delay(&self) -> f64;
    fn retry(&self, attempt: i32);
    fn report_failure(&self, fault: &Fault);
}

async fn check_membership(outcast: &impl Outcast, attempt: &mut i32) -> Result<Progress, Fault> {
    match outcast.membership().await? {
        Membership::Gone => Ok(Progress::Settled),
        Membership::Possible => {
            outcast
                .host()
                .pause_about(outcast.retry_delay(), Priority::UPDATE_STORAGE)
                .await?;
            outcast.retry(*attempt);
            *attempt = attempt.wrapping_add(1);
            Ok(Progress::Outdated)
        }
    }
}

pub async fn await_removal(outcast: impl Outcast) -> Result<(), Fault> {
    let mut attempt = 0;
    let mut progress = Progress::Outdated;
    while progress == Progress::Outdated {
        progress = match check_membership(&outcast, &mut attempt).await {
            Ok(progress) => progress,
            Err(fault) => {
                outcast.recover(fault).await?;
                outcast.report_failure(&fault);
                Progress::Outdated
            }
        };
    }
    Ok(())
}

pub trait LogFolder {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn interval(&self) -> f64;
    fn clean(&self) -> Result<(), Fault>;
    fn report_failure(&self, fault: &Fault);
}

async fn clean(folder: &impl LogFolder) -> Result<(), Fault> {
    folder
        .host()
        .pause_about(folder.interval(), Priority::DEFAULT_DELAY)
        .await?;
    folder.clean()
}

pub async fn clean_logs(folder: impl LogFolder) -> Result<(), Fault> {
    let mut outcome = Ok(());
    while outcome.is_ok() {
        outcome = clean(&folder).await;
    }
    if let Err(fault) = outcome {
        folder.report_failure(&fault);
    }
    Ok(())
}
