use std::convert::Infallible;

use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
};
use futures::future::{Either, select};

use crate::intake::Contents;

const SLOW_LOCK: f64 = 0.1;

pub trait Pulling: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn count_batch(&self);
    fn more(&self) -> Operation<()>;
    fn log_changed(&self) -> Operation<()>;
    fn follow_log(&self);
    fn acknowledge(&self) -> Result<(), Fault>;
    fn lock(&self) -> Operation<()>;
    fn hold(&self);
    fn report_slow_lock(&self, seconds: f64);

    fn prepare(&self);
    fn epoch(&self) -> u64;
    fn survey(&self) -> Result<Contents, Fault>;
    fn find_keys(&self) -> Operation<()>;
    fn adopt_keys(&self);
    fn finish_fetches(&self);

    fn start_applying(&self) -> Result<(), Fault>;
    fn changes(&self) -> usize;
    fn apply_change(&self, change: usize) -> Result<usize, Fault>;
    fn start_messages(&self);
    fn message(&self) -> Option<Version>;
    fn count_version(&self);
    fn apply_message(&self, version: Option<Version>) -> Result<(), Fault>;
    fn end_of_messages(&self) -> Version;
    fn last_with_data(&self, version: Version);
    fn finish_applying(&self);

    fn version(&self) -> Version;
    fn publish(&self, version: Version) -> Result<(), Fault>;
    fn check(&self) -> Result<(), Fault>;
    fn finish(&self);
    fn report_failure(&self, fault: &Fault);
}

pub async fn pull(puller: impl Pulling) -> Result<Infallible, Fault> {
    puller.count_batch();
    loop {
        peek(&puller).await?;
        update(&puller).await.map_err(|fault| {
            puller.report_failure(&fault);
            match fault.code {
                ErrorCode::WORKER_REMOVED => Fault::genuine(ErrorCode::PLEASE_REBOOT),
                _ => fault,
            }
        })?;
    }
}

enum Peeked {
    Messages,
    NewLog,
}

async fn peek(puller: &impl Pulling) -> Result<(), Fault> {
    while let Peeked::NewLog = await_log(puller).await? {
        puller.follow_log();
    }
    Ok(())
}

async fn await_log(puller: &impl Pulling) -> Result<Peeked, Fault> {
    let changed = Box::pin(async { puller.log_changed().await });
    match select(puller.more(), changed).await {
        Either::Left((arrived, _)) => arrived.map(|()| Peeked::Messages),
        Either::Right((changed, _)) => changed.map(|()| Peeked::NewLog),
    }
}

async fn update(puller: &impl Pulling) -> Result<(), Fault> {
    puller.acknowledge()?;
    lock(puller).await?;
    survey(puller).await?;
    puller.start_applying()?;
    let mut injected = 0;
    for change in 0..puller.changes() {
        injected += puller.apply_change(change)?;
    }
    let newest = apply_messages(puller)?;
    if let Some(version) = newest {
        puller.last_with_data(version);
    }
    let version = newest.unwrap_or_else(|| puller.end_of_messages());
    if injected > 0 {
        puller.last_with_data(version);
    }
    puller.finish_applying();
    if version != Version::NONE && version > puller.version() {
        puller.publish(version)?;
    }
    puller.check()?;
    puller.finish();
    Ok(())
}

async fn lock(puller: &impl Pulling) -> Result<(), Fault> {
    let since = puller.host().now();
    puller.lock().await?;
    puller.hold();
    let waited = puller.host().now() - since;
    if waited > SLOW_LOCK {
        puller.report_slow_lock(waited);
    }
    Ok(())
}

async fn survey(puller: &impl Pulling) -> Result<(), Fault> {
    puller.prepare();
    while let Survey::Outdated = survey_once(puller).await? {}
    Ok(())
}

enum Survey {
    Current,
    Outdated,
}

async fn survey_once(puller: &impl Pulling) -> Result<Survey, Fault> {
    let epoch = puller.epoch();
    match puller.survey()? {
        Contents::Encrypted => {
            puller.find_keys().await?;
            puller.adopt_keys();
            Ok(Survey::Outdated)
        }
        contents => {
            if contents == Contents::Ordinary {
                puller.finish_fetches();
            }
            Ok(match puller.epoch() == epoch {
                true => Survey::Current,
                false => Survey::Outdated,
            })
        }
    }
}

fn apply_messages(puller: &impl Pulling) -> Result<Option<Version>, Fault> {
    puller.start_messages();
    let mut newest = None;
    while let Some(position) = puller.message() {
        if newest.is_none_or(|newest| position > newest) && position > puller.version() {
            puller.count_version();
            newest = Some(position);
        }
        puller.apply_message(newest)?;
    }
    Ok(newest)
}
