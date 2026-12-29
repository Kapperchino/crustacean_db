use std::{ffi::CString, num::NonZeroUsize};

use crustacean_backup::{
    database::{Attempt, Database, Dialect, Privilege, Transaction},
    keys::{Job, Jobs, STARTED},
    progress::{Epoch, Findings, Publicity, Span, Unfinished},
    uid::Uid,
};
use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_runtime::{
    event::Event,
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    last_first::LastFirst,
    priority::Priority,
};

use crate::{
    records::{Connection, Records},
    refusal::Refusal,
};

const NONE: Version = Version(-1);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Posting {
    pub id: Uid,
    pub epoch: Epoch,
    pub backup_epoch: Epoch,
    pub tag: Tag,
    pub total_tags: i32,
    pub start: Version,
    pub end: Option<Version>,
}

impl Posting {
    fn described(&self) -> Event {
        let event = Event::info(c"BackupRecruitment")
            .detail(c"RequestID", self.id)
            .detail(c"Tag", self.tag.to_string())
            .detail(c"Epoch", self.epoch.0 as i64)
            .detail(c"BackupEpoch", self.backup_epoch.0 as i64)
            .detail(c"StartVersion", self.start.0);
        match self.end {
            None => event,
            Some(end) => event.detail(c"EndVersion", end.0),
        }
    }
}

pub trait Garrison: Records {
    type Recruit: 'static;
    fn workers(&self) -> usize;
    fn preparation(&self) -> f64;
    fn epoch(&self) -> Epoch;
    fn old_epochs(&self) -> Vec<(Epoch, Span)>;
    fn router_tags(&self) -> i32;
    fn start(&self) -> Result<Version, Fault>;
    fn post(&self, worker: usize, posting: &Posting) -> Self::Recruit;
    fn enlist(&self, recruits: &[Self::Recruit]) -> Operation<()>;
    fn register(&self);
}

struct Muster<'a, G: Garrison> {
    garrison: &'a G,
    workers: NonZeroUsize,
    epoch: Epoch,
    recruits: LastFirst<G::Recruit>,
}

impl<G: Garrison> Muster<'_, G> {
    fn post(&mut self, posting: &Posting) {
        self.garrison.host().report(posting.described());
        let worker = self.recruits.len() % self.workers;
        self.recruits.push(self.garrison.post(worker, posting));
    }

    fn post_current(&mut self, ids: &[Uid], start: Version) {
        ids.iter().zip(0..).for_each(|(id, tag)| {
            self.post(&Posting {
                id: *id,
                epoch: self.epoch,
                backup_epoch: self.epoch,
                tag: Tag {
                    locality: Locality::LOG_ROUTER,
                    id: tag,
                },
                total_tags: ids.len() as i32,
                start,
                end: None,
            });
        });
    }

    fn post_unfinished(&mut self, unfinished: &Unfinished) {
        unfinished.starts.iter().for_each(|(tag, start)| {
            self.post(&Posting {
                id: self.garrison.unique_id(),
                epoch: self.epoch,
                backup_epoch: unfinished.epoch,
                tag: *tag,
                total_tags: unfinished.span.router_tags,
                start: *start,
                end: Some(Version(unfinished.span.end.0 - 1)),
            });
        });
    }

    fn resume(&mut self, unfinished: &Unfinished, oldest: Option<Version>) {
        let end = unfinished.span.end;
        match oldest.filter(|oldest| oldest.0 + 1 < end.0) {
            Some(_) => self.post_unfinished(unfinished),
            None => self.garrison.host().report(
                Event::info(c"SkipBackupRecruitment")
                    .detail(c"MinVersion", oldest.unwrap_or(NONE).0)
                    .detail(c"Epoch", self.epoch.0 as i64)
                    .detail(c"OldEpoch", unfinished.epoch.0 as i64)
                    .detail(c"OldEpochEnd", end.0),
            ),
        }
    }
}

pub async fn recruit_backup_workers(garrison: impl Garrison) -> Result<(), Fault> {
    let workers = NonZeroUsize::new(garrison.workers())
        .ok_or_else(|| Refusal::contradiction("the recruitment found backup workers"))?;
    let host = garrison.host();
    let preparation = garrison.preparation();
    host.pause(preparation, Priority::DEFAULT_DELAY).await?;
    let epoch = garrison.epoch();
    let old_epochs = garrison.old_epochs();
    let findings = Eventual::launch(gather(garrison.clone()));
    let mut muster = Muster {
        garrison: &garrison,
        workers,
        epoch,
        recruits: LastFirst::default(),
    };
    let ids: Vec<Uid> = (0..garrison.router_tags())
        .map(|_| garrison.unique_id())
        .collect();
    muster.post_current(&ids, garrison.start()?);
    let oldest = Eventual::launch(oldest_backup(garrison.clone()));
    completed(&findings).and(completed(&oldest)).await?;
    let (findings, oldest) = (findings.await?, oldest.await?);
    let event = Event::info(c"MinBackupVersion");
    host.report(event.detail(c"Version", oldest.unwrap_or(NONE).0));
    let old_epochs = findings.jobs.as_ref().map_or(Vec::new(), |_| old_epochs);
    findings
        .progress()?
        .unfinished(host, old_epochs)
        .iter()
        .for_each(|unfinished| muster.resume(unfinished, oldest));
    garrison.enlist(&muster.recruits).await?;
    host.report(Event::info(c"BackupRecruitmentDone"));
    garrison.register();
    Ok(())
}

fn completed<T: 'static>(work: &Eventual<T>) -> Eventual<()> {
    Eventual::all(vec![work.clone()])
}

async fn gather(garrison: impl Garrison) -> Result<Findings, Fault> {
    let database = garrison.database(Connection::Server);
    let (host, limit) = (garrison.host(), garrison.row_limit());
    Findings::gather(host, &database, limit, Publicity::Reported).await
}

async fn oldest_backup(garrison: impl Garrison) -> Result<Option<Version>, Fault> {
    let database = garrison.database(Connection::Server);
    database.discard_unbound(Dialect::ReadsItsWrites);
    let mut transaction = database.begin_untraced(Dialect::ReadsItsWrites);
    let mut oldest = read_oldest(garrison.host(), &transaction).await;
    while let Err(fault) = oldest {
        transaction.recover(fault).await?;
        transaction = database.begin_untraced(Dialect::ReadsItsWrites);
        oldest = read_oldest(garrison.host(), &transaction).await;
    }
    oldest
}

async fn read_oldest(
    host: &impl Host,
    transaction: &impl Transaction,
) -> Result<Option<Version>, Fault> {
    let reading = async {
        transaction.claim(Privilege::SystemKeys)?;
        transaction.claim(Privilege::LockAware)?;
        let started = transaction.get(STARTED).await?;
        let jobs = started.as_ref().map(Jobs::try_from).transpose()?;
        host.report(described(jobs.as_ref()));
        let jobs = jobs.unwrap_or_default();
        Ok(jobs.0.iter().map(|job| job.version).min())
    };
    Attempt::on(transaction).settle(reading).await
}

fn described(jobs: Option<&Jobs>) -> Event {
    match jobs {
        None => Event::info(c"EmptyBackupStartKey"),
        Some(Jobs(jobs)) => {
            let event = Event::info(c"GotBackupStartKey");
            jobs.iter().zip(1..).fold(event, |event, (job, place)| {
                let Job { id, version } = *job;
                event
                    .detail(numbered("BackupID", place), id)
                    .detail(numbered("Version", place), version.0)
            })
        }
    }
}

fn numbered(name: &str, place: usize) -> CString {
    CString::new(format!("{name}{place}")).unwrap_or_default()
}
