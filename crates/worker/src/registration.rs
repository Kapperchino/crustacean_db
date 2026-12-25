use std::pin::pin;

use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use crustacean_wire::uid::Uid;
use futures::{
    FutureExt,
    future::{Either, pending, select},
};

const PATIENCE: f64 = 300.0;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Mismatch {
    pub file: String,
    pub stored: String,
    pub current: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClusterFile {
    Matches,
    Differs(Mismatch),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DatabaseInfo {
    Held,
    Wanted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiskFiles {
    Recovering,
    Recovered,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Particulars {
    pub informed_by: Uid,
    pub disk_files: DiskFiles,
    pub cluster: Option<Uid>,
}

pub trait Desk {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn cluster_file(&self) -> Operation<ClusterFile>;
    fn prepare(&self, generation: i64, file: &ClusterFile);
    fn controller(&self) -> Option<Uid>;
    fn particulars(&self) -> Particulars;
    fn register(&self, database_info: DatabaseInfo) -> Operation<()>;
    fn accept(&self) -> String;
    fn changed(&self) -> Operation<()>;
}

#[derive(Clone, Copy, Debug)]
enum Record {
    Correct,
    WrongSince(f64),
}

impl Record {
    fn updated(self, file: &ClusterFile, now: f64) -> Self {
        match (file, self) {
            (ClusterFile::Matches, _) => Self::Correct,
            (ClusterFile::Differs(_), Self::Correct) => Self::WrongSince(now),
            (ClusterFile::Differs(_), Self::WrongSince(_)) => self,
        }
    }

    fn severity(self, now: f64) -> Severity {
        match self {
            Self::WrongSince(since) if now - since > PATIENCE => Severity::Alarm,
            _ => Severity::Warning,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum History {
    NeverRegistered,
    Registered,
}

pub struct Registration<D> {
    desk: D,
    unknown_controller_timeout: f64,
    generation: i64,
    record: Record,
    history: History,
}

impl<D: Desk> Registration<D> {
    pub fn new(desk: D, unknown_controller_timeout: f64) -> Self {
        Self {
            desk,
            unknown_controller_timeout,
            generation: 0,
            record: Record::Correct,
            history: History::NeverRegistered,
        }
    }

    pub async fn run(mut self) -> Result<(), Fault> {
        let mut reply: Operation<()>;
        loop {
            self.fill_in().await?;
            let controller = self.desk.controller();
            reply = match controller {
                None => pending().boxed_local(),
                Some(controller) => self.register(controller),
            };
            self.attend(&mut reply, controller).await?;
        }
    }

    async fn fill_in(&mut self) -> Result<(), Fault> {
        let file = self.desk.cluster_file().await?;
        let now = self.desk.host().now();
        self.record = self.record.updated(&file, now);
        self.desk.prepare(self.generation, &file);
        self.generation += 1;
        match file {
            ClusterFile::Matches => {}
            ClusterFile::Differs(Mismatch {
                file,
                stored,
                current,
            }) => self.report(
                Event::new(self.record.severity(now), c"IncorrectClusterFileContents")
                    .detail(c"ClusterFile", file)
                    .detail(c"StoredConnectionString", stored)
                    .detail(c"CurrentConnectionString", current),
            ),
        }
        Ok(())
    }

    fn register(&mut self, controller: Uid) -> Operation<()> {
        let Particulars {
            informed_by,
            disk_files,
            cluster,
        } = self.desk.particulars();
        let database_info = match self.history {
            History::Registered if informed_by == controller => DatabaseInfo::Held,
            _ => DatabaseInfo::Wanted,
        };
        self.history = History::Registered;
        self.report(
            Event::info(c"WorkerRegister")
                .detail(c"CCID", controller.abbreviated())
                .detail(c"Generation", self.generation)
                .detail(
                    c"RecoveredDiskFiles",
                    i64::from(disk_files == DiskFiles::Recovered),
                )
                .detail(c"ClusterId", cluster.map(Uid::abbreviated)),
        );
        self.desk.register(database_info)
    }

    async fn attend(
        &self,
        reply: &mut Operation<()>,
        controller: Option<Uid>,
    ) -> Result<(), Fault> {
        let started = self.desk.host().now();
        let mut outcome = self.await_news(reply).await?;
        while outcome == News::None {
            match controller {
                Some(_) => {}
                None => self.report(
                    Event::new(Severity::Warning, c"WorkerRegisterTimeout")
                        .detail(c"WaitTime", self.desk.host().now() - started),
                ),
            }
            outcome = self.await_news(reply).await?;
        }
        match outcome {
            News::None | News::Changed => {}
            News::Registered => {
                let class = self.desk.accept();
                self.report(
                    Event::info(c"WorkerRegisterReply")
                        .detail(c"CCID", self.desk.controller().map(Uid::abbreviated))
                        .detail(c"ProcessClass", class),
                );
            }
        }
        Ok(())
    }

    async fn await_news(&self, reply: &mut Operation<()>) -> Result<News, Fault> {
        let timeout = pin!(async {
            let host = self.desk.host();
            host.pause(self.unknown_controller_timeout, Priority::DEFAULT_DELAY)
                .await
        });
        match select(reply, select(timeout, self.desk.changed())).await {
            Either::Left((registered, _)) => registered.map(|()| News::Registered),
            Either::Right((Either::Left((elapsed, _)), _)) => elapsed.map(|()| News::None),
            Either::Right((Either::Right((changed, _)), _)) => changed.map(|()| News::Changed),
        }
    }

    fn report(&self, event: Event) {
        self.desk.host().report(event.by(Reporter::Nobody));
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum News {
    None,
    Changed,
    Registered,
}
