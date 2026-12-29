use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    database::{Database, Dialect, Isolation, Privilege, Row, Selection, Transaction, persevere},
    file::restoring::preloading::set_range_coalescing,
    uid::Uid,
    wire::Reader,
};
use crustacean_blob::{
    container::Zstd,
    migration::{Copying, Granule, Logs, Migration, Phase, Progress, Readiness, Remainder, Replay},
};
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_management::{lock, maintenance, office::Office};
use crustacean_runtime::{
    crew::Crew,
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::future::{Either, select};

use crate::{
    depot::Opener,
    manifest::{Archive, Shelf},
    regions::{Portion, Regions},
    restoration::{Restoration, Status},
    text::described,
};

const DATA_MOVES: &[u8] = b"\xff/dataMoves/";
const KEY_SERVERS: &[u8] = b"\xff/keyServers/";
const SERVER_KEYS: &[u8] = b"\xff/serverKeys/";
const SERVER_LIST: &[u8] = b"\xff/serverList/";
const SERVER_TAGS: &[u8] = b"\xff/serverTag/";
const LEAST_COMMIT_VERSION: &[u8] = b"\xff/minRequiredCommitVersion";
const LAST_USER_KEY: &[u8] = b"\xff";
const HELD: &[u8] = b"1";
const RELEASED: &[u8] = b"";
const MANY: usize = 1_000_000;
const DISTRIBUTION_OFF: i32 = 0;
const REPLY_REST: f64 = 1.0;
const MOVE_REST: f64 = 2.0;
const RESTORE_ERROR: Fault = Fault::genuine(ErrorCode(2301));
const MISSING_DATA: Fault = Fault::genuine(ErrorCode(2363));
const MISSING_LOGS: Fault = Fault::genuine(ErrorCode(2384));
const CORRUPTED_LOGS: Fault = Fault::genuine(ErrorCode(2385));
const PRIVILEGES: &[Privilege] = &[
    Privilege::FirstInLine,
    Privilege::SystemKeys,
    Privilege::LockAware,
];

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Rhythm {
    pub check: f64,
    pub retries: i32,
    pub most_splits: usize,
    pub portion: Portion,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogSpan {
    pub first: Option<Version>,
    pub end: Option<Version>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Portioned {
    pub range: KeyRange,
    pub since: Version,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SplitAnswer {
    pub keys: Vec<Bytes>,
    pub remainder: Remainder,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    Elsewhere,
    Unsupported,
    Delayed,
}

pub trait Reply<T>: 'static {
    fn send(self, answer: T);
    fn refuse(self, refusal: Refusal);
}

pub enum Question<A> {
    Shards(A),
    Load(KeyRange, A),
    Splits(KeyRange, i64, A),
    Total(A),
    Engine(A),
}

pub struct Unsupported<A> {
    pub refusal: Refusal,
    pub reply: A,
}

pub struct Halt<A> {
    pub by: Uid,
    pub reply: A,
}

pub trait LogShelf {
    fn latest_folder(&self, base: &Bytes) -> Operation<Option<Bytes>>;
}

pub trait Post: Host + Zstd + LogShelf {
    type Database: Database;
    type Office: Office;
    type Opener: Opener;
    type Reply: Reply<Version> + Reply<i64> + Reply<SplitAnswer> + Reply<()>;

    fn id(&self) -> Uid;
    fn database(&self) -> &Self::Database;
    fn office(&self) -> &Self::Office;
    fn address(&self) -> String;
    fn explain(&self, fault: Fault) -> String;
    fn answer_health_checks(&self) -> Operation<()>;
    fn next_halt(&self) -> Operation<Halt<Self::Reply>>;
    fn next_question(&self) -> Operation<Question<Self::Reply>>;
    fn next_unsupported(&self) -> Operation<Unsupported<Self::Reply>>;
    fn join_storage(&self) -> Operation<()>;
    fn ownership(&self) -> Bytes;
    fn raw_read_version(&self, transaction: &Tx<Self>) -> Operation<Version>;
    fn describe_logs(&self, folder: &Bytes) -> Operation<LogSpan>;
    fn covers(&self, logs: Logs, ranges: &[Portioned]) -> Operation<bool>;
    fn replay(
        &self,
        tag: &str,
        folder: &Bytes,
        ranges: &[Portioned],
        target: Version,
    ) -> Operation<Version>;
}

type Tx<P> = <<P as Post>::Database as Database>::Transaction;

struct Migrator<P: Post> {
    post: P,
    rhythm: Rhythm,
    logs: Bytes,
    archive: Archive<P, P::Database, P::Opener>,
    migration: RefCell<Migration>,
    granules: RefCell<Vec<Uid>>,
    crew: Crew,
}

pub fn user_keys() -> KeyRange {
    KeyRange::until_key(Bytes::from_static(LAST_USER_KEY))
}

fn keys_of(server: Uid) -> Bytes {
    [SERVER_KEYS, &server.bytes(), b"/"].concat().into()
}

pub async fn log_folder(shelf: &impl LogShelf, base: Bytes) -> Result<Bytes, Fault> {
    match base.starts_with(b"file://") {
        false => Ok(base),
        true => {
            let latest = shelf.latest_folder(&base).await?;
            latest.ok_or(MISSING_LOGS)
        }
    }
}

impl<P: Post> Migrator<P>
where
    P::Office: Office<Transaction = Tx<P>>,
    <P::Opener as Opener>::Store: Shelf,
{
    fn restoration(&self) -> Restoration<P, P::Database> {
        Restoration {
            host: self.post.clone(),
            database: self.post.database().clone(),
            range: user_keys(),
            page: self.archive.knobs.page,
        }
    }

    async fn rest(&self) -> Result<(), Fault> {
        self.post
            .pause(self.rhythm.check, Priority::DEFAULT_DELAY)
            .await
    }

    async fn wait_for_manifest(&self) -> Result<(), Fault> {
        let mut waiting = true;
        while waiting {
            let restoration = self.restoration();
            let progress = restoration.progress().await?;
            let phase = progress
                .and_then(|progress| progress.status.phase())
                .ok_or_else(|| Fault::violated("a restore is under way"))?;
            waiting = match phase.readiness() {
                Readiness::Ready => !self.adopt_granules(&restoration).await?,
                Readiness::Waiting => true,
                Readiness::Overtaken => {
                    self.post.report(
                        Event::info(c"BlobMigratorUnexpectedPhase")
                            .detail(c"Phase", i64::from(Status::from(phase).phase)),
                    );
                    Err(RESTORE_ERROR)?
                }
            };
            if waiting {
                self.rest().await?;
            }
        }
        Ok(())
    }

    async fn adopt_granules(
        &self,
        restoration: &Restoration<P, P::Database>,
    ) -> Result<bool, Fault> {
        let active = self.archive.active_granules().await?;
        let found = !active.is_empty();
        if found {
            active.iter().for_each(|granule| {
                self.post.report(
                    Event::info(c"RestorableGranule")
                        .detail(c"GranuleId", Uid(granule.granule.0).to_string())
                        .detail(c"KeyRange", described(&granule.range))
                        .detail(c"Version", granule.contents.version.0)
                        .detail(c"SizeInBytes", granule.contents.bytes),
                );
            });
            self.granules.replace(
                active
                    .iter()
                    .map(|granule| Uid(granule.granule.0))
                    .collect(),
            );
            let granules = active
                .into_iter()
                .map(|granule| Granule {
                    range: granule.range,
                    contents: granule.contents,
                })
                .collect();
            self.migration.replace(Migration::new(granules));
            let latest = self.latest();
            let target = restoration.target(latest).await?;
            if target < latest {
                self.post.report(
                    Event::info(c"UnsupportedRestoreVersion")
                        .detail(c"MaxBlobGranulesVersion", latest.0)
                        .detail(c"TargetVersion", target.0),
                );
                Err(MISSING_DATA)?;
            }
            let copying = Status::from(Phase::CopyingData);
            restoration
                .advance(copying, Some(Phase::LoadedManifest))
                .await?;
        }
        Ok(found)
    }

    fn latest(&self) -> Version {
        self.migration.borrow().latest()
    }

    async fn prepare(&self) -> Result<(), Fault> {
        self.wait_for_moves().await?;
        let (office, database) = (self.post.office(), self.post.database());
        let former =
            maintenance::set_distribution(office.clone(), database.clone(), DISTRIBUTION_OFF)
                .await?;
        self.post.join_storage().await?;
        self.release_keys().await?;
        self.claim_keys().await?;
        maintenance::set_distribution(office.clone(), database.clone(), former)
            .await
            .map(drop)
    }

    async fn wait_for_moves(&self) -> Result<(), Fault> {
        let database = self.post.database();
        database.discard_unbound(Dialect::Native);
        let moves = KeyRange::starting_with(Bytes::from_static(DATA_MOVES));
        let mut retries = 0;
        let mut moving = true;
        let mut kept = None;
        while moving {
            let transaction = database.begin(Dialect::Native);
            drop(kept.replace(transaction.clone()));
            let observed = async {
                PRIVILEGES
                    .iter()
                    .try_for_each(|privilege| transaction.claim(*privilege))?;
                let rows = transaction.scan(&moves, MANY).await?.every();
                match rows.is_empty() {
                    true => Ok(false),
                    false => {
                        self.post.pause(MOVE_REST, Priority::DEFAULT_DELAY).await?;
                        retries += 1;
                        match retries > self.rhythm.retries {
                            true => Err(RESTORE_ERROR),
                            false => Ok(true),
                        }
                    }
                }
            };
            moving = match observed.await {
                Ok(moving) => moving,
                Err(fault) => transaction.recover(fault).await.map(|()| true)?,
            };
        }
        Ok(())
    }

    async fn claim_keys(&self) -> Result<(), Fault> {
        persevere(
            &self.post.database().begin(Dialect::Native),
            PRIVILEGES,
            async |transaction| {
                let ownership = self.post.ownership();
                let shards = Bytes::from_static(KEY_SERVERS);
                set_range_coalescing(transaction, &shards, &user_keys(), &ownership).await?;
                let own = keys_of(self.post.id());
                let held = Bytes::from_static(HELD);
                set_range_coalescing(transaction, &own, &user_keys(), &held).await?;
                transaction.commit().await
            },
        )
        .await
    }

    async fn release_keys(&self) -> Result<(), Fault> {
        let database = self.post.database();
        database.discard_unbound(Dialect::Native);
        let mut retries = 0;
        let mut kept = None;
        let mut releasing = true;
        while releasing {
            let transaction = database.begin(Dialect::Native);
            drop(kept.replace(transaction.clone()));
            releasing = match self.release_from_all(&transaction).await {
                Ok(()) => false,
                Err(fault) => {
                    transaction.recover(fault).await?;
                    retries += 1;
                    match retries > self.rhythm.retries {
                        true => Err(RESTORE_ERROR)?,
                        false => true,
                    }
                }
            };
        }
        Ok(())
    }

    async fn release_from_all(&self, transaction: &Tx<P>) -> Result<(), Fault> {
        PRIVILEGES
            .iter()
            .try_for_each(|privilege| transaction.claim(*privilege))?;
        let listed = KeyRange::starting_with(Bytes::from_static(SERVER_LIST));
        let selection = Selection {
            rows: Some(MANY as i32),
            isolation: Isolation::Snapshot,
            ..Selection::from(&listed)
        };
        let servers = transaction.select(&selection).await?.complete()?;
        for server in &servers {
            self.release_from(transaction, server).await?;
        }
        transaction.commit().await
    }

    async fn release_from(&self, transaction: &Tx<P>, server: &Row) -> Result<(), Fault> {
        let id = &server.key[SERVER_LIST.len()..];
        self.post.office().contact(&server.value)?;
        let tag = transaction.get(&[SERVER_TAGS, id].concat()).await?;
        if tag.is_some() && *id != self.post.id().bytes() {
            let place: Bytes = [SERVER_KEYS, id, b"/"].concat().into();
            let held =
                Regions::read(transaction, &place, &user_keys(), self.rhythm.portion).await?;
            let owning = held
                .boundaries
                .iter()
                .any(|boundary| boundary.value != RELEASED);
            if owning {
                let released = Bytes::from_static(RELEASED);
                set_range_coalescing(transaction, &place, &user_keys(), &released).await?;
                self.post.report(
                    Event::info(c"UnassignKeys")
                        .detail(c"Keys", &user_keys())
                        .detail(c"SS", Uid::read(&mut Reader::new(id))?),
                );
            }
        }
        Ok(())
    }

    async fn pass_restored_versions(&self) -> Result<(), Fault> {
        persevere(
            &self.post.database().begin(Dialect::Native),
            PRIVILEGES,
            async |transaction| {
                let current = self.post.raw_read_version(transaction).await?;
                let expected = self.latest();
                let named =
                    |event: Event| event.detail(c"From", current.0).detail(c"To", expected.0);
                match current <= expected {
                    true => {
                        let least = (expected.0 + 1).to_le_bytes();
                        transaction.set(LEAST_COMMIT_VERSION, &least)?;
                        self.post.report(named(Event::info(c"AdvanceVersion")));
                        transaction.commit().await
                    }
                    false => {
                        self.post.report(named(Event::info(c"SkipAdvanceVersion")));
                        Ok(())
                    }
                }
            },
        )
        .await
    }

    async fn measure_progress(&self) -> Result<Copying, Fault> {
        let restoration = self.restoration();
        persevere(
            &self.post.database().begin(Dialect::Native),
            PRIVILEGES,
            async |transaction| {
                let place = keys_of(self.post.id());
                let held =
                    Regions::read(transaction, &place, &user_keys(), self.rhythm.portion).await?;
                let ends = held.boundaries.iter().skip(1).map(|next| next.key.clone());
                let ends = ends.chain([Bytes::from_static(LAST_USER_KEY)]);
                let unfinished = held
                    .boundaries
                    .iter()
                    .zip(ends)
                    .filter(|(boundary, _)| boundary.value == HELD)
                    .map(|(boundary, end)| {
                        KeyRange::new(boundary.key.clone(), end).map_err(Fault::genuine)
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let Progress { percent, copying } = self
                    .migration
                    .borrow()
                    .progress(&user_keys(), &unfinished)
                    .ok_or_else(|| Fault::violated("restorable granules have bytes"))?;
                self.post
                    .report(Event::info(c"BlobMigratorProgress").detail(c"Progress", percent));
                let status = Status {
                    progress: percent as i32,
                    ..Status::from(Phase::CopyingData)
                };
                restoration
                    .advance(status, Some(Phase::CopyingData))
                    .await?;
                Ok(copying)
            },
        )
        .await
    }

    async fn follow_progress(self: Rc<Self>) -> Result<(), Fault> {
        let restoration = self.restoration();
        while self.measure_progress().await? == Copying::Unfinished {
            self.rest().await?;
        }
        restoration
            .advance(Status::from(Phase::ApplyingLogs), Some(Phase::CopyingData))
            .await?;
        lock::unlock_database(self.post.database().clone(), self.post.id()).await?;
        self.post.report(Event::info(c"BlobMigratorCopied"));
        self.apply_logs().await?;
        restoration
            .advance(Status::from(Phase::Done), Some(Phase::ApplyingLogs))
            .await?;
        self.post.report(Event::info(c"BlobMigratorDone"));
        Ok(())
    }

    fn lament_logs(&self) -> Fault {
        self.post
            .report(Event::info(c"InvalidMutationLogs").detail(c"Url", &self.logs));
        MISSING_LOGS
    }

    fn portions(&self, granules: &[usize]) -> Vec<Portioned> {
        let ids = self.granules.borrow();
        let migration = self.migration.borrow();
        granules
            .iter()
            .map(|index| {
                let granule = migration.granule(*index);
                self.post.report(
                    Event::info(c"ApplyMutationLogVersion")
                        .detail(c"GID", ids[*index])
                        .detail(c"Ver", granule.contents.version.0),
                );
                Portioned {
                    range: granule.range.clone(),
                    since: granule.contents.version,
                }
            })
            .collect()
    }

    async fn apply_logs(&self) -> Result<(), Fault> {
        let folder = log_folder(&self.post, self.logs.clone()).await?;
        let started = self.post.now();
        let span = self.post.describe_logs(&folder).await?;
        self.post.report(
            Event::info(c"DescribeBackupLatency").detail(c"Seconds", self.post.now() - started),
        );
        let end = span.end.ok_or_else(|| self.lament_logs())?;
        let first = span.first.ok_or_else(|| self.lament_logs())?;
        let logs = Logs {
            first,
            last: Version(end.0 - 1),
        };
        let target = self.restoration().target(logs.last).await?;
        let replay = self.migration.borrow().replay(target, logs);
        match replay {
            Replay::Unneeded => {
                self.post
                    .report(Event::info(c"SkipMutationLogs").detail(c"TargetVersion", target.0));
                Ok(())
            }
            Replay::Missing => {
                self.post.report(
                    Event::info(c"MissingMutationLogs")
                        .detail(c"MinLogVersion", logs.first.0)
                        .detail(c"TargetVersion", logs.last.0),
                );
                Err(MISSING_LOGS)
            }
            Replay::Uncovered { granule, before } => {
                self.note_target(target, logs);
                self.portions(&before);
                let version = self.migration.borrow().granule(granule).contents.version;
                self.post.report(
                    Event::info(c"InvalidMutationLogs")
                        .detail(c"Granule", self.granules.borrow()[granule])
                        .detail(c"GranuleVersion", version.0)
                        .detail(c"MinLogVersion", logs.first.0)
                        .detail(c"MaxLogVersion", logs.last.0)
                        .detail(c"TargetVersion", target.0),
                );
                Err(CORRUPTED_LOGS)
            }
            Replay::Needed(granules) => {
                self.note_target(target, logs);
                let portions = self.portions(&granules);
                self.replay(&folder, logs, &portions, target).await
            }
        }
    }

    fn note_target(&self, target: Version, logs: Logs) {
        if target > logs.last {
            self.post.report(
                Event::info(c"SkipTargetVersion")
                    .detail(c"MaxLogVersion", logs.last.0)
                    .detail(c"TargetVersion", target.0),
            );
        }
    }

    async fn replay(
        &self,
        folder: &Bytes,
        logs: Logs,
        portions: &[Portioned],
        target: Version,
    ) -> Result<(), Fault> {
        if !self.post.covers(logs, portions).await? {
            self.post.report(
                Event::info(c"InvalidMutationLogs")
                    .detail(c"MinLogVersion", logs.first.0)
                    .detail(c"MaxLogVersion", logs.last.0),
            );
            Err(CORRUPTED_LOGS)?;
        }
        let tag = format!("blobrestore-{:016x}", self.post.id().0[0]);
        self.post.report(
            Event::info(c"ApplyMutationLogs")
                .detail(c"MinVer", logs.first.0)
                .detail(c"MaxVer", logs.last.0),
        );
        self.post
            .report(Event::info(c"ApplyMutationLogsStart").detail(c"Tag", tag.clone()));
        let version = self.post.replay(&tag, folder, portions, target).await?;
        self.post
            .report(Event::info(c"ApplyMutationLogsComplete").detail(c"Version", version.0));
        Ok(())
    }

    async fn answer_questions(self: Rc<Self>) -> Result<(), Fault> {
        let mut answering = Ok(());
        while answering.is_ok() {
            answering = self.post.next_question().await.map(|question| {
                self.answer(question);
            });
        }
        answering
    }

    fn answer(self: &Rc<Self>, question: Question<P::Reply>) {
        let bytes = |range: &KeyRange| self.migration.borrow().bytes(range);
        match question {
            Question::Shards(reply) => reply.send(self.latest()),
            Question::Total(reply) => reply.send(bytes(&user_keys())),
            Question::Engine(reply) => reply.send(()),
            Question::Load(range, reply) => {
                let migrator = self.clone();
                self.crew.rely_on(async move {
                    migrator
                        .post
                        .pause(REPLY_REST, Priority::DEFAULT_DELAY)
                        .await?;
                    let bytes = migrator.migration.borrow().bytes(&range);
                    reply.send(bytes);
                    Ok(())
                });
            }
            Question::Splits(range, least, reply) => {
                let splits = self
                    .migration
                    .borrow()
                    .splits(&range, least, self.rhythm.most_splits);
                if splits.remainder == Remainder::More {
                    self.post.report(
                        Event::info(c"BlobMigratorSplitMetricsContinued")
                            .detail(c"Range", &range)
                            .detail(c"Splits", splits.keys.len()),
                    );
                }
                reply.send(SplitAnswer {
                    keys: splits.keys,
                    remainder: splits.remainder,
                });
            }
        }
    }

    async fn refuse_questions(self: Rc<Self>) -> Result<(), Fault> {
        let mut refusing = Ok(());
        while refusing.is_ok() {
            refusing = self.post.next_unsupported().await.map(|unsupported| {
                let Unsupported { refusal, reply } = unsupported;
                match refusal {
                    Refusal::Elsewhere | Refusal::Unsupported => {
                        Reply::<()>::refuse(reply, refusal);
                    }
                    Refusal::Delayed => {
                        let post = self.post.clone();
                        self.crew.rely_on(async move {
                            post.pause(REPLY_REST, Priority::DEFAULT_DELAY).await?;
                            Reply::<()>::refuse(reply, refusal);
                            Ok(())
                        });
                    }
                }
            });
        }
        refusing
    }

    async fn serve(self: &Rc<Self>) -> Result<(), Fault> {
        self.crew.rely_on(self.post.answer_health_checks());
        self.crew.rely_on(self.clone().follow_progress());
        self.crew.rely_on(self.clone().answer_questions());
        self.crew.rely_on(self.clone().refuse_questions());
        match select(self.post.next_halt(), self.crew.failure()).await {
            Either::Left((halt, _)) => {
                let Halt { by, reply } = halt?;
                reply.send(());
                self.post
                    .report(Event::info(c"BlobMigratorHalted").detail(c"ReqID", by));
                self.crew.dismiss();
                Ok(())
            }
            Either::Right((failed, _)) => failed,
        }
    }

    async fn run(self: &Rc<Self>) -> Result<(), Fault> {
        self.wait_for_manifest().await?;
        let database = self.post.database().clone();
        lock::lock_database(self.post.office().clone(), database, self.post.id()).await?;
        self.prepare().await?;
        self.pass_restored_versions().await?;
        self.serve().await
    }
}

pub struct Assignment<P: Post> {
    pub post: P,
    pub rhythm: Rhythm,
    pub logs: Bytes,
    pub archive: Archive<P, P::Database, P::Opener>,
}

pub async fn migrate<P>(assignment: Assignment<P>) -> Result<(), Fault>
where
    P: Post,
    P::Office: Office<Transaction = Tx<P>>,
    <P::Opener as Opener>::Store: Shelf,
{
    let Assignment {
        post,
        rhythm,
        logs,
        archive,
    } = assignment;
    let migrator = Rc::new(Migrator {
        post,
        rhythm,
        logs,
        archive,
        migration: RefCell::default(),
        granules: RefCell::default(),
        crew: Crew::default(),
    });
    let outcome = migrator.run().await;
    if let Err(fault) = outcome {
        let post = &migrator.post;
        post.report(Event::info(c"BlobMigratorError").because(fault));
        let reason = post.explain(fault);
        let message = format!("Migrator failure '{reason}' on {}", post.address());
        let failed = Status::failed(message.into());
        migrator.restoration().advance(failed, None).await?;
    }
    migrator.crew.dismiss();
    Ok(())
}
