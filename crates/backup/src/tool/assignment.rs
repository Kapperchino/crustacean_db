use std::{cell::Cell, rc::Rc};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{event::Severity, fault::Fault, host::Host, priority::Priority};
use crustacean_status::json::Object;
use futures::future::{Either, select};

use crate::{
    container::expiring::{Expiry, Insistence},
    database::transact,
    file::{
        agency::{Agency, Awaited},
        cleaning::{Cleaning, Intent},
        depot::{Archive, Depot, Depth},
        describing::{Errors, describe_restores},
        restoring::{
            abort::abort_restore_for_good,
            moving::Moving,
            parallel::ParallelRestore,
            request::{FAILED as UNRESTORED, Patience as RestorePatience, RestoreRequest},
            submission::{After, Before, Contents, RestoreSubmission, Snapshots},
            watching::{Reporting, wait_for_restore},
        },
        submission::{Course, LogSource, Place, Scope, Secrecy, Submission},
        timekeeping::{UNDATED, version_at},
    },
    local_time::LocalTime,
    packed::Packed,
    replica::agency::{Partners, Patience as ReplicaPatience, Scrutiny},
    tool::{
        agents::{run_backups, run_replicas},
        choices::Choice,
        console::Console,
        containing::{Counter, Form as DescriptionForm},
        front::Errand,
        modifying::{Changes, Modification},
        office::Office,
        operating::{Desk, Form, Patience, Rehearsal},
        program::{Action, BackupAction, Program, ReplicaAction, RestoreAction},
        querying::{Detail, Moment, Query, Refusal},
        reach::{Reach, Tracing},
        refusing::{Command, FAILED},
        replicating::ReplicaDesk,
        restoring::{RestoreDesk, Target},
        settings::Stop,
        tags::list_tags,
    },
    trace::{stretches, unsigned},
};

const DEFAULT_TAG: &str = "default";
const NORMAL_END: &[u8] = b"\xff";
const NONE: Version = Version(-1);
const DEFAULT_ERRORS: i64 = 20;
const TELLING_SECONDS: f64 = 5.0;
const CREATION_SECONDS: f64 = 30.0;
const INVALID_URL: Fault = Fault::genuine(ErrorCode(2314));
const TIMED_OUT: Fault = Fault::genuine(ErrorCode(1004));

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Halt {
    Refused,
    Failed(Fault),
}

impl From<Fault> for Halt {
    fn from(fault: Fault) -> Self {
        Self::Failed(fault)
    }
}

impl From<Stop> for Halt {
    fn from(_: Stop) -> Self {
        Self::Refused
    }
}

enum Sites<D> {
    Nowhere,
    Cluster(D),
    Pair { source: D, copy: D },
}

impl<D> Sites<D> {
    fn cluster(&self) -> Result<&D, Fault> {
        match self {
            Self::Cluster(cluster) => Ok(cluster),
            _ => Err(Fault::violated("the command was given one cluster")),
        }
    }

    fn target(&self) -> Target<'_, D> {
        match self {
            Self::Cluster(cluster) => Target::Real(cluster),
            _ => Target::Rehearsal,
        }
    }
}

pub struct Assignment<O: Office> {
    office: O,
    errand: Errand,
    ranges: Vec<KeyRange>,
    sites: Sites<O::Database>,
}

struct Opening<'a, O: Office> {
    office: &'a O,
    program: &'a str,
}

impl<O: Office> Opening<'_, O> {
    fn advise(&self) {
        self.office.terminal().complain(&format!(
            "Try `{} --help' for more information.\n",
            self.program
        ));
    }

    fn open(&self, place: &Place) -> Result<O::Shelf, Fault> {
        let terminal = self.office.terminal();
        let opened = match place.url.is_empty() {
            true => {
                terminal.complain("ERROR: No backup destination was specified.\n");
                Err(FAILED)
            }
            false => self.office.open(place).inspect_err(|fault| {
                let url = String::from_utf8_lossy(&place.url);
                let reason = opening_reason(self.office, *fault);
                let (what, detail) = (reason.what, reason.detail);
                terminal.complain(&format!("ERROR: '{what}' on URL '{url}'{detail}\n"));
            }),
        };
        opened.inspect_err(|_| self.advise())
    }
}

struct Reason {
    what: String,
    detail: String,
}

fn opening_reason(office: &impl Office, fault: Fault) -> Reason {
    let detail = Some(office.opening_error())
        .filter(|detail| fault.code == INVALID_URL.code && !detail.is_empty())
        .map(|detail| format!(": {detail}"));
    Reason {
        what: office.terminal().reason(fault),
        detail: detail.unwrap_or_default(),
    }
}

impl<O: Office> Assignment<O> {
    pub fn prepare(office: O, errand: Errand) -> Result<Self, Halt> {
        let ranges = errand.settings.ranges(errand.program, office.terminal())?;
        let sites = Self::sites(&office, &errand)?;
        let assignment = Self {
            office,
            errand,
            ranges,
            sites,
        };
        assignment.check()?;
        Ok(assignment)
    }

    fn sites(office: &O, errand: &Errand) -> Result<Sites<O::Database>, Halt> {
        let terminal = office.terminal();
        let settings = &errand.settings;
        let joined = |choice| {
            let path = settings.text(choice).unwrap_or_default();
            office.join(path).map_err(|reason| {
                terminal.complain(&reason);
                Halt::Refused
            })
        };
        let refused = |line: &str| {
            terminal.complain(line);
            Err(Halt::Refused)
        };
        match Reach::from(errand) {
            Reach::Nothing => Ok(Sites::Nowhere),
            Reach::Unrehearsable => refused("Restore dry run only works for 'start' command\n"),
            Reach::Traces => {
                office.trace();
                Ok(Sites::Nowhere)
            }
            Reach::Cluster(tracing) => {
                if tracing == Tracing::Started {
                    office.trace();
                }
                joined(Choice::ClusterFile).map(Sites::Cluster)
            }
            Reach::Destination => match settings.given(Choice::RestoreDestination) {
                None => refused("Restore destination cluster file must be specified explicitly.\n"),
                Some(path) if !office.has_file(path) => refused(&format!(
                    "Restore destination cluster file '{path}' does not exist.\n"
                )),
                Some(path) => office.connect(path).map(Sites::Cluster).or_else(|fault| {
                    let reason = terminal.reason(fault);
                    refused(&format!(
                        "Restore destination cluster file '{path}' invalid: {reason}\n"
                    ))
                }),
            },
            Reach::Pair => {
                let copy = joined(Choice::ClusterFile)?;
                let is_needed = !settings.has(Choice::DestinationOnly)
                    || errand.action != Action::Replica(ReplicaAction::Abort);
                match settings.given(Choice::SourceCluster) {
                    None if is_needed => refused("ERROR: source cluster file is required\n"),
                    _ => joined(Choice::SourceCluster).map(|source| Sites::Pair { source, copy }),
                }
            }
        }
    }

    fn check(&self) -> Result<(), Halt> {
        let terminal = self.office.terminal();
        let word = &self.errand.word;
        let unsupported = |kind: &str| {
            terminal.complain(&format!("ERROR: Unsupported {kind} action {word}\n"));
            self.opening().advise();
            Err(Halt::Refused)
        };
        let unfinished = |name: &str| {
            terminal.say(&format!(
                "[TODO][ERROR] FastRestore does not support RESTORE_{name} yet!\n"
            ));
            Err(Halt::Failed(UNRESTORED))
        };
        match (self.errand.program, self.errand.action) {
            (Program::Backup, Action::None) => unsupported("backup"),
            (Program::Replica, Action::None) => unsupported("DR"),
            (_, Action::None) => Err(Halt::Failed(UNRESTORED)),
            (_, Action::Backup(BackupAction::Start)) => {
                self.opening().open(&self.container())?;
                Ok(())
            }
            (_, Action::Backup(BackupAction::Dump)) => {
                let place = self.unlocked_place(Choice::Container);
                self.opening().open(&place)?;
                Ok(())
            }
            (_, Action::RestoreInParallel(RestoreAction::Wait)) => unfinished("WAIT"),
            (_, Action::RestoreInParallel(RestoreAction::Abort)) => unfinished("ABORT"),
            (_, Action::RestoreInParallel(RestoreAction::Status)) => unfinished("STATUS"),
            _ => Ok(()),
        }
    }

    pub async fn run(&self) -> Result<(), Fault> {
        match (self.errand.action, &self.sites) {
            (Action::RunBackupAgent, sites) => run_backups(&self.office, sites.cluster()?).await,
            (Action::Backup(action), _) => self.back_up(action).await,
            (Action::Restore(action), _) => self.restore(action).await,
            (Action::RestoreInParallel(_), sites) => self.restore_in_parallel(sites.target()).await,
            (Action::RunReplicaAgent, Sites::Pair { source, copy }) => {
                run_replicas(&self.office, source, copy).await
            }
            (Action::Replica(action), Sites::Pair { source, copy }) => {
                self.replicate(action, source, copy).await
            }
            _ => Err(Fault::violated("a prepared command can run")),
        }
    }

    fn has(&self, choice: Choice) -> bool {
        self.errand.settings.has(choice)
    }

    fn choose<T>(&self, choice: Choice, chosen: T, otherwise: T) -> T {
        match self.has(choice) {
            true => chosen,
            false => otherwise,
        }
    }

    fn text(&self, choice: Choice) -> &str {
        self.errand.settings.text(choice).unwrap_or_default()
    }

    fn number(&self, choice: Choice, otherwise: i64) -> i64 {
        self.errand.settings.number(choice).unwrap_or(otherwise)
    }

    fn version(&self, choice: Choice, otherwise: Version) -> Version {
        Version(self.number(choice, otherwise.0))
    }

    fn tag(&self) -> &str {
        self.errand
            .settings
            .text(Choice::Tag)
            .unwrap_or(DEFAULT_TAG)
    }

    fn tag_key(&self) -> Bytes {
        Bytes::copy_from_slice(self.tag().as_bytes())
    }

    fn opening(&self) -> Opening<'_, O> {
        self.opening_as(&self.errand.name)
    }

    fn opening_as<'a>(&'a self, program: &'a str) -> Opening<'a, O> {
        Opening {
            office: &self.office,
            program,
        }
    }

    fn told<T>(&self, outcome: Result<T, Fault>) -> Result<T, Fault> {
        outcome.map_err(|fault| Command::Other.refuse(self.office.terminal(), "", fault))
    }

    fn unlocked_place(&self, url: Choice) -> Place {
        let settings = &self.errand.settings;
        let proxy = settings.proxy.as_ref();
        Place {
            url: Bytes::copy_from_slice(self.text(url).as_bytes()),
            proxy: proxy.map(|proxy| Bytes::copy_from_slice(proxy.text().as_bytes())),
            key_file: None,
        }
    }

    fn place(&self, url: Choice) -> Place {
        let key_file = self.errand.settings.text(Choice::EncryptionKeyFile);
        Place {
            key_file: key_file.map(|path| Bytes::copy_from_slice(path.as_bytes())),
            ..self.unlocked_place(url)
        }
    }

    fn container(&self) -> Place {
        self.place(Choice::Container)
    }

    async fn version_on(&self, date: &str, database: &O::Database) -> Result<Version, Fault> {
        let terminal = self.office.terminal();
        let time = LocalTime::parse(date).ok_or_else(|| {
            let format = self.office.time_format();
            terminal.complain(&format!(
                "ERROR: Incorrect date/time or format.  Format is {format}.\n"
            ));
            UNDATED
        })?;
        let speed = self.office.knobs().versions_per_second;
        let found = version_at(database, time.0, speed).await;
        found.inspect_err(|fault| {
            if fault.code == UNDATED.code {
                terminal.complain("ERROR: Unable to calculate a version for given date/time.\n");
            }
        })
    }

    async fn back_up(&self, action: BackupAction) -> Result<(), Fault> {
        match action {
            BackupAction::Expire => self.expire().await,
            BackupAction::Delete => self.told(self.delete().await),
            BackupAction::Describe => self.describe().await,
            BackupAction::List => self.list().await,
            BackupAction::Query => self.query().await,
            BackupAction::Dump => {
                let place = self.unlocked_place(Choice::Container);
                let counter = Counter {
                    shelf: &self.opening().open(&place)?,
                    console: self.office.terminal(),
                };
                let begin = self.version(Choice::DumpBegin, Version(0));
                let end = self.version(Choice::DumpEnd, Version(i64::MAX));
                counter.dump(begin, end).await
            }
            action => self.operate(action, self.sites.cluster()?).await,
        }
    }

    async fn operate(&self, action: BackupAction, database: &O::Database) -> Result<(), Fault> {
        let shop = self.office.files();
        let desk = Desk {
            shop: &shop,
            database,
            console: self.office.terminal(),
            tag: self.tag(),
        };
        let patience = self.choose(Choice::Wait, Patience::UntilDone, Patience::UntilSubmitted);
        match action {
            BackupAction::Start => {
                let rehearsal = self.choose(Choice::DryRun, Rehearsal::Dry, Rehearsal::Real);
                desk.submit(&self.submission(), patience, rehearsal).await
            }
            BackupAction::Modify => self.modify(database).await,
            BackupAction::Status => {
                let form = self.choose(Choice::Json, Form::Document, Form::Text(Errors::Shown));
                desk.show_status(form).await
            }
            BackupAction::Abort => desk.abort().await,
            BackupAction::Cleanup => {
                let terminal = self.office.terminal();
                let cleaning = Cleaning {
                    host: self.office.host(),
                    database,
                    knobs: self.office.knobs().cleaning,
                    intent: self.choose(Choice::DeleteData, Intent::Erase, Intent::Inspect),
                    tell: &|line| terminal.say(line),
                };
                self.told(cleaning.run().await)
            }
            BackupAction::Wait => {
                let awaited =
                    self.choose(Choice::KeepRunning, Awaited::Restorable, Awaited::Stopped);
                desk.wait(awaited).await
            }
            BackupAction::Discontinue => desk.discontinue(patience).await,
            BackupAction::Pause => desk.change_agency(Agency::Paused).await,
            BackupAction::Resume => desk.change_agency(Agency::Resumed).await,
            BackupAction::Tags => list_tags(database, self.office.terminal()).await,
            BackupAction::Expire
            | BackupAction::Delete
            | BackupAction::Describe
            | BackupAction::List
            | BackupAction::Query
            | BackupAction::Dump => Err(Fault::violated("container commands need no cluster")),
        }
    }

    fn submission(&self) -> Submission {
        Submission {
            tag: self.tag_key(),
            place: self.unlocked_place(Choice::Container),
            first_interval_seconds: self.number(Choice::FirstInterval, 0),
            interval_seconds: self.number(Choice::Interval, self.office.knobs().interval_seconds),
            ranges: self.ranges.clone(),
            course: self.choose(Choice::KeepRunning, Course::Continuous, Course::UntilDone),
            logs: self.choose(
                Choice::PartitionedLogs,
                LogSource::Workers,
                LogSource::Agents,
            ),
            scope: self.choose(Choice::Incremental, Scope::LogsOnly, Scope::Complete),
            secrecy: match self.number(Choice::EncryptFiles, 1) {
                0 => Secrecy::Plain,
                _ => Secrecy::Encrypted,
            },
        }
    }

    async fn modify(&self, database: &O::Database) -> Result<(), Fault> {
        let settings = &self.errand.settings;
        let place = settings
            .text(Choice::Container)
            .map(|_| self.unlocked_place(Choice::Container));
        let container = match place {
            None => None,
            Some(place) => {
                let shelf = self.opening_as(Program::Backup.name()).open(&place)?;
                self.create(&shelf, &place).await?;
                let described = self.office.files().depot.open(&place)?.description();
                Some(Packed::try_from(&described)?)
            }
        };
        let modification = Modification {
            database,
            console: self.office.terminal(),
            tag: self.tag(),
            changes: Changes {
                expected_job: settings.text(Choice::ExpectedJob).map(String::from),
                container,
                interval_seconds: settings.number(Choice::Interval),
                active_interval_seconds: settings.number(Choice::ActiveInterval),
            },
            versions_per_second: self.office.knobs().versions_per_second,
        };
        modification.run().await
    }

    async fn create(&self, shelf: &O::Shelf, place: &Place) -> Result<(), Fault> {
        let host = self.office.host();
        let patience = host.pause(CREATION_SECONDS, Priority::DEFAULT_DELAY);
        let created = match select(self.office.create(shelf), patience).await {
            Either::Left((created, _)) => created,
            Either::Right((waited, _)) => waited.and(Err(TIMED_OUT)),
        };
        created.map_err(|fault| match fault {
            Fault::CANCELLED => fault,
            fault => {
                let terminal = self.office.terminal();
                let url = String::from_utf8_lossy(&place.url);
                let reason = terminal.reason(fault);
                terminal.complain(&format!(
                    "ERROR: Could not create backup container at '{url}': {reason}\n"
                ));
                FAILED
            }
        })
    }

    async fn limit(&self, date: Choice, version: Choice, unset: Version) -> Result<Version, Fault> {
        match self.errand.settings.given(date) {
            Some(date) => self.version_on(date, self.sites.cluster()?).await,
            None => Ok(self.version(version, unset)),
        }
    }

    async fn expire(&self) -> Result<(), Fault> {
        let end = self
            .limit(Choice::ExpireBeforeTime, Choice::ExpireBeforeVersion, NONE)
            .await?;
        let restorable_from = self
            .limit(
                Choice::RestorableAfterTime,
                Choice::RestorableAfterVersion,
                Version(i64::MAX),
            )
            .await?;
        let opening = self.opening();
        if end == NONE {
            let terminal = self.office.terminal();
            terminal.complain("ERROR: No version or date/time is specified.\n");
            opening.advise();
            Err(FAILED)?;
        }
        let counter = Counter {
            shelf: &self.told(opening.open(&self.container()))?,
            console: self.office.terminal(),
        };
        let expiry = Expiry {
            end,
            restorable_from,
            insistence: self.choose(Choice::Force, Insistence::Forced, Insistence::Careful),
        };
        let speed = self.office.knobs().versions_per_second;
        counter.expire(expiry, speed).await
    }

    async fn delete(&self) -> Result<(), Fault> {
        let place = self.unlocked_place(Choice::Container);
        let shelf = self.opening().open(&place)?;
        let (terminal, host) = (self.office.terminal(), self.office.host());
        let deleted = Rc::new(Cell::new(0));
        let mut deleting = self.office.delete(&shelf, deleted.clone());
        let url = String::from_utf8_lossy(&place.url);
        terminal.say(&format!("Deleting {url}...\n"));
        let mut told = None;
        let mut finished = None;
        while finished.is_none() {
            let pause = host.pause(TELLING_SECONDS, Priority::DEFAULT_DELAY);
            finished = match select(&mut deleting, pause).await {
                Either::Left((outcome, _)) => Some(outcome),
                Either::Right((waited, _)) => {
                    waited?;
                    let count = deleted.get();
                    if told.replace(count) != Some(count) {
                        terminal.say(&format!("\r{count}..."));
                    }
                    None
                }
            };
        }
        finished.transpose()?;
        let count = deleted.get();
        terminal.say(&format!(
            "\r{count} objects deleted\nThe entire container has been deleted.\n"
        ));
        Ok(())
    }

    async fn describe(&self) -> Result<(), Fault> {
        let counter = Counter {
            shelf: &self.told(self.opening().open(&self.container()))?,
            console: self.office.terminal(),
        };
        let depth = self.choose(Choice::Deep, Depth::Deep, Depth::Surface);
        let form = self.choose(
            Choice::Json,
            DescriptionForm::Document,
            DescriptionForm::Text,
        );
        let database = match &self.sites {
            Sites::Cluster(cluster) => Some(cluster),
            _ => None,
        };
        let calendar = self.office.calendar();
        counter.describe(depth, database, &calendar, form).await
    }

    async fn list(&self) -> Result<(), Fault> {
        let terminal = self.office.terminal();
        let place = self.unlocked_place(Choice::BaseUrl);
        let containers = self.office.containers(&place).await;
        let containers = containers.inspect_err(|fault| {
            let reason = opening_reason(&self.office, *fault);
            terminal.complain(&format!("ERROR: {}{}\n", reason.what, reason.detail));
        })?;
        containers
            .iter()
            .for_each(|container| terminal.say(&format!("{container}\n")));
        Ok(())
    }

    async fn query(&self) -> Result<(), Fault> {
        let place = self.unlocked_place(Choice::Container);
        let filter = &self.errand.settings.filter;
        let (operation, destination) = (self.office.unique_id(), self.text(Choice::Container));
        let (time, origin) = (
            self.text(Choice::RestoreTime),
            self.text(Choice::RestoreOrigin),
        );
        let restore = self.version(Choice::RestoreVersion, NONE);
        let snapshot = self.version(Choice::SnapshotVersion, NONE);
        let mut result = Object::default()
            .with("key_ranges_filter", stretches(filter))
            .with("destination_container", destination);
        self.office.host().report(
            unsigned(Severity::Info, c"BackupQueryStart")
                .detail(c"OperationId", operation)
                .detail(c"DestinationContainer", destination.to_string())
                .detail(c"KeyRangesFilter", stretches(filter))
                .detail(c"SpecifiedRestoreVersion", restore.0)
                .detail(c"SpecifiedSnapshotVersion", snapshot.0)
                .detail(c"RestoreTimestamp", time.to_string())
                .detail(c"BackupClusterFile", origin.to_string()),
        );
        let refusal = Refusal {
            host: self.office.host(),
            console: self.office.terminal(),
            operation,
        };
        match self.resolved(restore).await? {
            Resolved::Refused(reason) => {
                refusal.tell(result, &reason);
                Ok(())
            }
            Resolved::Version(restore) => {
                if !time.is_empty() {
                    result.put("restore_timestamp", time);
                    result.put("restore_timestamp_resolved_version", restore.0);
                }
                match self.opening().open(&place) {
                    Err(fault) => refusal.tell(result, &self.office.terminal().reason(fault)),
                    Ok(shelf) => {
                        let query = Query {
                            shelf: &shelf,
                            console: self.office.terminal(),
                            operation,
                            destination,
                            ranges: filter,
                            restore: Moment::from(restore),
                            snapshot: Moment::from(snapshot),
                            detail: self.choose(Choice::Quiet, Detail::Totals, Detail::Files),
                        };
                        query.run(result).await;
                    }
                }
                Ok(())
            }
        }
    }

    async fn resolved(&self, version: Version) -> Result<Resolved, Fault> {
        let origin = self.text(Choice::RestoreOrigin);
        match self.errand.settings.given(Choice::RestoreTime) {
            None => Ok(Resolved::Version(version)),
            Some(time) if origin.is_empty() => Ok(Resolved::Refused(format!(
                "an original cluster file must be given in order to resolve restore target \
                 timestamp '{time}'"
            ))),
            Some(_) if !self.office.has_file(origin) => Ok(Resolved::Refused(format!(
                "The specified original source database cluster file '{origin}' does not exist\n"
            ))),
            Some(time) => {
                let origin = self.office.connect(origin)?;
                let version = self.version_on(time, &origin).await?;
                Ok(Resolved::Version(version))
            }
        }
    }

    async fn restore(&self, action: RestoreAction) -> Result<(), Fault> {
        let terminal = self.office.terminal();
        let (shop, tag) = (self.office.files(), self.tag_key());
        match action {
            RestoreAction::Start => self.start_restore().await,
            RestoreAction::Wait => {
                let database = self.sites.cluster()?;
                let waited = wait_for_restore(&shop, database, &tag, Reporting::Spoken);
                waited.await.map(drop)
            }
            RestoreAction::Abort => {
                let state = abort_restore_for_good(self.sites.cluster()?, &tag).await?;
                let (tag, state) = (self.tag(), state.text());
                terminal.say(&format!("RESTORE_ABORT Tag: {tag}  State: {state}\n"));
                Ok(())
            }
            RestoreAction::Status => {
                let tag = Bytes::copy_from_slice(self.text(Choice::Tag).as_bytes());
                let status = transact(self.sites.cluster()?, async |transaction| {
                    describe_restores(&shop, transaction, &tag).await
                });
                terminal.say(&(status.await? + "\n"));
                Ok(())
            }
        }
    }

    async fn start_restore(&self) -> Result<(), Fault> {
        let terminal = self.office.terminal();
        let refused = |line: &str| {
            terminal.complain(line);
            Err(UNRESTORED)
        };
        let origin = self.text(Choice::RestoreOrigin);
        let version = self.version(Choice::RestoreVersion, NONE);
        let calendar = match self.errand.settings.given(Choice::RestoreTime) {
            None => Ok(None),
            Some(_) if version != NONE => {
                refused("Restore target version and target timestamp cannot both be specified\n")
            }
            Some(time) if origin.is_empty() => refused(&format!(
                "An original cluster file must be given in order to resolve restore target \
                 timestamp '{time}'\n"
            )),
            Some(_) if !self.office.has_file(origin) => refused(&format!(
                "Original source database cluster file '{origin}' does not exist.\n"
            )),
            Some(time) => {
                let database = self.office.connect(origin)?;
                let version = self.version_on(time, &database).await?;
                let resolved = version.0;
                terminal.say(&format!(
                    "Timestamp '{time}' resolves to version {resolved}\n"
                ));
                Ok(Some(Dated { database, version }))
            }
        }?;
        let place = self.place(Choice::RestoreContainer);
        self.told(self.opening_as(Program::Restore.name()).open(&place))?;
        let begin = self.version(Choice::BeginVersion, NONE);
        let submission = RestoreSubmission {
            job: self.office.unique_id(),
            tag: self.tag_key(),
            place,
            ranges: self.ranges.clone(),
            version: calendar.as_ref().map_or(version, |dated| dated.version),
            begin: NONE,
            moving: Moving {
                removed: self.prefix(Choice::RemovedPrefix),
                added: self.prefix(Choice::AddedPrefix),
            },
            contents: self.choose(
                Choice::Incremental,
                Contents::LogsOnly,
                Contents::Everything,
            ),
            snapshots: self.choose(
                Choice::InconsistentSnapshot,
                Snapshots::Inconsistent,
                Snapshots::Consistent,
            ),
            before: Before::Lock,
            after: After::Unlock,
        };
        let request = RestoreRequest {
            submission,
            begins: vec![begin; self.ranges.len()],
            patience: self.restore_patience(),
            reporting: self.reporting(),
            calendar: calendar.map(|dated| dated.database),
        };
        let shop = self.office.files();
        let desk = RestoreDesk {
            shop: &shop,
            console: terminal,
        };
        desk.restore(request, self.sites.target()).await
    }

    async fn restore_in_parallel(&self, target: Target<'_, O::Database>) -> Result<(), Fault> {
        let everything = KeyRange::until_key(Bytes::from_static(NORMAL_END));
        let ranges = match self.ranges.is_empty() {
            true => vec![everything],
            false => self.ranges.clone(),
        };
        let request = ParallelRestore {
            job: self.office.unique_id(),
            tag: self.tag_key(),
            ranges,
            place: self.unlocked_place(Choice::RestoreContainer),
            version: self.version(Choice::RestoreVersion, NONE),
            before: Before::Lock,
            moving: Moving {
                removed: Bytes::new(),
                added: Bytes::new(),
            },
        };
        let shop = self.office.files();
        let desk = RestoreDesk {
            shop: &shop,
            console: self.office.terminal(),
        };
        desk.restore_in_parallel(request, self.restore_patience(), self.reporting(), target)
            .await
    }

    fn prefix(&self, choice: Choice) -> Bytes {
        let prefixes = &self.errand.settings.prefixes;
        prefixes.get(&choice).cloned().unwrap_or_default()
    }

    fn restore_patience(&self) -> RestorePatience {
        self.choose(
            Choice::Wait,
            RestorePatience::UntilDone,
            RestorePatience::UntilSubmitted,
        )
    }

    fn reporting(&self) -> Reporting {
        self.choose(Choice::Quiet, Reporting::Silent, Reporting::Spoken)
    }

    async fn replicate(
        &self,
        action: ReplicaAction,
        source: &O::Database,
        copy: &O::Database,
    ) -> Result<(), Fault> {
        let shop = self.office.mirror(source);
        let desk = ReplicaDesk {
            shop: &shop,
            copy,
            console: self.office.terminal(),
            tag: self.tag(),
        };
        match action {
            ReplicaAction::Start => desk.submit(&self.ranges).await,
            ReplicaAction::Status => {
                let errors = self.number(Choice::ErrorLimit, DEFAULT_ERRORS);
                desk.show_status(errors.max(0) as usize).await
            }
            ReplicaAction::Switch => {
                let scrutiny = self.choose(Choice::Force, Scrutiny::Trust, Scrutiny::CompareSites);
                let reversed = self.office.mirror(copy);
                desk.switch_over(&reversed, &self.ranges, scrutiny).await
            }
            ReplicaAction::Abort => {
                let patience = self.choose(
                    Choice::StopSourceLogs,
                    ReplicaPatience::Endless,
                    ReplicaPatience::Limited,
                );
                let partners =
                    self.choose(Choice::DestinationOnly, Partners::CopyOnly, Partners::Both);
                desk.abort(patience, partners).await
            }
            ReplicaAction::Pause => desk.change_agency(Agency::Paused).await,
            ReplicaAction::Resume => desk.change_agency(Agency::Resumed).await,
        }
    }
}

struct Dated<D> {
    database: D,
    version: Version,
}

enum Resolved {
    Version(Version),
    Refused(String),
}
