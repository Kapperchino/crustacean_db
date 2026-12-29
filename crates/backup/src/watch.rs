use std::{collections::BTreeMap, ffi::CString, rc::Rc};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
    last_first::gathered,
    priority::Priority,
};
use futures::{
    FutureExt,
    future::{Either, select, try_join},
};

use crate::{
    actor::{Actor, Announced},
    config::{Config, packed_number, unpacked_number, unpacked_version},
    database::{Database, Dialect, Privilege, Transaction, persevere},
    keys::{self, Jobs},
    progress::{Findings, Publicity},
    services::{Cluster, Recovery},
    slot::Slot,
    state::{Pausing, State},
    uid::Uid,
};

pub const WORKER_REMOVED: Fault = Fault::genuine(ErrorCode(1202));
const PAUSED: &[u8] = b"1";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Presence {
    Present,
    Absent,
}

impl Presence {
    pub fn opposite(self) -> Self {
        match self {
            Self::Present => Self::Absent,
            Self::Absent => Self::Present,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Until {
    Known,
    Becomes(Presence),
}

impl Until {
    fn accepts(self, presence: Presence) -> bool {
        match self {
            Self::Known => true,
            Self::Becomes(awaited) => awaited == presence,
        }
    }
}

enum Glimpse {
    Settled(Announced<Presence>),
    Outdated,
}

pub fn observe<C: Cluster>(state: &Rc<State<C>>, until: Until) -> Actor<Presence> {
    let host = state.cluster.host().clone();
    Actor::launch_announced(host, observation(state.clone(), until))
}

async fn observation<C: Cluster>(
    state: Rc<State<C>>,
    until: Until,
) -> Result<Announced<Presence>, Fault> {
    state
        .cluster
        .database()
        .discard_unbound(Dialect::ReadsItsWrites);
    let changed = Slot::default();
    let mut glimpse = Glimpse::Outdated;
    while let Glimpse::Outdated = glimpse {
        glimpse = persevere(
            &state
                .cluster
                .database()
                .begin_untraced(Dialect::ReadsItsWrites),
            &[Privilege::SystemKeys, Privilege::LockAware],
            async |transaction| look(&state, transaction, &changed, until).await,
        )
        .await?;
    }
    match glimpse {
        Glimpse::Settled(presence) => Ok(presence),
        Glimpse::Outdated => Err(Fault::violated("a settled watch has a presence")),
    }
}

async fn look<C: Cluster>(
    state: &State<C>,
    transaction: &impl Transaction,
    changed: &Slot<()>,
    until: Until,
) -> Result<Glimpse, Fault> {
    let value = transaction.get(keys::STARTED).await?;
    let presence = learn(state, value.as_ref())?;
    match until.accepts(presence.value) {
        true => Ok(Glimpse::Settled(presence)),
        false => {
            presence
                .event
                .into_iter()
                .for_each(|event| state.report(event));
            let changed = changed.fill(transaction.watch(keys::STARTED));
            transaction.commit().await?;
            changed.await?;
            Ok(Glimpse::Outdated)
        }
    }
}

fn numbered(name: &str, number: i32) -> CString {
    CString::new(format!("{name}{number}")).expect("a number holds no zero byte")
}

fn learn<C: Cluster>(
    state: &State<C>,
    value: Option<&Bytes>,
) -> Result<Announced<Presence>, Fault> {
    let active = value.map(Jobs::try_from).transpose()?;
    let presence = match &active {
        None => {
            state.report(Event::info(c"BackupWorkerEmptyStartKey"));
            Announced {
                value: Presence::Absent,
                event: None,
            }
        }
        Some(Jobs(jobs)) => Announced {
            value: Presence::Present,
            event: Some(jobs.iter().zip(1..).fold(
                Event::info(c"BackupWorkerGotStartKey"),
                |event, (job, number)| {
                    event
                        .detail(numbered("BackupID", number), job.id)
                        .detail(numbered("Version", number), job.version.0)
                },
            )),
        },
    };
    let active = active.unwrap_or_default();
    state.demand.set(state.demand_for(&active));
    state.change_jobs(&active);
    Ok(presence)
}

fn displacement<C: Cluster>(state: &State<C>) -> Option<Event> {
    let recruited = state.assignment.recruited;
    match state.cluster.recovery() {
        Recovery::Reached { epoch, stage } if epoch > recruited => Some(
            Event::info(c"BackupWorkerDisplaced")
                .detail(c"RecoveryCount", recruited.0 as i64)
                .detail(c"SavedVersion", state.versions.get().saved.0)
                .detail(c"BackupWorkers", state.cluster.log_servers())
                .detail(c"DBRecoveryCount", epoch.0 as i64)
                .detail(c"RecoveryState", i64::from(stage)),
        ),
        Recovery::Starting | Recovery::Reached { .. } => None,
    }
}

pub async fn watch_for_displacement<C: Cluster>(state: Rc<State<C>>) -> Result<(), Fault> {
    let mut found = displacement(&state);
    while found.is_none() {
        state.cluster.changed().await?;
        found = displacement(&state);
    }
    found.into_iter().for_each(|event| state.report(event));
    Err(WORKER_REMOVED)
}

pub async fn watch_for_pauses<C: Cluster>(state: Rc<State<C>>) -> Result<(), Fault> {
    let transaction = state.cluster.database().begin(Dialect::ReadsItsWrites);
    let changed = Slot::default();
    loop {
        persevere(
            &transaction,
            &[
                Privilege::SystemKeys,
                Privilege::LockAware,
                Privilege::FirstInLine,
            ],
            async |transaction| {
                let value = transaction.get(keys::PAUSED).await?;
                obey(&state, value.as_ref());
                let changed = changed.fill(transaction.watch(keys::PAUSED));
                transaction.commit().await?;
                changed.await?;
                transaction.reset()?;
                Ok(())
            },
        )
        .await?;
    }
}

fn obey<C: Cluster>(state: &State<C>, value: Option<&Bytes>) {
    let pausing = match value.is_some_and(|value| value == PAUSED) {
        true => Pausing::Paused,
        false => Pausing::Running,
    };
    if state.pausing.get() != pausing {
        state.report(Event::info(match pausing {
            Pausing::Paused => c"BackupWorkerPaused",
            Pausing::Running => c"BackupWorkerResumed",
        }));
        state.pausing.set(pausing);
    }
}

type Savings = BTreeMap<Uid, Version>;

pub async fn publish_progress<C: Cluster>(state: Rc<State<C>>) -> Result<(), Fault> {
    loop {
        let next_round = state
            .cluster
            .host()
            .pause(state.knobs.logging_seconds / 2.0, Priority::DEFAULT_DELAY);
        while state.jobs.borrow().is_empty() || state.logs.get().is_none() {
            match select(state.jobs_changed.next(), state.logs.next_change()).await {
                Either::Left((outcome, _)) | Either::Right((outcome, _)) => outcome?,
            }
        }
        let findings = Findings::gather(
            state.cluster.host(),
            state.cluster.database(),
            state.knobs.row_limit as usize,
            Publicity::Silent,
        )
        .await?;
        let saved = findings.progress()?.at(state.assignment.recruited);
        let slowest = saved.values().min().copied();
        let is_complete = saved.len() == state.assignment.total_tags as usize;
        let savings = match slowest.filter(|_| is_complete) {
            Some(version) => savings(&state, version),
            None => Savings::new(),
        };
        wait_and_store(&state, savings, next_round).await?;
    }
}

fn savings<C: Cluster>(state: &State<C>, version: Version) -> Savings {
    match state.assignment.recruited == state.oldest_epoch.get() {
        false => Savings::new(),
        true => state
            .jobs
            .borrow()
            .keys()
            .map(|job| {
                state.report(
                    Event::info(c"BackupWorkerSavedBackupVersion")
                        .detail(c"BackupID", *job)
                        .detail(c"Version", version.0),
                );
                (*job, version)
            })
            .collect(),
    }
}

async fn wait_and_store<C: Cluster>(
    state: &Rc<State<C>>,
    savings: Savings,
    next_round: Operation<()>,
) -> Result<(), Fault> {
    match savings.is_empty() {
        true => next_round.await,
        false => try_join(next_round, Actor::launch(store(state.clone(), savings)))
            .await
            .map(|_| ()),
    }
}

async fn store<C: Cluster>(state: Rc<State<C>>, savings: Savings) -> Result<(), Fault> {
    let reads = Slot::default();
    persevere(
        &state.cluster.database().begin(Dialect::ReadsItsWrites),
        &[
            Privilege::SystemKeys,
            Privilege::LockAware,
            Privilege::FirstInLine,
        ],
        async |transaction| {
            reads.clear();
            let requested: Vec<_> = savings
                .keys()
                .map(|job| {
                    let config = Config::of(*job);
                    let previous = transaction.property(&config.saved_version());
                    let is_ready = transaction.property(&config.all_started());
                    try_join(previous, is_ready)
                })
                .collect();
            let stored = reads.fill(gathered(requested).boxed_local()).await?;
            savings
                .iter()
                .zip(stored)
                .try_for_each(|((job, version), (previous, is_ready))| {
                    let is_ready = is_ready.as_ref().map(unpacked_number).transpose()?;
                    let previous = previous.as_ref().map(unpacked_version).transpose()?;
                    match is_ready {
                        Some(1) => raise(&state, transaction, *job, previous, *version),
                        _ => Ok(()),
                    }
                })?;
            transaction.commit().await
        },
    )
    .await
}

fn raise<C: Cluster>(
    state: &State<C>,
    transaction: &impl Transaction,
    job: Uid,
    previous: Option<Version>,
    version: Version,
) -> Result<(), Fault> {
    if previous.is_some_and(|previous| previous > version) {
        state.report(
            Event::new(Severity::Warning, c"BackupWorkerVersionInverse")
                .detail(c"Prev", previous.map_or(0, |previous| previous.0))
                .detail(c"Current", version.0),
        );
    }
    let is_oldest = state.assignment.epoch == state.oldest_epoch.get();
    match is_oldest && previous.is_none_or(|previous| previous < version) {
        true => {
            state.report(
                Event::info(c"BackupWorkerSetVersion")
                    .detail(c"BackupID", job)
                    .detail(c"Version", version.0),
            );
            transaction.set(&Config::of(job).saved_version(), &packed_number(version.0))
        }
        false => Ok(()),
    }
}
