use std::cell::{Cell, RefCell};

use bytes::Bytes;
use crustacean_backup::{
    database::{Database, Dialect, Privilege, Row, Transaction, persevere},
    wire::Reader,
};
use crustacean_core::key::KeyRange;
use crustacean_management::{
    maintenance::{DISTRIBUTION_MODE, HEALTHY_ZONE, Maintenance, REBALANCE_IGNORED},
    replication::{replicas, replicas_key},
};
use crustacean_runtime::{eventual::Eventual, fault::Fault, last_first::LastFirst};
use crustacean_status::settings::{Clock, Redundancy, Replicas};
use futures::{
    TryFutureExt,
    future::{try_join, try_join_all, try_join3},
};

use crate::{
    notebook::Notebook,
    patience::{Arrival, before, deadline},
};

const CONFIGURATION: &[u8] = b"\xff/conf/";
const PATIENCE: f64 = 5.0;
const STOPPED: i32 = 0;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Demand {
    pub redundancy: Redundancy,
    pub datacenters: Vec<Bytes>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Replication {
    Lacking,
    Full,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Distribution {
    Running,
    Stopped,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Exempt {
    pub zone: Bytes,
    pub seconds: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Posture {
    pub replication: Replication,
    pub exempt: Option<Exempt>,
    pub unbalanced: Option<Bytes>,
    pub distribution: Distribution,
}

pub trait Blueprint {
    fn adopt(&self, rows: &[Row]) -> Demand;
    fn adopt_nothing(&self) -> Demand;
    fn conclude(&self, posture: Posture);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Scale {
    pub rows: usize,
    pub versions_per_second: i64,
}

#[derive(Clone, Copy)]
enum Progress {
    Unread,
    Adopted,
}

#[derive(Default)]
struct Reads {
    distribution: Option<Eventual<Option<Bytes>>>,
    unbalanced: Option<Eventual<Option<Bytes>>>,
    zone: Option<Eventual<Option<Bytes>>>,
    replicas: LastFirst<Eventual<Option<Bytes>>>,
}

struct Stored {
    replicas: Vec<Option<Bytes>>,
    zone: Option<Bytes>,
    unbalanced: Option<Bytes>,
    distribution: Option<Bytes>,
}

impl Reads {
    fn begin(transaction: &impl Transaction, datacenters: &[Bytes]) -> Self {
        let read = |key: &[u8]| Eventual::launch(transaction.get(key));
        let replicas = datacenters
            .iter()
            .map(|datacenter| read(&replicas_key(datacenter)))
            .collect();
        let zone = read(HEALTHY_ZONE);
        let unbalanced = read(REBALANCE_IGNORED);
        let distribution = read(DISTRIBUTION_MODE);
        Self {
            distribution: Some(distribution),
            unbalanced: Some(unbalanced),
            zone: Some(zone),
            replicas,
        }
    }

    fn finish(&self) -> impl Future<Output = Result<Stored, Fault>> + use<> {
        let read = |read: &Option<Eventual<Option<Bytes>>>| {
            let read = read.clone().expect("a started read is kept");
            read.into_future()
        };
        let replicas = self.replicas.iter().cloned().map(IntoFuture::into_future);
        let settings = try_join3(
            read(&self.zone),
            read(&self.unbalanced),
            read(&self.distribution),
        );
        try_join(try_join_all(replicas), settings).map_ok(
            |(replicas, (zone, unbalanced, distribution))| Stored {
                replicas,
                zone,
                unbalanced,
                distribution,
            },
        )
    }
}

async fn exempt(
    transaction: &impl Transaction,
    stored: &[u8],
    versions_per_second: i64,
) -> Result<Option<Exempt>, Fault> {
    let Maintenance { zone, until } = Maintenance::decode(stored)?;
    let seconds = match Maintenance::covers_every_failure_of(&zone) {
        true => Some(0),
        false => {
            let clock = Clock {
                version: transaction.read_version().await?.0,
                per_second: versions_per_second,
            };
            clock.seconds_left(until.0)
        }
    };
    Ok(seconds.map(|seconds| Exempt { zone, seconds }))
}

fn replication(redundancy: Redundancy, stored: &[Option<Bytes>]) -> Result<Replication, Fault> {
    let regions: Vec<_> = stored
        .iter()
        .map(|stored| {
            let copies = stored.as_deref().map(replicas).transpose()?;
            Ok(Replicas::from(copies))
        })
        .collect::<Result<_, Fault>>()?;
    Ok(match redundancy.is_met_by(&regions) {
        true => Replication::Full,
        false => Replication::Lacking,
    })
}

fn distribution(stored: Option<&[u8]>) -> Result<Distribution, Fault> {
    let mode = stored.map(|stored| Reader::new(stored).i32()).transpose()?;
    Ok(match mode {
        Some(STOPPED) => Distribution::Stopped,
        Some(_) | None => Distribution::Running,
    })
}

impl Posture {
    async fn read(
        transaction: &impl Transaction,
        stored: Stored,
        redundancy: Redundancy,
        versions_per_second: i64,
    ) -> Result<Self, Fault> {
        let replication = replication(redundancy, &stored.replicas)?;
        let exempt = match &stored.zone {
            Some(stored) => exempt(transaction, stored, versions_per_second).await?,
            None => None,
        };
        Ok(Self {
            replication,
            exempt,
            distribution: distribution(stored.distribution.as_deref())?,
            unbalanced: stored.unbalanced,
        })
    }
}

struct Loader<'a, N, B> {
    notebook: &'a N,
    blueprint: &'a B,
    scale: Scale,
    progress: Cell<Progress>,
    reads: RefCell<Reads>,
    deadline: Eventual<()>,
}

impl<N: Notebook, B: Blueprint> Loader<'_, N, B> {
    async fn load(&self, transaction: &impl Transaction) -> Result<(), Fault> {
        let configuration = KeyRange::starting_with(Bytes::from_static(CONFIGURATION));
        let rows = transaction.scan(&configuration, self.scale.rows);
        match before(&self.deadline, rows).await? {
            Arrival::Late => self.note_late(),
            Arrival::Timely(rows) => {
                let demand = self.adopt(&rows.every());
                self.progress.set(Progress::Adopted);
                self.review(transaction, &demand).await?;
            }
        }
        Ok(())
    }

    fn adopt(&self, rows: &[Row]) -> Demand {
        match rows.len() == self.scale.rows {
            true => {
                self.notebook
                    .lacks("Too many configuration parameters set.");
                self.blueprint.adopt_nothing()
            }
            false => self.blueprint.adopt(rows),
        }
    }

    async fn review(&self, transaction: &impl Transaction, demand: &Demand) -> Result<(), Fault> {
        self.reads.borrow_mut().replicas.clear();
        let started = Reads::begin(transaction, &demand.datacenters);
        let finished = started.finish();
        self.reads.replace(started);
        match before(&self.deadline, finished).await? {
            Arrival::Late => self.note_late(),
            Arrival::Timely(stored) => {
                let speed = self.scale.versions_per_second;
                let posture = Posture::read(transaction, stored, demand.redundancy, speed).await?;
                self.blueprint.conclude(posture);
            }
        }
        Ok(())
    }

    fn note_late(&self) {
        match self.progress.get() {
            Progress::Unread => self.notebook.note(
                "unreadable_configuration",
                "Unable to read database configuration.",
            ),
            Progress::Adopted => self.notebook.note(
                "full_replication_timeout",
                "Unable to read datacenter replicas.",
            ),
        }
    }
}

pub async fn load(
    notebook: &impl Notebook,
    database: impl Database,
    blueprint: &impl Blueprint,
    scale: Scale,
) -> Result<(), Fault> {
    let transaction = database.begin(Dialect::Native);
    let loader = Loader {
        notebook,
        blueprint,
        scale,
        progress: Cell::new(Progress::Unread),
        reads: RefCell::default(),
        deadline: deadline(notebook, PATIENCE),
    };
    let privileges = [Privilege::FirstInLine, Privilege::RiskyReads];
    persevere(&transaction, &privileges, async |transaction| {
        loader.load(transaction).await
    })
    .await
}
