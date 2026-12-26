use std::cell::Cell;

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_encryption::json::{Json, Member};
use crustacean_runtime::{
    event::Severity,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

use crate::{
    database::{Database, Dialect, Isolation, Row, Selection, Transaction, persevere},
    file::depot::ACCESS,
    layers::merging::{Horizon, absorb, cleaned, members_of},
    trace::unsigned,
};

const LAYERS: &[u8] = b"\xff\x02/status/json/";
const STATUS: &[u8] = b"\xff\x02/backupstatus/";
const FIRST: i32 = 1;
const EVERY: i32 = 10_000;
const PATIENCE_SECONDS: f64 = 10.0;

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct Rhythm {
    pub seconds: f64,
    pub jitter: f64,
    pub polls_per_second: f64,
    pub review_seconds: f64,
}

pub trait Reports<T: Transaction> {
    fn report(&self, transaction: &T) -> Operation<Bytes>;
}

pub struct Publisher<'a, H: Host, D: Database, R: Reports<D::Transaction>> {
    pub host: &'a H,
    pub database: &'a D,
    pub reports: &'a R,
    pub layer: &'a str,
    pub id: &'a str,
    pub rhythm: Rhythm,
    pub pace: &'a Cell<f64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Finding {
    Alive,
    Mine,
    Dead,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Scope {
    First,
    Every,
}

fn find<'a>(root: &'a Json, path: &[&str]) -> Option<&'a Json> {
    path.iter().try_fold(root, |value, name| value.member(name))
}

fn root_key(layer: &str) -> Bytes {
    [STATUS, layer.as_bytes(), b"/json"].concat().into()
}

fn instance_key(layer: &str, id: &str) -> Bytes {
    [&root_key(layer), &b"/agent-"[..], id.as_bytes()]
        .concat()
        .into()
}

impl<H: Host, D: Database, R: Reports<D::Transaction>> Publisher<'_, H, D, R> {
    pub async fn run(&self) -> Result<(), Fault> {
        self.introduce().await?;
        self.round().await?;
        futures::try_join!(self.publish(), self.review()).map(|_| ())
    }

    async fn publish(&self) -> Result<(), Fault> {
        loop {
            self.round().await?;
        }
    }

    async fn round(&self) -> Result<(), Fault> {
        let written = self.write().await;
        let seconds = match written {
            Ok(()) => {
                let Rhythm {
                    seconds, jitter, ..
                } = self.rhythm;
                seconds * ((1.0 - jitter) + 2.0 * self.host.uniform() * jitter)
            }
            Err(fault) => {
                let event = unsigned(Severity::Alarm, c"UnableToWriteStatus");
                self.host.report(event.because(fault));
                PATIENCE_SECONDS
            }
        };
        self.host.pause(seconds, Priority::DEFAULT_DELAY).await
    }

    async fn introduce(&self) -> Result<(), Fault> {
        let transaction = self.database.begin(Dialect::ReadsItsWrites);
        let layer = [LAYERS, self.layer.as_bytes()].concat();
        persevere(&transaction, &ACCESS, async |transaction| {
            transaction.set(&layer, &root_key(self.layer))?;
            transaction.commit().await
        })
        .await
    }

    async fn write(&self) -> Result<(), Fault> {
        let transaction = self.database.begin(Dialect::ReadsItsWrites);
        let key = instance_key(self.layer, self.id);
        persevere(&transaction, &ACCESS, async |transaction| {
            let report = self.reports.report(transaction);
            let (report, ()) = futures::try_join!(report, self.clean(transaction))?;
            transaction.set(&key, &report)?;
            transaction.commit().await
        })
        .await
    }

    async fn clean(&self, transaction: &D::Transaction) -> Result<(), Fault> {
        let horizon = Horizon(transaction.read_version().await?.0 as u64);
        let first = self.documents(transaction, FIRST).await?;
        let findings = first
            .iter()
            .map(|row| self.inspect(transaction, row, horizon))
            .collect::<Result<Vec<_>, _>>()?;
        let scope = match findings.first() {
            Some(Finding::Mine | Finding::Dead) => Scope::Every,
            Some(Finding::Alive) | None => Scope::First,
        };
        match scope {
            Scope::First => Ok(()),
            Scope::Every => {
                let every = self.documents(transaction, EVERY).await?;
                every
                    .iter()
                    .skip(first.len())
                    .try_for_each(|row| self.inspect(transaction, row, horizon).map(|_| ()))
            }
        }
    }

    async fn documents(&self, transaction: &D::Transaction, rows: i32) -> Result<Vec<Row>, Fault> {
        let range = KeyRange::starting_with(root_key(self.layer));
        let selection = Selection {
            rows: Some(rows),
            isolation: Isolation::Snapshot,
            ..Selection::from(&range)
        };
        transaction.select(&selection).await.map(Vec::from)
    }

    fn inspect(
        &self,
        transaction: &D::Transaction,
        row: &Row,
        horizon: Horizon,
    ) -> Result<Finding, Fault> {
        let finding = self.judge(&row.value, horizon);
        match finding {
            Finding::Alive | Finding::Mine => Ok(finding),
            Finding::Dead => {
                let event = unsigned(Severity::Warning, c"RemovedDeadBackupLayerStatus");
                self.host.report(event.detail(c"Key", row.key.clone()));
                transaction.clear(&KeyRange::single(row.key.clone()))?;
                Ok(finding)
            }
        }
    }

    fn judge(&self, document: &[u8], horizon: Horizon) -> Finding {
        let members = members_of(document).unwrap_or_default();
        let root = Json::Object(cleaned(members, horizon));
        let updated = find(&root, &[self.layer, "last_updated"]);
        let mine = find(&root, &[self.layer, "instances", self.id]);
        match (updated, mine) {
            (None, _) => Finding::Dead,
            (Some(_), Some(_)) => Finding::Mine,
            (Some(_), None) => Finding::Alive,
        }
    }

    async fn review(&self) -> Result<(), Fault> {
        loop {
            match self.agents().await {
                Ok(Some(agents)) => {
                    self.pace.set(agents as f64 / self.rhythm.polls_per_second);
                }
                Ok(None) => (),
                Err(fault) => {
                    let event = unsigned(Severity::Warning, c"BackupAgentPollRateUpdateError");
                    self.host.report(event.because(fault));
                }
            }
            let seconds = self.rhythm.review_seconds;
            self.host.pause(seconds, Priority::DEFAULT_DELAY).await?;
        }
    }

    async fn agents(&self) -> Result<Option<i64>, Fault> {
        let status = Json::Object(layer_status(self.database, self.layer).await?);
        let agents = find(&status, &[self.layer, "instances_running"]);
        let agents = agents.and_then(Json::as_integer::<i64>);
        Ok(agents.filter(|agents| *agents > 0))
    }
}

pub async fn layer_status(database: &impl Database, layer: &str) -> Result<Vec<Member>, Fault> {
    let transaction = database.begin(Dialect::Native);
    let range = KeyRange::starting_with(root_key(layer));
    persevere(&transaction, &ACCESS, async |transaction| {
        let rows = transaction.select(&Selection::from(&range)).await?;
        let horizon = Horizon(transaction.read_version().await?.0 as u64);
        let mut status = Vec::new();
        for row in Vec::from(rows) {
            let members = members_of(&row.value).unwrap_or_default();
            absorb(&mut status, &members, horizon);
        }
        Ok(cleaned(status, horizon))
    })
    .await
}
