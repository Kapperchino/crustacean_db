use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_status::json::{Array, Object};

use crate::{
    database::{Attempt, Database, Dialect, Isolation, Privilege, Transaction, persevere},
    file::{
        depot::{ACCESS, Archive, Depot, Shop},
        records::{BACKUP_AGENT, BackupRecords, Mishap, RESTORE_AGENT, claim_of, claims_of},
        restoring::{records::RestoreRecords, watching::progress},
        schema::Stored,
        status::BackupState,
        timekeeping::epochs_of,
    },
    packed::Element,
    subspace::Subspace,
    task_bucket::workshop::TransactionOf,
    uid::Uid,
};

const LAST_RESTORABLE: &[u8] = b"last_restorable";
const UNKNOWN: &str = "N/A";
const MINUTE: i64 = 60;
const HOUR: i64 = 60 * MINUTE;
const DAY: i64 = 24 * HOUR;
const MOST_TAGS: usize = 1_000_000;
const MOST_ERRORS: i64 = i32::MAX as i64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Errors {
    Shown,
    Hidden,
}

fn elapsed(seconds: i64) -> String {
    let in_units = |unit: i64| seconds as f64 / unit as f64;
    match seconds {
        DAY.. => format!("{:.2} day(s)", in_units(DAY)),
        HOUR.. => format!("{:.2} hour(s)", in_units(HOUR)),
        MINUTE.. => format!("{:.2} minute(s)", in_units(MINUTE)),
        _ => format!("{seconds} second(s)"),
    }
}

fn shown(version: Option<Version>) -> String {
    version.map_or(UNKNOWN.into(), |Version(version)| version.to_string())
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Moment {
    version: Option<Version>,
    epochs: Option<i64>,
}

impl Moment {
    async fn of<D: Depot>(
        shop: &Shop<D>,
        transaction: &TransactionOf<D>,
        version: Option<Version>,
    ) -> Result<Self, Fault> {
        let epochs = match version {
            None => None,
            Some(version) => {
                let speed = shop.knobs().versions_per_second;
                epochs_of(shop.host(), transaction, version, speed).await?
            }
        };
        Ok(Self { version, epochs })
    }

    fn date<D: Depot>(&self, shop: &Shop<D>) -> String {
        self.epochs
            .map_or(UNKNOWN.into(), |epochs| shop.depot.dated(epochs))
    }

    fn text<D: Depot>(&self, shop: &Shop<D>) -> String {
        format!("{}, {}", shown(self.version), self.date(shop))
    }

    fn object<D: Depot>(&self, shop: &Shop<D>) -> Object {
        let document =
            Object::default().with_some("Version", self.version.map(|Version(version)| version));
        match (self.version, self.epochs) {
            (Some(_), Some(epochs)) => document
                .with("EpochSeconds", epochs)
                .with("Timestamp", shop.depot.dated(epochs)),
            _ => document,
        }
    }
}

struct Standing {
    records: BackupRecords,
    state: BackupState,
}

impl Standing {
    async fn of(transaction: &impl Transaction, job: Uid) -> Result<Self, Fault> {
        let records = BackupRecords::of(job);
        let state = records.state().get(transaction).await?;
        Ok(Self {
            records,
            state: state.unwrap_or(BackupState::NeverRan),
        })
    }

    async fn url<D: Depot>(
        &self,
        shop: &Shop<D>,
        transaction: &TransactionOf<D>,
    ) -> Result<String, Fault> {
        let stored = transaction.property(&self.records.container()).await?;
        let described = stored.ok_or(crate::file::schema::MISSING)?;
        let place = shop.depot.archive(&described)?.place();
        Ok(String::from_utf8_lossy(&place.url).into_owned())
    }

    async fn mishaps<D: Depot>(
        &self,
        shop: &Shop<D>,
        transaction: &TransactionOf<D>,
    ) -> Result<Vec<Mishap>, Fault> {
        let errors = self.records.0.last_error_per_type();
        let range =
            KeyRange::new(errors.key(&0), errors.key(&MOST_ERRORS)).map_err(Fault::genuine)?;
        let rows = shop.knobs().row_limit as usize;
        let page = errors.page(transaction, &range, rows).await?;
        let entries = page.into_entries().into_iter();
        Ok(entries.map(|entry| entry.value).collect())
    }
}

pub async fn last_restorable(
    transaction: &impl Transaction,
    tag: &Bytes,
    isolation: Isolation,
) -> Result<Option<Version>, Fault> {
    ACCESS
        .iter()
        .try_for_each(|privilege| transaction.claim(*privilege))?;
    let key = Subspace::starting_with(Bytes::from_static(BACKUP_AGENT))
        .within(LAST_RESTORABLE)
        .pack(Element::Text(tag.clone()));
    let version = match isolation {
        Isolation::Serializable => transaction.get(&key).await?,
        Isolation::Snapshot => transaction.glance(&key).await?,
    };
    version.as_ref().map(Version::unpacked).transpose()
}

pub async fn describe_restores<D: Depot>(
    shop: &Shop<D>,
    transaction: &TransactionOf<D>,
    tag: &Bytes,
) -> Result<String, Fault> {
    claim_urgently(transaction)?;
    let tags = match tag.is_empty() {
        true => every_restore(transaction).await?,
        false => vec![tag.clone()],
    };
    let mut text = String::new();
    for tag in &tags {
        let claim = claim_of(RESTORE_AGENT, tag).get(transaction).await?;
        let job = claim.map_or(Uid::default(), |claim| claim.job);
        text += &progress(shop, transaction, &RestoreRecords::of(job)).await?;
        text += "\n\n";
    }
    Ok(text)
}

async fn every_restore(transaction: &impl Transaction) -> Result<Vec<Bytes>, Fault> {
    let claims = claims_of(RESTORE_AGENT);
    let range = KeyRange::new(claims.key(&Bytes::new()), claims.range().end().clone())
        .map_err(Fault::genuine)?;
    let page = claims.page(transaction, &range, MOST_TAGS).await?;
    let entries = page.into_entries().into_iter();
    Ok(entries.map(|entry| entry.key).collect())
}

fn claim_urgently(transaction: &impl Transaction) -> Result<(), Fault> {
    [
        Privilege::FirstInLine,
        Privilege::SystemKeys,
        Privilege::LockAware,
    ]
    .into_iter()
    .try_for_each(|privilege| transaction.claim(privilege))
}

pub async fn describe_backup<D: Depot>(
    shop: &Shop<D>,
    database: &D::Database,
    tag: &Bytes,
    errors: Errors,
) -> Result<String, Fault> {
    let transaction = database.begin(Dialect::ReadsItsWrites);
    let mut paused = None;
    let mut told = Attempt::on(&transaction)
        .settle(tell(shop, &transaction, tag, errors, &mut paused))
        .await;
    while let Err(fault) = told {
        transaction.recover(fault).await?;
        told = Attempt::on(&transaction)
            .settle(tell(shop, &transaction, tag, errors, &mut paused))
            .await;
    }
    told
}

async fn tell<D: Depot>(
    shop: &Shop<D>,
    transaction: &TransactionOf<D>,
    tag: &Bytes,
    errors: Errors,
    paused: &mut Option<Operation<Option<Bytes>>>,
) -> Result<String, Fault> {
    ACCESS
        .iter()
        .try_for_each(|privilege| transaction.claim(*privilege))?;
    let claim = claim_of(BACKUP_AGENT, tag).get(transaction).await?;
    let paused = paused.insert(transaction.get(&shop.bucket.pause_key()));
    let standing = match claim {
        None => None,
        Some(claim) => Some(Standing::of(transaction, claim.job).await?),
    };
    let text = match standing {
        Some(standing) if standing.state != BackupState::NeverRan => {
            standing.tell(shop, transaction, tag, errors).await?
        }
        _ => "No previous backups found.\n".into(),
    };
    Ok(match paused.await? {
        Some(_) => text + "\nAll backup agents have been paused.\n",
        None => text,
    })
}

impl Standing {
    async fn tell<D: Depot>(
        &self,
        shop: &Shop<D>,
        transaction: &TransactionOf<D>,
        tag: &Bytes,
        errors: Errors,
    ) -> Result<String, Fault> {
        let (restorable, url, now) = futures::try_join!(
            self.records.latest_restorable(transaction),
            self.url(shop, transaction),
            shop.current_version(transaction),
        )?;
        let tag = String::from_utf8_lossy(tag);
        let summary = match self.state {
            BackupState::Submitted => {
                format!("The backup on tag `{tag}' is in progress (just started) to {url}.\n")
            }
            BackupState::Running => {
                format!("The backup on tag `{tag}' is in progress to {url}.\n")
            }
            BackupState::Differential => {
                format!("The backup on tag `{tag}' is restorable but continuing to {url}.\n")
            }
            BackupState::Completed => format!(
                "The previous backup on tag `{tag}' at {url} completed at version {}.\n",
                restorable.map_or(-1, |Version(version)| version)
            ),
            state => format!(
                "The previous backup on tag `{tag}' at {url} {}.\n",
                state.text()
            ),
        };
        let progress = match self.state {
            BackupState::Running | BackupState::Differential => {
                self.tell_progress(shop, transaction, now).await?
            }
            _ => String::new(),
        };
        let mishaps = match errors {
            Errors::Hidden => String::new(),
            Errors::Shown => {
                let mishaps = self.mishaps(shop, transaction).await?;
                let speed = shop.knobs().versions_per_second;
                Setbacks {
                    restorable,
                    now,
                    speed,
                }
                .tell(&mishaps)
            }
        };
        let job = self.records.job();
        Ok(format!(
            "{summary}BackupUID: {job}\nBackupURL: {url}\n{progress}{mishaps}"
        ))
    }

    async fn tell_progress<D: Depot>(
        &self,
        shop: &Shop<D>,
        transaction: &TransactionOf<D>,
        Version(now): Version,
    ) -> Result<String, Fault> {
        let records = &self.records;
        let (begin, target, interval, log_bytes, range_bytes, logs_end, snapshot_end, stops) = futures::try_join!(
            records.snapshot_begin().demand(transaction),
            records.snapshot_target_end().demand(transaction),
            records.interval_seconds().demand(transaction),
            records.log_bytes().get(transaction),
            records.range_bytes().get(transaction),
            records.latest_log_end().get(transaction),
            records.latest_snapshot_end().get(transaction),
            records.stops_when_done().demand(transaction),
        )?;
        let (snapshot_end, logs_end, begin, target) = futures::try_join!(
            Moment::of(shop, transaction, snapshot_end),
            Moment::of(shop, transaction, logs_end),
            Moment::of(shop, transaction, Some(begin)),
            Moment::of(shop, transaction, Some(target)),
        )?;
        let at = |moment: &Moment| moment.version.unwrap_or_default().0;
        let progress = match self.state {
            BackupState::Differential => format!(
                "Current snapshot progress target is {:3.2}% (>100% means the snapshot is \
                 supposed to be done)\n",
                100.0 * (now - at(&begin)) as f64 / (at(&target) - at(&begin)) as f64
            ),
            _ => "The initial snapshot is still running.\n".into(),
        };
        let stops = match stops {
            true => "Yes",
            false => "No",
        };
        Ok(format!(
            "Snapshot interval is {interval} seconds.  {progress}\nDetails:\n \
             LogBytes written - {}\n RangeBytes written - {}\n \
             Last complete log version and timestamp        - {}\n \
             Last complete snapshot version and timestamp   - {}\n \
             Current Snapshot start version and timestamp   - {}\n \
             Expected snapshot end version and timestamp    - {}\n \
             Backup supposed to stop at next snapshot completion - {stops}\n",
            log_bytes.unwrap_or_default(),
            range_bytes.unwrap_or_default(),
            logs_end.text(shop),
            snapshot_end.text(shop),
            begin.text(shop),
            target.text(shop),
        ))
    }
}

struct Setbacks {
    restorable: Option<Version>,
    now: Version,
    speed: i64,
}

impl Setbacks {
    fn ago(&self, Version(version): Version) -> String {
        elapsed((self.now.0 - version) / self.speed)
    }

    fn tell(&self, mishaps: &[Mishap]) -> String {
        let (recent, past): (Vec<&Mishap>, Vec<&Mishap>) = mishaps
            .iter()
            .partition(|mishap| mishap.at >= self.restorable.unwrap_or_default());
        let listed = |mishaps: &[&Mishap]| -> String {
            mishaps
                .iter()
                .map(|mishap| format!("{} ago : {}\n", self.ago(mishap.at), mishap.message))
                .collect()
        };
        let headed = |title: String, mishaps: &[&Mishap]| match mishaps {
            [] => String::new(),
            _ => title + &listed(mishaps),
        };
        let title = match self.restorable {
            Some(version) => format!(
                "Recent Errors (since latest restorable point {} ago)\n",
                self.ago(version)
            ),
            None => "Recent Errors (since initialization)\n".into(),
        };
        headed(title, &recent) + &headed("Older Errors\n".into(), &past)
    }
}

pub async fn document_backup<D: Depot>(
    shop: &Shop<D>,
    database: &D::Database,
    tag: &Bytes,
) -> Result<Bytes, Fault> {
    let transaction = database.begin(Dialect::ReadsItsWrites);
    persevere(&transaction, &ACCESS, async |transaction| {
        let (paused, claim, now) = futures::try_join!(
            async { transaction.get(&shop.bucket.pause_key()).await },
            claim_of(BACKUP_AGENT, tag).get(transaction),
            shop.current_version(transaction),
        )?;
        let document = Object::default()
            .with("SchemaVersion", "1.0.0")
            .with("BackupAgentsPaused", paused.is_some())
            .with("Tag", tag);
        let document = match claim {
            None => document,
            Some(claim) => {
                let document = document.with("UID", claim.job.to_string());
                let standing = Standing::of(transaction, claim.job).await?;
                let document = standing.document(shop, transaction, document, now).await?;
                standing.mishaps(shop, transaction).await?;
                document.with("Errors", Array::default())
            }
        };
        Ok(document.to_text().into())
    })
    .await
}

impl Standing {
    async fn document<D: Depot>(
        &self,
        shop: &Shop<D>,
        transaction: &TransactionOf<D>,
        document: Object,
        now: Version,
    ) -> Result<Object, Fault> {
        let status = Object::default()
            .with("Name", self.state.name())
            .with("Description", self.state.text())
            .with("Completed", self.state == BackupState::Completed)
            .with("Running", self.state.is_runnable());
        let document = document.with("Status", status);
        let document = match self.state {
            BackupState::NeverRan => document,
            _ => {
                self.document_point(shop, transaction, document, now)
                    .await?
            }
        };
        match self.state {
            BackupState::Running | BackupState::Differential => {
                self.document_progress(shop, transaction, document, now)
                    .await
            }
            _ => Ok(document),
        }
    }

    async fn document_point<D: Depot>(
        &self,
        shop: &Shop<D>,
        transaction: &TransactionOf<D>,
        document: Object,
        Version(now): Version,
    ) -> Result<Object, Fault> {
        let restorable = async {
            let version = self.records.latest_restorable(transaction).await?;
            Moment::of(shop, transaction, version).await
        };
        let (restorable, url) = futures::try_join!(restorable, self.url(shop, transaction))?;
        let point = restorable.version.map(|Version(version)| {
            let point = restorable.object(shop);
            match self.state {
                BackupState::Completed => point,
                _ => point.with(
                    "LagSeconds",
                    (now - version) / shop.knobs().versions_per_second,
                ),
            }
        });
        Ok(document
            .with("Restorable", point.is_some())
            .with_some("LatestRestorablePoint", point)
            .with("DestinationURL", url))
    }

    async fn document_progress<D: Depot>(
        &self,
        shop: &Shop<D>,
        transaction: &TransactionOf<D>,
        document: Object,
        Version(now): Version,
    ) -> Result<Object, Fault> {
        let records = &self.records;
        let moment = async |version: crate::file::schema::Property<Version>| {
            let version = version.get(transaction).await?;
            Moment::of(shop, transaction, version).await
        };
        let (interval, log_bytes, range_bytes, stops, begin, target, logs, snapshot, last, behind) =
            futures::try_join!(
                records.interval_seconds().demand(transaction),
                records.log_bytes().get(transaction),
                records.range_bytes().get(transaction),
                records.stops_when_done().demand(transaction),
                moment(records.snapshot_begin()),
                moment(records.snapshot_target_end()),
                moment(records.latest_log_end()),
                moment(records.latest_snapshot_end()),
                moment(records.last_dispatch()),
                records.last_shards_behind().get(transaction),
            )?;
        let speed = shop.knobs().versions_per_second;
        let present = |moment: &Moment| moment.version.map(|_| moment.object(shop));
        let current = match (begin.version, target.version) {
            (None, _) => Object::default(),
            (Some(Version(start)), end) => {
                let current = Object::default().with("Begin", begin.object(shop));
                let current = match end {
                    None => current,
                    Some(Version(end)) => {
                        let progress = match end - start {
                            length @ 1.. => 100.0 * (now - start) as f64 / length as f64,
                            _ => 100.0,
                        };
                        current
                            .with("EndTarget", target.object(shop))
                            .with("IntervalSeconds", (end - start) / speed)
                            .with("ExpectedProgress", progress)
                    }
                };
                let dispatch = last.object(shop).with_some("ShardsBehind", behind);
                current.with("LastDispatch", dispatch)
            }
        };
        Ok(document
            .with("StopAfterSnapshot", stops)
            .with("SnapshotIntervalSeconds", interval)
            .with("LogBytesWritten", log_bytes.unwrap_or_default())
            .with("RangeBytesWritten", range_bytes.unwrap_or_default())
            .with_some("LatestLogEnd", present(&logs))
            .with_some("LatestSnapshotEnd", present(&snapshot))
            .with("CurrentSnapshot", current))
    }
}
