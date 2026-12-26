use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_encryption::json::{Json, Member, Spelling};
use crustacean_runtime::{fault::Fault, host::Host};
use futures::future::try_join_all;

use crate::{
    database::{Database, Dialect, Isolation, Privilege, Row, Selection, Transaction},
    file::{
        depot::ACCESS,
        describing::last_restorable,
        records::{BACKUP_AGENT, BackupRecords, claims_of},
        schema::MISSING,
        status::BackupState,
    },
    layers::merging::slot,
    packed::Packed,
    replica::{
        agency::state_of,
        records::{ReplicaRecords, agent_space},
    },
    uid::Uid,
    wire::Reader,
};

const LIFETIME_SECONDS: i64 = 120;
const MOST_CLAIMS: i32 = 1_000_000;
const MOST_REPLICAS: i32 = 10_000;
const APPLIED_VERSIONS: &[u8] = b"\xff\x02/applyMutationsBegin/";

#[derive(Clone, Debug, PartialEq)]
pub struct Vitals {
    pub build: String,
    pub memory: i64,
    pub resident: i64,
    pub main_thread_seconds: f64,
    pub process_seconds: f64,
    pub tasks: i64,
    pub process: i64,
    pub locality: Json,
    pub address: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Traffic {
    pub total: Json,
    pub recent: Vec<Member>,
}

pub struct Files<'a> {
    pub traffic: Traffic,
    pub pause_key: &'a Bytes,
}

pub struct Replicas<'a, D: Database> {
    pub destination: &'a D,
    pub pause_key: &'a Bytes,
}

pub struct Reporter<'a, H: Host> {
    pub host: &'a H,
    pub layer: &'a str,
    pub id: &'a str,
    pub vitals: Vitals,
    pub versions_per_second: i64,
}

fn text(words: impl Into<String>) -> Json {
    Json::Text(words.into().into_bytes())
}

fn integer(number: i64) -> Json {
    Json::Integer(number.into())
}

fn put(members: &mut Vec<Member>, path: &str, value: Json) {
    *place(members, path) = value;
}

fn place<'a>(members: &'a mut Vec<Member>, path: &str) -> &'a mut Json {
    match path.split_once('.') {
        None => slot(members, path.as_bytes()),
        Some((name, "")) => slot(members, name.as_bytes()),
        Some((name, rest)) => place(section(members, name), rest),
    }
}

fn section<'a>(members: &'a mut Vec<Member>, path: &str) -> &'a mut Vec<Member> {
    let value = place(members, path);
    if !matches!(value, Json::Object(_)) {
        *value = Json::Object(Vec::new());
    }
    match value {
        Json::Object(members) => members,
        _ => unreachable!("the value was just made an object"),
    }
}

async fn glance_over(
    transaction: &impl Transaction,
    range: &KeyRange,
    rows: i32,
) -> Result<Vec<Row>, Fault> {
    let selection = Selection {
        rows: Some(rows),
        isolation: Isolation::Snapshot,
        ..Selection::from(range)
    };
    transaction.select(&selection).await.map(Vec::from)
}

struct Backup {
    tag: Bytes,
    job: Uid,
    state: BackupState,
    range_bytes: i64,
    log_bytes: i64,
    container: String,
    restorable: Option<Version>,
}

impl Backup {
    async fn read(transaction: &impl Transaction, tag: Bytes) -> Result<Self, Fault> {
        let claim = claims_of(BACKUP_AGENT)
            .entry(&tag)
            .glance(transaction)
            .await?;
        let records = BackupRecords::of(claim.job);
        let container = records.container();
        let (state, range_bytes, log_bytes, container, restorable) = futures::try_join!(
            records.state().glance(transaction),
            records.range_bytes().glance(transaction),
            records.log_bytes().glance(transaction),
            transaction.glance(&container),
            last_restorable(transaction, &tag, Isolation::Snapshot),
        )?;
        let container = Packed::try_from(&container.ok_or(MISSING)?)?;
        Ok(Self {
            job: claim.job,
            state,
            range_bytes,
            log_bytes,
            container: String::from_utf8_lossy(container.element(0)?.text()?).into_owned(),
            restorable,
            tag,
        })
    }
}

struct Replica {
    tag: Bytes,
    job: Uid,
    state: BackupState,
    applied: Option<Version>,
    range_bytes: i64,
    log_bytes: i64,
}

impl Replica {
    async fn read(transaction: &impl Transaction, tag: Bytes, log: Bytes) -> Result<Self, Fault> {
        let job = Uid::read(&mut Reader::new(&log))?;
        let records = ReplicaRecords::of(job);
        let applied: Bytes = [APPLIED_VERSIONS, &log].concat().into();
        let (applied, state, range_bytes, log_bytes) = futures::try_join!(
            transaction.glance(&applied),
            state_of(transaction, job, Isolation::Snapshot),
            records.range_bytes().glance(transaction),
            records.log_bytes().glance(transaction),
        )?;
        let applied = applied.map(|applied| Reader::new(&applied).version());
        Ok(Self {
            applied: applied.transpose()?,
            tag,
            job,
            state,
            range_bytes,
            log_bytes,
        })
    }
}

struct Work {
    state: BackupState,
    range_bytes: i64,
    log_bytes: i64,
    job: Uid,
}

impl Work {
    fn write(&self, members: &mut Vec<Member>) {
        let is_restorable = self.state == BackupState::Differential;
        let is_running = is_restorable || self.state == BackupState::Running;
        put(members, "running_backup", Json::Boolean(is_running));
        put(
            members,
            "running_backup_is_restorable",
            Json::Boolean(is_restorable),
        );
        put(members, "range_bytes_written", integer(self.range_bytes));
        put(
            members,
            "mutation_log_bytes_written",
            integer(self.log_bytes),
        );
        put(members, "mutation_stream_id", text(self.job.to_string()));
    }
}

impl<H: Host> Reporter<'_, H> {
    pub async fn files(
        &self,
        transaction: &impl Transaction,
        files: Files<'_>,
    ) -> Result<Bytes, Fault> {
        let now = transaction.read_version().await?;
        let mut layer = self.opening();
        self.write_traffic(&mut layer, files.traffic);
        let paused = transaction.glance(files.pause_key);
        let claims = claims_of(BACKUP_AGENT)
            .all(transaction, MOST_CLAIMS, Isolation::Snapshot)
            .await?;
        ACCESS
            .iter()
            .try_for_each(|privilege| transaction.claim(*privilege))?;
        let backups = claims
            .into_iter()
            .map(|entry| Backup::read(transaction, entry.key));
        let (backups, paused) = futures::try_join!(try_join_all(backups), paused)?;
        self.write_workers(&mut layer, paused);
        let tags = section(&mut layer, "tags.$latest");
        backups.iter().for_each(|backup| {
            let tag = section(tags, &String::from_utf8_lossy(&backup.tag));
            put(tag, "current_container", text(backup.container.as_str()));
            put(tag, "current_status", text(backup.state.text()));
            if let Some(version) = backup.restorable {
                put(tag, "last_restorable_version", integer(version.0));
                let behind = Json::Real(self.seconds(now, version));
                put(tag, "last_restorable_seconds_behind", behind);
            }
            let work = Work {
                state: backup.state,
                range_bytes: backup.range_bytes,
                log_bytes: backup.log_bytes,
                job: backup.job,
            };
            work.write(tag);
        });
        Ok(self.finished(layer, now))
    }

    pub async fn replicas<D: Database>(
        &self,
        transaction: &impl Transaction,
        replicas: Replicas<'_, D>,
    ) -> Result<Bytes, Fault> {
        let now = transaction.read_version().await?;
        let mut layer = self.opening();
        let destination = replicas.destination.begin(Dialect::ReadsItsWrites);
        [Privilege::SystemKeys, Privilege::LockAware]
            .into_iter()
            .try_for_each(|privilege| destination.claim(privilege))?;
        let names = agent_space("tagname");
        let rows = glance_over(&destination, &names.range(), MOST_REPLICAS).await?;
        let paused = transaction.glance(replicas.pause_key);
        let names = rows.into_iter().map(|row| {
            let tag = names.unpack(&row.key)?.element(0)?.text()?.clone();
            Ok((tag, row.value))
        });
        let names = names.collect::<Result<Vec<_>, Fault>>()?;
        let found = names
            .into_iter()
            .map(|(tag, log)| Replica::read(&destination, tag, log));
        let (found, paused) = futures::try_join!(try_join_all(found), paused)?;
        self.write_workers(&mut layer, paused);
        let tags = section(&mut layer, "tags.$latest");
        found.iter().for_each(|replica| {
            let tag = section(tags, &String::from_utf8_lossy(&replica.tag));
            let work = Work {
                state: replica.state,
                range_bytes: replica.range_bytes,
                log_bytes: replica.log_bytes,
                job: replica.job,
            };
            work.write(tag);
            if let Some(version) = replica.applied {
                put(
                    tag,
                    "seconds_behind",
                    Json::Real(self.seconds(now, version)),
                );
            }
            put(tag, "backup_state", text(replica.state.text()));
        });
        Ok(self.finished(layer, now))
    }

    fn seconds(&self, now: Version, version: Version) -> f64 {
        (now.0 as f64 - version.0 as f64) / self.versions_per_second as f64
    }

    fn opening(&self) -> Vec<Member> {
        let mut layer = Vec::new();
        let now = Json::Real(self.host.now());
        put(&mut layer, "instances_running.$sum", integer(1));
        put(&mut layer, "last_updated.$max", now.clone());
        let vitals = &self.vitals;
        let instance = section(&mut layer, &format!("instances.{}", self.id));
        [
            ("version", text(vitals.build.as_str())),
            ("id", text(self.id)),
            ("last_updated", now),
            ("memory_usage", integer(vitals.memory)),
            ("resident_size", integer(vitals.resident)),
            (
                "main_thread_cpu_seconds",
                Json::Real(vitals.main_thread_seconds),
            ),
            ("process_cpu_seconds", Json::Real(vitals.process_seconds)),
            ("configured_workers", integer(vitals.tasks)),
            ("processID", integer(vitals.process)),
            ("locality", vitals.locality.clone()),
            ("networkAddress", text(vitals.address.as_str())),
        ]
        .into_iter()
        .for_each(|(name, value)| put(instance, name, value));
        layer
    }

    fn write_traffic(&self, layer: &mut Vec<Member>, traffic: Traffic) {
        let recent = section(layer, "blob_recent_io");
        traffic.recent.iter().for_each(|member| {
            let name = String::from_utf8_lossy(&member.name);
            put(recent, &format!("{name}.$sum"), member.value.clone());
        });
        let instance = section(layer, &format!("instances.{}", self.id));
        put(instance, "blob_stats.total", traffic.total);
        put(instance, "blob_stats.recent", Json::Object(traffic.recent));
    }

    fn write_workers(&self, layer: &mut Vec<Member>, paused: Option<Bytes>) {
        let workers = match paused {
            Some(_) => 0,
            None => self.vitals.tasks,
        };
        put(layer, "tags.timestamp", Json::Real(self.host.now()));
        put(layer, "total_workers.$sum", integer(workers));
        put(layer, "paused.$latest", Json::Boolean(paused.is_some()));
    }

    fn finished(&self, layer: Vec<Member>, now: Version) -> Bytes {
        let mut root = Vec::new();
        let operation = section(&mut root, self.layer);
        let end = now.0 + LIFETIME_SECONDS * self.versions_per_second;
        put(operation, "$expires", Json::Object(layer));
        put(operation, "version", integer(end));
        Json::Object(root).spelled(Spelling::Bytes).into()
    }
}
