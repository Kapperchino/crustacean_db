use std::collections::BTreeMap;

use bytes::Bytes;
use crustacean_backup::{
    database::{Database, Dialect, Privilege, Rows, Transaction, persevere},
    wire::{Reader, Writer},
};
use crustacean_core::{address::Address, key::KeyRange};
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::try_join;

use crate::{exclusion::Exclusion, office::Office};

const CLASSES: &[u8] = b"\xff/processClass/";
const CLASS_CHANGE: &[u8] = b"\xff/processClassChanges";
const LISTINGS: &[u8] = b"\xff/worker/";
const CLASS_PROTOCOL: u64 = 0x0FDB_00B0_6201_0001;

const INVALID_NAME: &str = "invalid";
const NAMES: [&str; 24] = [
    "unset",
    "storage",
    "transaction",
    "resolution",
    "test",
    "commit_proxy",
    "master",
    "stateless",
    "log",
    "cluster_controller",
    "router",
    "fast_restore",
    "data_distributor",
    "coordinator",
    "ratekeeper",
    "storage_cache",
    "backup",
    "grv_proxy",
    "blob_manager",
    "blob_worker",
    "encrypt_key_proxy",
    "consistency_scan",
    INVALID_NAME,
    "sim_http_server",
];
const RETIRED: &[u8] = b"proxy";
const COMMIT_PROXY: i16 = 5;
const RETIREMENT: &str = "WARNING: 'proxy' machine class is deprecated and will be automatically converted \
'commit_proxy' machine class. Please use 'grv_proxy' or 'commit_proxy' specifically\n";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Class {
    pub kind: i16,
    pub source: i16,
}

impl Class {
    pub const INVALID: i16 = -1;
    pub const UNSET: i16 = 0;
    pub const TESTER: i16 = 4;
    pub const COORDINATOR: i16 = 13;
    pub const COMMAND_LINE: i16 = 0;
    pub const AUTOMATIC: i16 = 1;
    const TRANSACTION: i16 = 2;
    const UNKNOWN_SOURCE: i16 = -1;
    pub const FREE: Self = Self {
        kind: Self::UNSET,
        source: Self::COMMAND_LINE,
    };
    pub const DRAFTED: Self = Self {
        kind: Self::TRANSACTION,
        source: Self::AUTOMATIC,
    };
    pub const DATABASE: i16 = 2;

    pub fn is_known(name: &[u8]) -> bool {
        let mut known = NAMES.iter().filter(|known| **known != INVALID_NAME);
        name == RETIRED || known.any(|known| known.as_bytes() == name)
    }

    pub fn assigned_by_name(office: &impl Office, name: &[u8]) -> Self {
        Self {
            kind: Self::kind_named(office, name),
            source: Self::DATABASE,
        }
    }

    pub fn described(office: &impl Office, name: &[u8], source: &[u8]) -> Self {
        let source = [Self::COMMAND_LINE, Self::AUTOMATIC, Self::DATABASE]
            .into_iter()
            .find(|known| Self::name_of_source(*known).as_bytes() == source);
        Self {
            kind: Self::kind_named(office, name),
            source: source.unwrap_or(Self::UNKNOWN_SOURCE),
        }
    }

    fn kind_named(office: &impl Office, name: &[u8]) -> i16 {
        match name == RETIRED {
            true => {
                office.announce(RETIREMENT);
                COMMIT_PROXY
            }
            false => NAMES
                .iter()
                .position(|known| known.as_bytes() == name && *known != INVALID_NAME)
                .map_or(Self::INVALID, |kind| kind as i16),
        }
    }

    pub fn name(self) -> &'static str {
        usize::try_from(self.kind)
            .ok()
            .and_then(|kind| NAMES.get(kind))
            .unwrap_or(&INVALID_NAME)
    }

    pub fn source_name(self) -> &'static str {
        Self::name_of_source(self.source)
    }

    fn name_of_source(source: i16) -> &'static str {
        match source {
            Self::COMMAND_LINE => "command_line",
            Self::AUTOMATIC => "configure_auto",
            Self::DATABASE => "set_class",
            _ => INVALID_NAME,
        }
    }

    fn read(stored: &[u8]) -> Result<Self, Fault> {
        let mut reader = Reader::versioned(stored)?;
        let mut half = || reader.array().map(i16::from_le_bytes);
        Ok(Self {
            kind: half()?,
            source: half()?,
        })
    }

    fn write(self) -> Bytes {
        Writer::default()
            .u64(CLASS_PROTOCOL)
            .bytes(&self.kind.to_le_bytes())
            .bytes(&self.source.to_le_bytes())
            .finish()
    }
}

pub trait Worker: Clone {
    fn address(&self) -> Address;
    fn process(&self) -> Option<Bytes>;
    fn attribute(&self, name: &[u8]) -> Option<Bytes>;
    fn class(&self) -> Class;
    fn appoint(self, class: Class) -> Self;
    fn suits_storage(&self) -> bool;
}

pub trait Staff: Office {
    type Worker: Worker;

    fn worker(&self, listing: &[u8]) -> Result<Self::Worker, Fault>;
}

pub fn every(office: &impl Office, rows: Rows) -> Result<Vec<(Bytes, Bytes)>, Fault> {
    let rows = rows.complete()?;
    match rows.len() < office.limits().rows {
        true => Ok(rows.into_iter().map(|row| (row.key, row.value)).collect()),
        false => Err(Fault::violated("a scan stays below its limit")),
    }
}

fn process_of(key: &[u8]) -> Result<Bytes, Fault> {
    let mut reader = Reader::new(&key[CLASSES.len()..]);
    let length = reader.i32()?;
    reader.bytes(length as usize).map(Bytes::copy_from_slice)
}

fn class_key(process: &[u8]) -> Bytes {
    Writer::starting_with(CLASSES).text(process).finish()
}

fn assigned<W: Worker>(worker: W, classes: &BTreeMap<Bytes, Class>) -> W {
    let class = worker
        .process()
        .and_then(|process| classes.get(&process).copied())
        .unwrap_or(Class::FREE);
    match (class.source, worker.class().kind) {
        (Class::DATABASE, _) | (_, Class::UNSET) => worker.appoint(class),
        _ => worker,
    }
}

fn roster() -> [KeyRange; 2] {
    [CLASSES, LISTINGS].map(|prefix| KeyRange::starting_with(prefix.into()))
}

pub async fn workers<S: Staff>(
    staff: &S,
    transaction: &impl Transaction,
) -> Result<Vec<S::Worker>, Fault> {
    let rows = staff.limits().rows;
    enlist(staff, roster().map(|range| transaction.scan(&range, rows))).await
}

pub async fn worker_properties<S: Staff>(
    staff: &S,
    transaction: &impl Transaction,
) -> Result<Vec<S::Worker>, Fault> {
    let rows = staff.limits().rows;
    enlist(staff, transaction.paired_properties(&roster(), rows)).await
}

async fn enlist<S: Staff>(
    staff: &S,
    [classes, listings]: [Operation<Rows>; 2],
) -> Result<Vec<S::Worker>, Fault> {
    let (classes, listings) = try_join!(classes, listings)?;
    let classes = every(staff, classes)?
        .into_iter()
        .map(|(key, value)| Ok((process_of(&key)?, Class::read(&value)?)))
        .collect::<Result<BTreeMap<_, _>, Fault>>()?;
    let workers = every(staff, listings)?
        .into_iter()
        .map(|(_, listing)| Ok(assigned(staff.worker(&listing)?, &classes)))
        .collect::<Result<Vec<_>, Fault>>()?;
    Ok(workers
        .into_iter()
        .filter(|worker| worker.class().kind != Class::TESTER)
        .collect())
}

const READER: &[Privilege] = &[
    Privilege::ReadSystemKeys,
    Privilege::FirstInLine,
    Privilege::LockAware,
];

pub async fn all_workers<S: Staff>(
    staff: S,
    database: impl Database,
) -> Result<Vec<S::Worker>, Fault> {
    let transaction = database.begin(Dialect::Native);
    persevere(&transaction, READER, async |transaction| {
        workers(&staff, transaction).await
    })
    .await
}

fn assign(transaction: &impl Transaction, worker: &impl Worker, class: Class) -> Result<(), Fault> {
    let process = worker
        .process()
        .ok_or_else(|| Fault::violated("a listed worker has a process id"))?;
    match class.kind {
        Class::INVALID => forget_class(transaction, &process),
        _ => set_class(transaction, &process, class),
    }
}

pub fn forget_class(transaction: &impl Transaction, process: &[u8]) -> Result<(), Fault> {
    transaction.clear(&KeyRange::single(class_key(process)))
}

pub fn set_class(
    transaction: &impl Transaction,
    process: &[u8],
    class: Class,
) -> Result<(), Fault> {
    transaction.set(&class_key(process), &class.write())
}

pub fn renew_classes(staff: &impl Staff, transaction: &impl Transaction) -> Result<(), Fault> {
    let change = staff.unique_id().to_string();
    transaction.set(CLASS_CHANGE, change.as_bytes())
}

pub fn appoint<S: Staff>(
    staff: &S,
    transaction: &impl Transaction,
    workers: &[S::Worker],
    server: Exclusion,
    class: Class,
) -> Result<(), Fault> {
    let concerned = workers
        .iter()
        .filter(|worker| server.excludes(&worker.address()))
        .collect::<Vec<_>>();
    concerned
        .iter()
        .try_for_each(|worker| assign(transaction, *worker, class))?;
    match concerned.is_empty() {
        true => Ok(()),
        false => renew_classes(staff, transaction),
    }
}

pub async fn reassign(
    staff: impl Staff,
    database: impl Database,
    server: Exclusion,
    class: Class,
) -> Result<(), Fault> {
    let privileges = [
        Privilege::SystemKeys,
        Privilege::FirstInLine,
        Privilege::LockAware,
        Privilege::ProvisionalProxies,
    ];
    let transaction = database.begin(Dialect::Native);
    persevere(&transaction, &privileges, async |transaction| {
        let workers = workers(&staff, transaction).await?;
        appoint(&staff, transaction, &workers, server, class)?;
        transaction.commit().await
    })
    .await
}
