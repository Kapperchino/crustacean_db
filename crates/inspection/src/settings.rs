use std::cell::RefCell;

use bytes::Bytes;
use crustacean_backup::{
    database::{Database, Dialect, Privilege, Rows, Transaction, persevere, persevere_unless},
    wire::Reader,
};
use crustacean_consistency::text::printable;
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_management::lock::owner;
use crustacean_runtime::{
    event::Event,
    eventual::Eventual,
    fault::Fault,
    host::{Odds, Operation, Site},
};
use crustacean_status::json::Object;
use futures::{
    FutureExt,
    future::{pending, try_join},
};

use crate::{
    notebook::Notebook,
    patience::{EXPIRED, before, deadline, within},
};

const VERSION_EPOCH: &[u8] = b"\xff/versionEpoch";
const CHECK_SUSPENDED: &[u8] = b"\xff\x02/ConsistencyCheck/Suspend";
const SCAN_SETTINGS: &[u8] = b"\xff/consistencyScanInfo";
const REPLICAS: &[u8] = b"\xff\x02/datacenterReplicas/";
const PREVIOUS_COORDINATORS: &[u8] = b"\xff/previousCoordinators";
const PRIMARY: &[u8] = b"\xff/primaryDatacenter";
const PATIENCE: f64 = 5.0;
const LOST_EPOCH: Site = Site {
    component: "Status.actor.cpp",
    number: 1,
};
const LOST_SUSPENSION: Site = Site {
    component: "Status.actor.cpp",
    number: 2,
};

const OVERSEER: &[Privilege] = &[
    Privilege::FirstInLine,
    Privilege::LockAware,
    Privilege::SystemKeys,
];

pub fn is_late(fault: &Fault) -> bool {
    fault.code == ErrorCode::TIMED_OUT
}

fn perhaps_lost(
    notebook: &impl Notebook,
    site: Site,
    transaction: &impl Transaction,
    key: &[u8],
) -> Operation<Option<Bytes>> {
    match notebook.misbehaves(site, Odds::Usual) {
        true => pending().boxed_local(),
        false => transaction.get(key),
    }
}

pub async fn version_epoch(
    notebook: impl Notebook,
    database: impl Database,
) -> Result<Object, Fault> {
    database.discard_unbound(Dialect::Native);
    let transaction = database.begin_untraced(Dialect::Native);
    let document = RefCell::new(Object::default());
    let found = persevere(&transaction, OVERSEER, async |transaction| {
        let reading = perhaps_lost(&notebook, LOST_EPOCH, transaction, VERSION_EPOCH);
        let stored = within(&notebook, PATIENCE, reading).await?;
        document.borrow_mut().put("enabled", stored.is_some());
        let epoch = stored.map(|stored| Reader::new(&stored).version());
        epoch
            .transpose()
            .map(|epoch| epoch.map(|Version(epoch)| epoch.to_string()))
    })
    .await;
    let document = document.into_inner();
    match found {
        Ok(epoch) => Ok(document.with_some("epoch", epoch)),
        Err(fault) => notebook
            .gives_up_on("Unable to retrieve version epoch information", fault)
            .map(|()| document),
    }
}

pub async fn consistency_check(
    notebook: impl Notebook,
    database: impl Database,
) -> Result<(), Fault> {
    database.discard_unbound(Dialect::Native);
    let transaction = database.begin_untraced(Dialect::Native);
    let suspended = persevere_unless(&transaction, OVERSEER, is_late, async |transaction| {
        let reading = perhaps_lost(&notebook, LOST_SUSPENSION, transaction, CHECK_SUSPENDED);
        let stored = within(&notebook, PATIENCE, reading).await?;
        let flag = stored.map(|stored| Reader::new(&stored).array::<1>());
        Ok(flag.transpose()?.is_some_and(|[flag]| flag != 0))
    })
    .await;
    match suspended {
        Ok(false) => Ok(()),
        Ok(true) => {
            notebook.note(
                "consistencycheck_disabled",
                "Consistency checker is disabled.",
            );
            Ok(())
        }
        Err(fault) if is_late(&fault) => {
            notebook.note(
                "consistencycheck_suspendkey_fetch_timeout",
                &unfetched(CHECK_SUSPENDED),
            );
            Ok(())
        }
        Err(fault) => notebook.gives_up_on("Unable to retrieve consistency check settings", fault),
    }
}

pub fn unfetched(key: &[u8]) -> String {
    format!(
        "Timed out trying to fetch `{}` from the database.",
        printable(key)
    )
}

pub async fn lock(notebook: impl Notebook, database: impl Database) -> Result<Object, Fault> {
    let transaction = database.begin(Dialect::Native);
    let deadline = deadline(&notebook, PATIENCE);
    let reader = [
        Privilege::FirstInLine,
        Privilege::ReadSystemKeys,
        Privilege::ReadLockAware,
    ];
    let holder = persevere(&transaction, &reader, async |transaction| {
        before(&deadline, owner(transaction)).await
    })
    .await;
    match holder.map(|holder| holder.timely()) {
        Ok(Ok(holder)) => Ok(Object::default()
            .with("locked", holder.is_some())
            .with_some("lock_uid", holder.map(|holder| holder.to_string()))),
        Ok(Err(_)) => {
            notebook.lacks("Unable to determine if database is locked after 5 seconds.");
            Ok(Object::default())
        }
        Err(fault) => notebook
            .gives_up_on("Unable to determine if database is locked", fault)
            .map(|()| Object::default()),
    }
}

pub trait Regions: Notebook {
    fn count_replicated(&self, regions: usize);
}

pub async fn primary_datacenter(
    notebook: impl Regions,
    database: impl Database,
    rows: usize,
) -> Result<Option<Bytes>, Fault> {
    let transaction = database.begin(Dialect::ReadsItsWrites);
    let deadline = deadline(&notebook, PATIENCE);
    let reads = RefCell::new((None, None));
    let reader = [Privilege::ReadSystemKeys, Privilege::FirstInLine];
    let primary = persevere_unless(&transaction, &[], is_late, async |transaction| {
        match deadline.is_settled() {
            true => Err(EXPIRED),
            false => reader
                .iter()
                .try_for_each(|privilege| transaction.claim(*privilege)),
        }?;
        let replicas = KeyRange::starting_with(Bytes::from_static(REPLICAS));
        let replicas = Eventual::launch(transaction.scan(&replicas, rows));
        let primary = Eventual::launch(transaction.get(PRIMARY));
        reads.replace((Some(primary.clone()), Some(replicas.clone())));
        let both = try_join(primary.into_future(), replicas.into_future());
        let (primary, replicas) = within(&notebook, PATIENCE, both).await?;
        notebook.count_replicated(Rows::every(replicas).len());
        Ok(primary)
    })
    .await;
    match primary {
        Ok(Some(primary)) => Ok(Some(primary)),
        Ok(None) => {
            notebook.note(
                "primary_dc_missing",
                "Unable to determine primary datacenter.",
            );
            Ok(None)
        }
        Err(fault) if is_late(&fault) => {
            notebook.note("fetch_primary_dc_timeout", "Fetching primary DC timed out.");
            Ok(None)
        }
        Err(fault) => Err(fault),
    }
}

pub async fn previous_coordinators(database: impl Database) -> Result<Option<Bytes>, Fault> {
    let transaction = database.begin(Dialect::ReadsItsWrites);
    let reader = [
        Privilege::ReadSystemKeys,
        Privilege::LockAware,
        Privilege::FirstInLine,
    ];
    persevere(&transaction, &reader, async |transaction| {
        transaction.get(PREVIOUS_COORDINATORS).await
    })
    .await
}

pub async fn consistency_scan(
    notebook: impl Notebook,
    database: impl Database,
) -> Result<Option<Bytes>, Fault> {
    let transaction = database.begin(Dialect::ReadsItsWrites);
    let reader = [
        Privilege::FirstInLine,
        Privilege::ReadSystemKeys,
        Privilege::ReadLockAware,
    ];
    let settings = persevere(&transaction, &reader, async |transaction| {
        let settings = transaction.get(SCAN_SETTINGS).await?;
        transaction.commit().await?;
        Ok(settings)
    })
    .await?;
    notebook.report(Event::info(c"ConsistencyScanInfoFetcher").unnamed());
    Ok(settings)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Urgency {
    Usual,
    First,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Wiggles {
    pub primary: Option<Bytes>,
    pub remote: Option<Bytes>,
}

pub async fn wiggles(
    database: impl Database,
    [primary, remote]: [Bytes; 2],
    urgency: Urgency,
) -> Result<Wiggles, Fault> {
    let transaction = database.begin(Dialect::ReadsItsWrites);
    let first: &[Privilege] = match urgency {
        Urgency::Usual => &[],
        Urgency::First => &[Privilege::FirstInLine],
    };
    let reader = [
        first,
        &[Privilege::ReadSystemKeys, Privilege::ReadLockAware],
    ]
    .concat();
    persevere(&transaction, &reader, async |transaction| {
        let (primary, remote) = try_join(
            transaction.property(&primary),
            transaction.property(&remote),
        )
        .await?;
        Ok(Wiggles { primary, remote })
    })
    .await
}
