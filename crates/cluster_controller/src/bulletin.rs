use std::cell::RefCell;

use bytes::Bytes;
use crustacean_backup::{
    database::{Database, Dialect, Privilege, Row, Transaction},
    wire::Reader,
};
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Odds, Site},
};

use crate::{
    records::{Connection, Records, Whole, suffix},
    refusal::Refusal,
    vigil::{Renewal, Vigil},
};

const LATENCY_BANDS: &[u8] = b"\xff\x02/latencyBandConfig";
const SERVERS: &[u8] = b"\xff/serverList/";
const SERVER_DETAILS: &[u8] = b"\xff/serverMetadata/";
const SERVER_DETAILS_CHANGE: &[u8] = b"\xff\x02/serverMetadataChanges";
const SETTINGS_VERSION: &[u8] = b"\xff/globalConfig/v";
const SETTINGS_HISTORY: &[u8] = b"\xff/globalConfig/h/";
const FORGET: Site = Site {
    component: "ClusterController",
    number: 1762,
};
const RARELY: f64 = 0.01;
const PROTOCOL: u64 = 0x0FFF_FFFF_FFFF_FFFF;

pub trait LatencyDesk: Records {
    fn adopt_bands(&self, configuration: Option<&Bytes>) -> Result<(), Fault>;
}

pub async fn watch_latency_bands(desk: impl LatencyDesk) -> Result<(), Fault> {
    let vigil = Vigil {
        keys: vec![Bytes::from_static(LATENCY_BANDS)],
        privileges: &[
            Privilege::ReadSystemKeys,
            Privilege::FirstInLine,
            Privilege::ReadLockAware,
        ],
        renewal: Renewal::Replacement,
    };
    let database = desk.database(Connection::Broadcast);
    database.discard_unbound(Dialect::ReadsItsWrites);
    vigil
        .keep(
            &database,
            async |transaction| {
                let configuration = transaction.get(LATENCY_BANDS).await?;
                desk.adopt_bands(configuration.as_ref())
            },
            |()| {},
        )
        .await
}

pub trait Storeroom: Records {
    type Stock;
    fn take_stock(&self, servers: &[Row]) -> Result<Self::Stock, Fault>;
    fn label(&self, stock: &mut Self::Stock, details: &[Row]) -> Result<(), Fault>;
    fn display(&self, stock: Self::Stock);
}

pub async fn watch_storage_servers(storeroom: impl Storeroom) -> Result<(), Fault> {
    let vigil = Vigil {
        keys: vec![Bytes::from_static(SERVER_DETAILS_CHANGE)],
        privileges: &[
            Privilege::ReadSystemKeys,
            Privilege::LockAware,
            Privilege::FirstInLine,
        ],
        renewal: Renewal::ResetAfterChange,
    };
    let limit = storeroom.row_limit();
    vigil
        .keep(
            &storeroom.database(Connection::Server),
            async |transaction| {
                let Whole(servers) = whole(transaction, SERVERS, limit).await?;
                let mut stock = storeroom.take_stock(&servers)?;
                let Whole(details) = whole(transaction, SERVER_DETAILS, limit).await?;
                storeroom.label(&mut stock, &details)?;
                Ok(stock)
            },
            |stock| storeroom.display(stock),
        )
        .await
}

async fn whole(
    transaction: &impl Transaction,
    prefix: &'static [u8],
    limit: usize,
) -> Result<Whole, Fault> {
    let range = KeyRange::starting_with(Bytes::from_static(prefix));
    let rows = transaction.scan(&range, limit).await?;
    Ok(Whole::new(rows, limit)?)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Chapter {
    pub version: Version,
    pub changes: Option<Bytes>,
}

impl Chapter {
    const REFRESH: Self = Self {
        version: Version(i64::MAX),
        changes: None,
    };
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Unreadable;

pub trait SettingsDesk: Records {
    type Edition;
    fn publish(&self, history: &[Chapter]) -> Result<Self::Edition, Fault>;
}

fn chapter(desk: &impl SettingsDesk, row: &Row) -> Result<Result<Chapter, Unreadable>, Fault> {
    let writer = Reader::new(&row.value).u64()?;
    let differs = (writer ^ desk.protocol()) & PROTOCOL != 0;
    match differs || desk.host().misbehaves(FORGET, Odds::Chance(RARELY)) {
        true => Ok(Err(Unreadable)),
        false => {
            let mut stamp = Reader::new(suffix(&row.key, SETTINGS_HISTORY)?);
            Ok(Ok(Chapter {
                version: stamp.array().map(i64::from_be_bytes).map(Version)?,
                changes: Some(row.value.clone()),
            }))
        }
    }
}

fn history(desk: &impl SettingsDesk, rows: &[Row]) -> Result<Vec<Chapter>, Fault> {
    let chapters: Result<Result<Vec<Chapter>, Unreadable>, Fault> =
        rows.iter().map(|row| chapter(desk, row)).collect();
    let chapters = chapters?.unwrap_or_else(|Unreadable| vec![Chapter::REFRESH]);
    let (first, later) = chapters.split_first().ok_or_else(|| {
        Refusal::contradiction("a versioned global configuration has at least one change")
    })?;
    let first = Chapter {
        changes: None,
        ..first.clone()
    };
    Ok([first].into_iter().chain(later.iter().cloned()).collect())
}

pub async fn watch_settings(desk: impl SettingsDesk) -> Result<(), Fault> {
    let vigil = Vigil {
        keys: vec![Bytes::from_static(SETTINGS_VERSION)],
        privileges: &[Privilege::SystemKeys, Privilege::FirstInLine],
        renewal: Renewal::Replacement,
    };
    let database = desk.database(Connection::Broadcast);
    database.discard_unbound(Dialect::ReadsItsWrites);
    vigil
        .keep_holding(
            &database,
            async |transaction, edition: &RefCell<Option<_>>| match transaction
                .get(SETTINGS_VERSION)
                .await?
            {
                None => Ok(()),
                Some(_) => {
                    let range = KeyRange::starting_with(Bytes::from_static(SETTINGS_HISTORY));
                    let rows = transaction.scan(&range, desk.row_limit()).await?;
                    edition.replace(Some(desk.publish(&history(&desk, &Vec::from(rows))?)?));
                    Ok(())
                }
            },
            |()| {},
        )
        .await
}
