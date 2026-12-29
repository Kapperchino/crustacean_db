use std::{ffi::CStr, iter::successors, ops::Deref};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange, selector::KeySelector, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Odds, Operation, Site},
};
use crustacean_storage::table::{Extent, Order};

use crate::{
    clock::{Clock, Wanted, admit},
    estate::Estate,
    history::{Entry, Snapshot},
    scan::Stored,
    seek::{Landing, Room, Seek},
    shard_assignment::Holding,
    window::{Change, Recent, Sighting, Window},
};

const SHORT_SEARCH: Site = Site {
    component: "storage cache search",
    number: 1,
};
const ROW_BYTES: i32 = 24;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Row {
    pub key: Bytes,
    pub value: Bytes,
}

impl Row {
    fn bytes(&self) -> i32 {
        ROW_BYTES + (self.key.len() + self.value.len()) as i32
    }
}

impl Stored for Row {
    fn key(&self) -> &[u8] {
        &self.key
    }

    fn value(&self) -> &[u8] {
        &self.value
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Allowance {
    pub rows: i32,
    pub bytes: i32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page {
    pub rows: Vec<Row>,
    pub extent: Extent,
    pub remaining: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SearchBytes {
    pub usual: i32,
    pub least: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tenure {
    Unassigned,
    Arriving,
    Readable,
}

impl From<Holding> for Tenure {
    fn from(holding: Holding) -> Self {
        match holding {
            Holding::Unassigned => Self::Unassigned,
            Holding::Arriving | Holding::MovingIn => Self::Arriving,
            Holding::Readable => Self::Readable,
        }
    }
}

pub fn tenure_of<H: Host, A, M>(ranges: &Estate<H, A, M>, key: &Bytes) -> Tenure {
    let lot = ranges.at(key);
    lot.map_or(Tenure::Unassigned, |lot| lot.shard.holding().into())
}

pub fn cached_around<H: Host, A, M>(
    ranges: &Estate<H, A, M>,
    start: &KeySelector,
) -> Result<KeyRange, Fault> {
    let first = ranges.starting(start);
    let tenure = first
        .as_ref()
        .map_or(Tenure::Unassigned, |lot| lot.shard.holding().into());
    tenure.readable()?;
    first
        .map(|lot| lot.range)
        .filter(|range| start.starts_within(range))
        .ok_or_else(|| Fault::violated("a selector starts within its range"))
}

impl Tenure {
    pub fn readable(self) -> Result<(), Fault> {
        match self {
            Self::Readable => Ok(()),
            Self::Arriving => Err(Fault::genuine(ErrorCode::FUTURE_VERSION)),
            Self::Unassigned => Err(Fault::genuine(ErrorCode::WRONG_SHARD_SERVER)),
        }
    }
}

pub trait Query: Clock {
    fn window(&self) -> impl Deref<Target = Window>;
    fn read_version(&self) -> Version;
    fn open(&self);
    fn turn(&self) -> Operation<()>;
    fn mark(&self, stage: &'static CStr);
    fn tally(&self, rows: usize, bytes: i64);
    fn refuse(&self, fault: Fault) -> Result<(), Fault>;
    fn close(&self);
}

pub trait ValueQuery: Query {
    fn tenure(&self, key: &Bytes) -> Tenure;
    fn answer(&self, value: Option<&Bytes>);
}

pub trait Searching: Query {
    fn search_bytes(&self) -> SearchBytes;
    fn cached_around(&self, selector: &KeySelector) -> Result<KeyRange, Fault>;
}

pub trait KeyQuery: Searching {
    fn answer(&self, key: &Bytes, offset: i32);
}

pub trait RangeQuery: Searching {
    fn report_failure(&self, fault: &Fault);
    fn answer(&self, page: &Page, version: Version);
    fn answer_empty(&self, version: Version);
}

#[derive(Clone, Debug)]
pub struct Selection {
    pub begin: KeySelector,
    pub end: KeySelector,
    pub allowance: Allowance,
}

struct Found {
    key: Bytes,
    offset: i32,
}

fn conclude(query: &impl Query, outcome: Result<(), Fault>) -> Result<(), Fault> {
    outcome.or_else(|fault| query.refuse(fault))?;
    query.close();
    Ok(())
}

async fn admitted(query: &impl Query) -> Result<Version, Fault> {
    let wanted = Wanted {
        committed: None,
        read: query.read_version(),
    };
    admit(query, wanted, None).await
}

pub async fn serve_value(query: impl ValueQuery, key: Bytes) -> Result<(), Fault> {
    query.open();
    let outcome = find_value(&query, &key).await;
    conclude(&query, outcome)
}

async fn find_value(query: &impl ValueQuery, key: &Bytes) -> Result<(), Fault> {
    query.turn().await?;
    query.mark(c"getValueQ.DoRead");
    let version = admitted(query).await?;
    query.mark(c"getValueQ.AfterVersion");
    query.tenure(key).readable()?;
    let value = match query.window().find(version, key) {
        Sighting::Value(value) => Some(value),
        Sighting::Cleared | Sighting::Unseen => None,
    };
    if let Some(value) = &value {
        query.tally(1, value.len() as i64);
    }
    query.mark(c"getValueQ.AfterRead");
    query.answer(value.as_ref());
    Ok(())
}

pub async fn serve_key(query: impl KeyQuery, selector: KeySelector) -> Result<(), Fault> {
    query.open();
    query.turn().await?;
    let outcome = find_key(&query, &selector).await;
    conclude(&query, outcome)
}

async fn find_key(query: &impl KeyQuery, selector: &KeySelector) -> Result<(), Fault> {
    let version = admitted(query).await?;
    let within = query.cached_around(selector)?;
    let found = search(query, version, &within, selector)?;
    query.tally(1, found.key.len() as i64);
    query.answer(&found.key, found.offset);
    Ok(())
}

pub async fn serve_range(query: impl RangeQuery, selection: Selection) -> Result<(), Fault> {
    query.open();
    query.turn().await?;
    let reading = Interruptible(Some(&query));
    let outcome = find_range(&query, &selection).await;
    reading.conclude();
    if let Err(fault) = &outcome {
        query.report_failure(fault);
    }
    conclude(&query, outcome)
}

struct Interruptible<'a, Q: RangeQuery>(Option<&'a Q>);

impl<Q: RangeQuery> Interruptible<'_, Q> {
    fn conclude(mut self) {
        self.0 = None;
    }
}

impl<Q: RangeQuery> Drop for Interruptible<'_, Q> {
    fn drop(&mut self) {
        if let Some(query) = self.0 {
            query.report_failure(&Fault::CANCELLED);
        }
    }
}

async fn find_range(query: &impl RangeQuery, selection: &Selection) -> Result<(), Fault> {
    let Selection {
        begin: first,
        end: last,
        allowance,
    } = selection;
    query.mark(c"storagecache.getKeyValues.Before");
    let version = admitted(query).await?;
    let within = query.cached_around(first)?;
    query.mark(c"storagecache.getKeyValues.AfterVersion");
    (last.starts_within(&within) || (last.is_exact() && last.key == *within.end()))
        .then_some(())
        .ok_or(Fault::genuine(ErrorCode::WRONG_SHARD_SERVER))?;
    let begin = search_unless_exact(query, version, &within, first)?;
    let end = search_unless_exact(query, version, &within, last)?;
    query.mark(c"storagecache.getKeyValues.AfterKeys");
    [&begin, &end]
        .iter()
        .all(|found| matches!(found.offset, 0 | 1))
        .then_some(())
        .ok_or(Fault::genuine(ErrorCode::WRONG_SHARD_SERVER))?;
    match KeyRange::new(begin.key, end.key) {
        Ok(range) if !range.is_empty() => {
            let page = read(&query.window().at(version), &range, *allowance)?;
            query.mark(c"storagecache.getKeyValues.AfterReadRange");
            check(query, &page, &range, *allowance)?;
            query.answer(&page, version);
            query.tally(
                page.rows.len(),
                i64::from(allowance.bytes) - i64::from(page.remaining),
            );
        }
        Ok(_) | Err(_) => {
            query.mark(c"storagecache.getKeyValues.Send");
            query.answer_empty(version);
        }
    }
    Ok(())
}

fn check(
    query: &impl RangeQuery,
    page: &Page,
    range: &KeyRange,
    allowance: Allowance,
) -> Result<(), Fault> {
    let is_sound = || {
        page.rows.len() <= allowance.rows.unsigned_abs() as usize
            && page.rows.iter().all(|row| range.contains(&row.key))
    };
    (!query.host().scrutinizes() || is_sound())
        .then_some(())
        .ok_or_else(|| Fault::violated("cached rows are within the range and the limit"))
}

fn search_unless_exact(
    query: &impl Searching,
    version: Version,
    within: &KeyRange,
    selector: &KeySelector,
) -> Result<Found, Fault> {
    match selector.is_exact() {
        true => Ok(Found {
            key: selector.key.clone(),
            offset: 0,
        }),
        false => search(query, version, within, selector),
    }
}

fn search(
    query: &impl Searching,
    version: Version,
    within: &KeyRange,
    selector: &KeySelector,
) -> Result<Found, Fault> {
    selector
        .starts_within(within)
        .then_some(())
        .ok_or_else(|| Fault::violated("a selector starts in the range it is resolved in"))?;
    let mut seek = Seek::new(selector.clone(), within.clone());
    let snapshot = query.window().at(version);
    let mut page = seek_page(&snapshot, &seek, first_bytes(query, &seek))?;
    let mut landing = seek.settle(&page.rows, page.extent);
    if landing == Landing::ReadAgain {
        page = seek_page(&snapshot, &seek, i32::MAX)?;
        landing = seek.settle(&page.rows, page.extent);
    }
    match landing {
        Landing::At(index) => Ok(Found {
            key: page.rows[index].key.clone(),
            offset: 0,
        }),
        Landing::Beyond { offset, from } => Ok(Found { key: from, offset }),
        Landing::ReadAgain => Err(Fault::violated("two reads settle a selector")),
    }
}

fn first_bytes(query: &impl Searching, seek: &Seek) -> i32 {
    let bytes = query.search_bytes();
    match seek.room() {
        Room::Unlimited => i32::MAX,
        Room::Limited if query.host().misbehaves(SHORT_SEARCH, Odds::Usual) => bytes.least,
        Room::Limited => bytes.usual,
    }
}

fn seek_page(snapshot: &Snapshot<Recent>, seek: &Seek, bytes: i32) -> Result<Page, Fault> {
    let rows = seek.rows() as i32;
    let rows = match seek.order() {
        Order::Ascending => rows,
        Order::Descending => -rows,
    };
    read(snapshot, seek.range(), Allowance { rows, bytes })
}

pub fn read(
    snapshot: &Snapshot<Recent>,
    range: &KeyRange,
    allowance: Allowance,
) -> Result<Page, Fault> {
    match allowance.rows >= 0 {
        true => Ok(read_forward(snapshot, range, allowance)),
        false => read_backward(snapshot, range, allowance),
    }
}

fn read_forward(snapshot: &Snapshot<Recent>, range: &KeyRange, allowance: Allowance) -> Page {
    let begin = snapshot
        .floor(range.begin())
        .and_then(|entry| entry.value().cleared_to().cloned())
        .filter(|cleared| cleared > range.begin())
        .unwrap_or_else(|| range.begin().clone());
    let mut left = allowance;
    let rows = successors(snapshot.ceiling(&begin), |entry| {
        snapshot.after(entry.key())
    })
    .take_while(|entry| entry.key() < range.end())
    .filter_map(|entry| row(&entry))
    .scan(&mut left, |left, row| {
        (left.rows > 0 && left.bytes > 0).then(|| {
            left.rows -= 1;
            left.bytes -= row.bytes();
            row
        })
    })
    .collect();
    Page {
        rows,
        extent: match left.rows == 0 || left.bytes <= 0 {
            true => Extent::Limited,
            false => Extent::Exhausted,
        },
        remaining: left.bytes,
    }
}

fn row(entry: &Entry<Recent>) -> Option<Row> {
    match &entry.value().change {
        Change::Set(value) => Some(Row {
            key: entry.key().clone(),
            value: value.clone(),
        }),
        Change::ClearTo(_) => None,
    }
}

fn read_backward(
    snapshot: &Snapshot<Recent>,
    range: &KeyRange,
    allowance: Allowance,
) -> Result<Page, Fault> {
    let before = |key: &Bytes| snapshot.before(key);
    let preceding = before(range.end());
    let last = match &preceding {
        Some(entry)
            if entry
                .value()
                .cleared_to()
                .is_some_and(|to| to >= range.end()) =>
        {
            before(entry.key())
        }
        Some(_) | None => preceding,
    };
    last.and_then(|entry| before(entry.key()))
        .is_none()
        .then_some(Page {
            rows: vec![],
            extent: match allowance.bytes <= 0 {
                true => Extent::Limited,
                false => Extent::Exhausted,
            },
            remaining: allowance.bytes,
        })
        .ok_or_else(|| Fault::violated("a backward read of a cache starts at its first entry"))
}
