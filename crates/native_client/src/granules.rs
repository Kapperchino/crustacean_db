use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    coded,
    fault::Fault,
    host::{Host, Odds, Operation, Site},
    priority::Priority,
};
use futures::{
    FutureExt, TryFutureExt,
    future::{Either, select},
};

use crate::{journey::Shard, race::choose};

const MISPLACED: Site = Site {
    component: "NativeAPI.actor.cpp",
    number: 1,
};
const SHORT_LISTING: Site = Site {
    component: "NativeAPI.actor.cpp",
    number: 2,
};
const RARELY: Odds = Odds::Chance(0.01);
const MOST_AT_ONCE: i32 = 1000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Listed {
    pub granules: Vec<Shard>,
    pub more: bool,
}

coded!(Listed { granules, more });

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Listing {
    WithWorkers,
    JustGranules,
}

pub trait Directory: Host {
    fn count_request(&self);
    fn count_answer(&self);
    fn proxies_changed(&self) -> Operation<()>;
    fn ask(&self) -> Operation<()>;
    fn listed(&self) -> Listed;
    fn keep(&self, granule: usize, keys: &Shard);
}

fn shared(granule: &Shard, keys: &Shard) -> Shard {
    let begin = granule.begin.clone().max(keys.begin.clone());
    let end = granule.end.clone().min(keys.end.clone());
    match end < begin {
        true => Shard {
            begin: Bytes::new(),
            end: Bytes::new(),
        },
        false => Shard { begin, end },
    }
}

async fn listing_from_proxies(directory: &impl Directory) -> Result<Listed, Fault> {
    let mut listed = None;
    while listed.is_none() {
        directory.count_request();
        let changed = directory.proxies_changed();
        listed = match select(changed, directory.ask()).await {
            Either::Left((changed, _)) => changed.map(|()| None),
            Either::Right((answered, _)) => answered.map(|()| {
                directory.count_answer();
                Some(directory.listed())
            }),
        }?;
    }
    listed.ok_or(Fault::INTERNAL)
}

pub async fn list_granules(
    directory: impl Directory,
    keys: Shard,
    listing: Listing,
) -> Result<(), Fault> {
    let Listed { granules, more } = listing_from_proxies(&directory).await?;
    (!granules.is_empty() || (listing == Listing::JustGranules && !more))
        .then_some(())
        .ok_or_else(|| Fault::violated("a listing with workers or with more has a granule"))?;
    for (at, granule) in granules.iter().enumerate() {
        match listing {
            Listing::JustGranules => directory.keep(at, granule),
            Listing::WithWorkers => directory.keep(at, &shared(granule, &keys)),
        }
        if let Some(turn) = directory.give_way(Priority::DEFAULT_YIELD) {
            turn.await?;
        }
    }
    Ok(())
}

pub trait Lister: Host {
    fn tenant_ready(&self) -> Option<Operation<()>>;
    fn locate(&self, keys: &Shard, limit: i32) -> Operation<Listed>;
}

fn amount_to_list(host: &impl Host, limit: i32, found: usize) -> i32 {
    let remaining = limit.saturating_sub(found as i32).max(0).saturating_add(1);
    let remaining = remaining.min(MOST_AT_ONCE);
    match host.misbehaves(SHORT_LISTING, RARELY) {
        true => remaining.min(host.between(1..10) as i32),
        false => remaining,
    }
}

fn room_for_granules(limit: i32, found: usize) -> usize {
    usize::try_from(limit)
        .ok()
        .and_then(|limit| limit.checked_sub(found))
        .filter(|room| *room > 0)
        .unwrap_or(usize::MAX)
}

pub async fn granule_ranges(
    lister: impl Lister,
    keys: Shard,
    limit: i32,
) -> Result<Vec<Shard>, Fault> {
    if let Some(ready) = lister.tenant_ready() {
        ready.await?;
    }
    let mut left = Some(keys);
    let mut found: Vec<Shard> = Vec::new();
    while let Some(keys) = left {
        let amount = amount_to_list(&lister, limit, found.len());
        let Listed { granules, more } = lister.locate(&keys, amount).await?;
        let room = room_for_granules(limit, found.len());
        for granule in granules.into_iter().take(room) {
            let is_ordered = found.last().is_none_or(|last| last.end <= granule.end);
            is_ordered
                .then_some(())
                .ok_or_else(|| Fault::violated("listed granules are ordered"))?;
            found.push(granule);
        }
        left = match more && found.len() as i32 != limit {
            true => found.last().map(|last| Shard {
                begin: last.end.clone(),
                end: keys.end,
            }),
            false => None,
        };
    }
    Ok(found)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Chunk {
    pub keys: Shard,
    pub prefix: Option<Bytes>,
}

coded!(Chunk { keys, prefix });

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Extent {
    Everything,
    Summaries(usize),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fullness {
    Open,
    Full,
}

pub struct Harvest {
    left: Shard,
    extent: Extent,
    kept: Vec<Shard>,
}

impl Harvest {
    pub fn new(keys: Shard, extent: Extent) -> Self {
        Self {
            left: keys,
            extent,
            kept: Vec::new(),
        }
    }

    pub fn portion(&self, granule: &Shard) -> Option<Shard> {
        (granule.end > self.left.begin).then(|| Shard {
            begin: granule.begin.clone().max(self.left.begin.clone()),
            end: granule.end.clone().min(self.left.end.clone()),
        })
    }

    pub fn fullness(&self) -> Fullness {
        match self.extent {
            Extent::Summaries(most) if self.kept.len() == most => Fullness::Full,
            _ => Fullness::Open,
        }
    }

    pub fn gather(&mut self, chunk: &Chunk) -> Result<usize, Fault> {
        let Chunk { keys, prefix } = chunk;
        let overlap = self.kept.last().filter(|last| last.end != keys.begin);
        overlap
            .is_none_or(|last| last.end > keys.begin && last.end <= keys.end)
            .then_some(())
            .ok_or_else(|| Fault::violated("a chunk follows or replaces the chunks before it"))?;
        let superseded = match overlap {
            None => 0,
            Some(_) => {
                let is_replaced = |kept: &&Shard| kept.begin >= keys.begin;
                self.kept.iter().rev().take_while(is_replaced).count()
            }
        };
        self.kept.truncate(self.kept.len() - superseded);
        self.kept
            .last()
            .is_none_or(|last| last.end == keys.begin)
            .then_some(())
            .ok_or_else(|| {
                Fault::violated("the chunks that stay end where the new chunk begins")
            })?;
        self.kept.push(keys.clone());
        let prefix = prefix.as_ref().map_or(0, Bytes::len);
        let reached = keys.end.slice(prefix.min(keys.end.len())..);
        self.left.begin = reached.min(self.left.end.clone());
        Ok(superseded)
    }
}

pub trait Reader: Host {
    fn read_version(&self) -> Operation<i64>;
    fn adopt_version(&self, version: i64);
    fn tenant_ready(&self) -> Option<Operation<()>>;
    fn tenant_prefix(&self) -> Option<Bytes>;
    fn locate(&self) -> Operation<Listed>;
    fn refuse_mapping(&self);
    fn select_worker(&self, granule: usize) -> Result<(), Fault>;
    fn is_calm(&self) -> bool;
    fn count_workers(&self) -> usize;
    fn mistake_worker(&self, worker: usize);
    fn ask(&self, keys: &Shard) -> Operation<Vec<Chunk>>;
    fn worker_failed(&self) -> Operation<()>;
    fn gather(&self, chunk: usize, superseded: usize);
    fn conclude(&self, elapsed: f64);
}

pub struct Request {
    pub keys: Shard,
    pub version: Option<i64>,
    pub extent: Extent,
    pub most_granules: usize,
}

pub async fn read_granules(reader: impl Reader, request: Request) -> Result<(), Fault> {
    let started = reader.now();
    let version = match request.version {
        Some(version) => version,
        None => reader.read_version().await?,
    };
    reader.adopt_version(version);
    if let Some(ready) = reader.tenant_ready() {
        ready.await?;
    }
    let granules = mapping(&reader, &request).await?;
    let mut harvest = Harvest::new(request.keys, request.extent);
    let mut left = granules.iter().enumerate();
    let mut fullness = Fullness::Open;
    while let (Fullness::Open, Some((at, granule))) = (fullness, left.next()) {
        if let Some(keys) = harvest.portion(granule) {
            reader.select_worker(at)?;
            perhaps_mistake_worker(&reader);
            fullness = read_granule(&reader, &mut harvest, &keys)
                .await
                .map_err(as_request_fault)?;
        }
    }
    reader.conclude(reader.now() - started);
    Ok(())
}

async fn mapping(reader: &impl Reader, request: &Request) -> Result<Vec<Shard>, Fault> {
    let Listed { granules, more } = reader.locate().await?;
    let keys = &request.keys;
    match (granules.first(), granules.last()) {
        (Some(first), Some(last)) => {
            (first.begin <= keys.begin)
                .then_some(())
                .ok_or_else(|| Fault::violated("the mapping covers the first key"))?;
            (more == (last.end < keys.end))
                .then_some(())
                .ok_or_else(|| Fault::violated("a mapping that ends early has more"))
        }
        _ => Err(Fault::genuine(ErrorCode::BLOB_GRANULE_TRANSACTION_TOO_OLD)),
    }?;
    match more {
        true => {
            reader.refuse_mapping();
            Err(Fault::genuine(ErrorCode::UNSUPPORTED_OPERATION))
        }
        false => (granules.len() <= request.most_granules)
            .then_some(())
            .ok_or_else(|| Fault::violated("a mapping keeps to its limit"))
            .map(|()| granules),
    }
}

fn perhaps_mistake_worker(reader: &impl Reader) {
    if reader.is_calm() && reader.misbehaves(MISPLACED, RARELY) {
        let worker = reader.between(0..reader.count_workers() as i64);
        reader.mistake_worker(worker as usize);
    }
}

fn as_request_fault(fault: Fault) -> Fault {
    match fault.code {
        ErrorCode::WRONG_SHARD_SERVER | ErrorCode::CONNECTION_FAILED => {
            Fault::genuine(ErrorCode::BLOB_GRANULE_REQUEST_FAILED)
        }
        _ => fault,
    }
}

async fn read_granule(
    reader: &impl Reader,
    harvest: &mut Harvest,
    keys: &Shard,
) -> Result<Fullness, Fault> {
    let lost = Err(Fault::genuine(ErrorCode::CONNECTION_FAILED));
    let worker_lost = || {
        let failed = reader.worker_failed();
        failed.and_then(async move |()| lost).boxed_local()
    };
    let chunks = choose(reader.ask(keys), worker_lost).await?;
    (!chunks.is_empty())
        .then_some(())
        .ok_or_else(|| Fault::violated("a granule has a chunk"))?;
    let prefix = reader.tenant_prefix();
    let mut left = chunks.iter().enumerate();
    let mut fullness = Fullness::Open;
    while let (Fullness::Open, Some((at, chunk))) = (fullness, left.next()) {
        (chunk.prefix == prefix)
            .then_some(())
            .ok_or_else(|| Fault::violated("a chunk belongs to the tenant"))?;
        reader.gather(at, harvest.gather(chunk)?);
        fullness = harvest.fullness();
    }
    Ok(fullness)
}
