use std::collections::HashSet;

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, successor},
};
use crustacean_runtime::{
    assertion::asserting,
    event::Reporter,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::{FutureExt, future::try_join_all};

use crate::{
    fields::Fields,
    proxy::{Guest, Membership, Meter, Proxy, Tuning, since},
    queries::{Direction, Question, Rules, Service, Trouble, Wish},
    system::{BLOB_WORKERS, DATABASE_END},
    uid::Uid,
    world::Row,
};

const FEWEST_BOUNDARIES: i32 = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Purpose {
    Reading,
    Outlining,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Extent {
    Everything,
    Part,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Boundaries {
    pub rows: Vec<Row>,
    pub extent: Extent,
}

pub trait GranuleMap: 'static {
    fn open(&self);
    fn boundaries(&self, keys: &KeyRange, limit: i32, purpose: Purpose) -> Operation<Boundaries>;
    fn worker(&self, key: &[u8]) -> Operation<Option<Bytes>>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Granule {
    pub begin: Bytes,
    pub end: Bytes,
    pub worker: Uid,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Granules {
    pub found: Vec<Granule>,
    pub workers: Vec<Uid>,
    pub extent: Extent,
}

pub trait GranuleQuery: Question {
    fn wish(&self) -> &Wish;
    fn purpose(&self) -> Purpose;
    fn answer(self, granules: Granules);
}

pub trait GranuleDesk: Proxy {
    type Query: GranuleQuery;
    type Map: GranuleMap;

    fn next_granule_query(&self) -> Operation<Self::Query>;
    fn closed_map(&self) -> Self::Map;
    fn knows_worker(&self, id: Uid) -> bool;
    fn meet_worker(&self, listing: &[u8]) -> Result<(), Fault>;
}

impl Granule {
    fn between(begin: &Row, end: &Row, purpose: Purpose) -> Result<Option<Self>, Fault> {
        let unreadable = Fault::genuine(ErrorCode::BLOB_GRANULE_TRANSACTION_TOO_OLD);
        let worker = Some(&begin.value)
            .filter(|value| !value.is_empty())
            .map(|value| Uid::from(Fields::versioned(value).take()));
        match (worker, purpose) {
            (None, Purpose::Outlining) => Ok(None),
            (None, Purpose::Reading) => Err(unreadable),
            (Some(worker), Purpose::Reading) if worker == Uid::default() => Err(unreadable),
            (Some(worker), _) => Ok(Some(Self {
                begin: begin.key.clone(),
                end: end.key.clone(),
                worker: match purpose {
                    Purpose::Reading => worker,
                    Purpose::Outlining => Uid::default(),
                },
            })),
        }
    }
}

fn supported(wish: &Wish) -> Option<KeyRange> {
    let tenant = wish
        .tenant
        .map_or_else(Bytes::new, |id| Bytes::copy_from_slice(&id.to_be_bytes()));
    let end = match &wish.end {
        Some(end) => Some(end.clone()).filter(|end| *end > wish.begin),
        None if wish.begin == DATABASE_END => Some(wish.begin.clone()),
        None => Some(successor(&wish.begin)),
    };
    end.filter(|_| wish.direction == Direction::Upwards)
        .and_then(|end| KeyRange::new(wish.begin.clone(), end).ok())
        .map(|keys| keys.prefixed(&tenant))
}

async fn find<P: GranuleDesk>(
    proxy: &P,
    map: &P::Map,
    query: &P::Query,
    keys: &KeyRange,
) -> Result<Granules, Fault> {
    let purpose = query.purpose();
    let asked = query.wish().limit.min(proxy.tuning().granule_limit);
    let limit = FEWEST_BOUNDARIES.max(asked + 1);
    let Boundaries { rows, extent } = map.boundaries(keys, limit, purpose).await?;
    let rows = Some(rows)
        .filter(|rows| rows.len() != 1)
        .ok_or_else(|| Fault::violated("a granule has two boundaries"))?;
    let (mut found, mut workers, mut lookups) = (Vec::new(), Vec::new(), Vec::new());
    let mut met = HashSet::new();
    rows.windows(2).try_for_each(|pair| {
        let granule = Granule::between(&pair[0], &pair[1], purpose)?;
        let worker = granule
            .as_ref()
            .map(|granule| granule.worker)
            .filter(|worker| *worker != Uid::default() && met.insert(*worker));
        lookups.extend(
            worker
                .filter(|worker| !proxy.knows_worker(*worker))
                .map(|worker| map.worker(&[BLOB_WORKERS, &worker.encoded()].concat())),
        );
        workers.extend(worker);
        found.extend(granule);
        Ok(())
    })?;
    try_join_all(lookups)
        .await?
        .into_iter()
        .try_for_each(|listing| {
            let gone = Fault::genuine(ErrorCode::BLOB_GRANULE_REQUEST_FAILED);
            proxy.meet_worker(&listing.ok_or(gone)?)
        })?;
    Ok(Granules {
        found,
        workers,
        extent,
    })
}

async fn look_up<P: GranuleDesk>(
    proxy: &P,
    map: &P::Map,
    query: &P::Query,
    keys: KeyRange,
) -> Result<Result<Granules, Fault>, Fault> {
    proxy.ready().await?;
    let wish = query.wish();
    let guest = Guest {
        tenant: wish.tenant,
        since: since(proxy, wish.since),
        purpose: "GetBlobGranuleLocation",
    };
    proxy.host().pause(0.0, Priority::DEFAULT_ENDPOINT).await?;
    match guest.admitted(proxy).await? {
        Membership::Stranger => Ok(Err(Fault::genuine(ErrorCode::TENANT_NOT_FOUND))),
        Membership::Member => {
            let keys = Some(keys)
                .filter(|keys| !keys.is_empty())
                .ok_or_else(|| Fault::violated("the keys of a granule query are not empty"))?;
            map.open();
            Ok(asserting(find(proxy, map, query, &keys)).await)
        }
    }
}

async fn answer<P: GranuleDesk>(proxy: P, query: P::Query) -> Result<(), Fault> {
    let map = proxy.closed_map();
    let found = match supported(query.wish()) {
        Some(keys) => look_up(&proxy, &map, &query, keys).await?,
        None => Err(Fault::genuine(ErrorCode::UNSUPPORTED_OPERATION)),
    };
    proxy.count(Meter::GranulesAnswered);
    match found {
        Ok(granules) => query.answer(granules),
        Err(fault) => query.refuse(fault),
    }
    Ok(())
}

pub struct GranuleService;

impl<P: GranuleDesk> Service<P> for GranuleService {
    type Question = P::Query;

    const RULES: Rules = Rules {
        asked: Meter::GranulesAsked,
        answered: Meter::GranulesAnswered,
        refused: Meter::GranulesRefused,
        trouble: Trouble::WhileUnhurried,
        line: 2929,
        probability: 0.0001,
        overflow: c"ProxyBGLocationRequestThresholdExceeded",
        reporter: Reporter::Host,
    };

    fn capacity(tuning: &Tuning) -> i64 {
        tuning.granules_waiting
    }

    fn next(proxy: &P) -> Operation<P::Query> {
        proxy.next_granule_query()
    }

    fn answer(proxy: P, query: P::Query) -> Operation<()> {
        answer(proxy, query).boxed_local()
    }
}
