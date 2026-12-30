use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_balancing::team::{Delivery, Distance, Freshness};
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_native_client::{
    granules::{
        Chunk, Directory, Extent, Listed, Lister, Listing, Reader, Request as Sought,
        granule_ranges, list_granules, read_granules,
    },
    journey::Shard,
};
use crustacean_native_network::{service::Interface, station::Native};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Hosted, Operation},
};
use crustacean_transport::station::Availability;
use crustacean_wire::{
    domain::Flag,
    interface::{
        blob_worker::BlobWorkerInterface,
        granules::{
            BlobGranuleChunk, BlobGranuleFileReply, BlobGranuleFileRequest,
            BlobGranuleLocationsReply, BlobGranuleLocationsRequest,
        },
    },
    uid::Uid,
};
use futures::{FutureExt, TryFutureExt, future::pending};

use crate::{
    attempt::Attempt,
    circle::{Circle, Council, Member, Weighed},
    message::LATEST,
    proxies::commit,
    tenant::Domain,
};

const GRANULE_FILES: u32 = 1;

impl Weighed for BlobGranuleLocationsReply {}
impl Weighed for BlobGranuleFileReply {}

fn shard(range: &KeyRange) -> Shard {
    Shard {
        begin: range.begin().clone(),
        end: range.end().clone(),
    }
}

fn range(Shard { begin, end }: &Shard) -> Result<KeyRange, Fault> {
    KeyRange::new(begin.clone(), end.clone()).map_err(Fault::genuine)
}

#[derive(Clone)]
struct Found {
    keys: Shard,
    worker: Uid,
}

struct Query {
    attempt: Rc<Attempt>,
    domain: Domain,
    keys: Shard,
    limit: i32,
    listing: Listing,
    reply: RefCell<Option<Rc<BlobGranuleLocationsReply>>>,
    found: RefCell<Vec<Found>>,
}

#[derive(Clone)]
struct Search(Rc<Query>);

impl Hosted for Search {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.attempt.database().host()
    }
}

impl Directory for Search {
    fn count_request(&self) {}

    fn count_answer(&self) {}

    fn proxies_changed(&self) -> Operation<()> {
        let database = self.0.attempt.database();
        database.proxies_changed().boxed_local()
    }

    fn ask(&self) -> Operation<()> {
        let query = self.0.clone();
        let attempt = &query.attempt;
        let proxies = attempt.database().proxies(attempt.options().generation);
        let known = attempt.has_version().then(|| attempt.known_version());
        let (keys, limit, span) = (query.keys.clone(), query.limit, attempt.span());
        let (tenant, listing) = (query.domain.info(), query.listing);
        let request = move |reply| BlobGranuleLocationsRequest {
            begin: keys.begin.clone(),
            end: Some(keys.end.clone()),
            limit,
            reverse: Flag::Off,
            reply,
            span: span.clone(),
            tenant: tenant.clone(),
            minimum_tenant_version: known.unwrap_or(LATEST),
            only_granules: Flag::from(listing == Listing::JustGranules),
        };
        async move {
            let proxies = match proxies {
                Some(proxies) => proxies,
                None => pending().await,
            };
            let bench = &proxies.commit;
            let asked = bench.ask(commit::GRANULES, Delivery::AtLeastOnce, request);
            query.reply.replace(Some(asked.await?));
            Ok(())
        }
        .boxed_local()
    }

    fn listed(&self) -> Listed {
        let (reply, domain) = (self.0.reply.borrow(), &self.0.domain);
        let granules = reply.iter().flat_map(|reply| &reply.granules);
        Listed {
            granules: granules
                .map(|granule| Shard {
                    begin: domain.first_within(granule.range.begin().clone()),
                    end: domain.end_within(granule.range.end().clone()),
                })
                .collect(),
            more: reply.as_ref().is_some_and(|reply| reply.more == Flag::On),
        }
    }

    fn keep(&self, granule: usize, keys: &Shard) {
        let reply = self.0.reply.borrow();
        let owner = reply.as_ref().and_then(|reply| reply.granules.get(granule));
        let found = owner.map(|owner| Found {
            keys: keys.clone(),
            worker: owner.worker,
        });
        self.0.found.borrow_mut().extend(found);
    }
}

struct Map {
    found: Vec<Found>,
    workers: Vec<BlobWorkerInterface>,
    more: Flag,
}

impl Map {
    async fn draw(
        attempt: Rc<Attempt>,
        domain: Domain,
        keys: Shard,
        limit: i32,
        listing: Listing,
    ) -> Result<Self, Fault> {
        let search = Search(Rc::new(Query {
            attempt,
            domain,
            keys: keys.clone(),
            limit,
            listing,
            reply: RefCell::default(),
            found: RefCell::default(),
        }));
        list_granules(search.clone(), keys, listing).await?;
        let reply = search.0.reply.take().ok_or(Fault::INTERNAL)?;
        Ok(Self {
            found: search.0.found.take(),
            workers: reply.workers.clone(),
            more: reply.more,
        })
    }

    fn listed(&self) -> Listed {
        let granules = self.found.iter().map(|found| found.keys.clone());
        Listed {
            granules: granules.collect(),
            more: self.more == Flag::On,
        }
    }
}

#[derive(Clone)]
struct Surveyor {
    attempt: Rc<Attempt>,
    domain: Domain,
}

impl Hosted for Surveyor {
    type Host = Native;

    fn host(&self) -> &Native {
        self.attempt.database().host()
    }
}

impl Lister for Surveyor {
    fn tenant_ready(&self) -> Option<Operation<()>> {
        None
    }

    fn locate(&self, keys: &Shard, limit: i32) -> Operation<Listed> {
        let (attempt, keys) = (self.attempt.clone(), keys.clone());
        let map = Map::draw(
            attempt,
            self.domain.clone(),
            keys,
            limit,
            Listing::JustGranules,
        );
        map.map_ok(|map| map.listed()).boxed_local()
    }
}

pub async fn granules(
    attempt: Rc<Attempt>,
    keys: KeyRange,
    limit: i32,
) -> Result<Vec<KeyRange>, Fault> {
    let domain = attempt.domain().await?;
    let surveyor = Surveyor { attempt, domain };
    let found = granule_ranges(surveyor, shard(&keys), limit).await?;
    found.iter().map(range).collect()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Window {
    pub begin: Version,
    pub end: Option<Version>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Haul {
    pub chunks: Vec<BlobGranuleChunk>,
    pub version: Version,
}

struct Round {
    attempt: Rc<Attempt>,
    domain: Domain,
    keys: Shard,
    begin: Version,
    summarize: Flag,
    version: Cell<Version>,
    found: RefCell<Vec<Found>>,
    workers: RefCell<HashMap<Uid, BlobWorkerInterface>>,
    circle: RefCell<Option<Rc<Circle>>>,
    reply: RefCell<Option<Rc<BlobGranuleFileReply>>>,
    chunks: RefCell<Vec<BlobGranuleChunk>>,
}

#[derive(Clone)]
struct Collector(Rc<Round>);

impl Hosted for Collector {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.attempt.database().host()
    }
}

impl Reader for Collector {
    fn read_version(&self) -> Operation<i64> {
        let version = self.0.attempt.await_version();
        version.map_ok(|version| version.0).boxed_local()
    }

    fn adopt_version(&self, version: i64) {
        self.0.version.set(Version(version));
    }

    fn tenant_ready(&self) -> Option<Operation<()>> {
        None
    }

    fn tenant_prefix(&self) -> Option<Bytes> {
        match &self.0.domain {
            Domain::Cluster => None,
            tenant => Some(tenant.prefix()),
        }
    }

    fn locate(&self) -> Operation<Listed> {
        let round = self.0.clone();
        async move {
            let (attempt, keys) = (round.attempt.clone(), round.keys.clone());
            let most = round.attempt.database().tuning().most_granules;
            let (limit, listing) = (most as i32, Listing::WithWorkers);
            let map = Map::draw(attempt, round.domain.clone(), keys, limit, listing).await?;
            let listed = map.listed();
            let workers = map.workers.into_iter().map(|worker| (worker.id, worker));
            round.workers.replace(workers.collect());
            round.found.replace(map.found);
            Ok(listed)
        }
        .boxed_local()
    }

    fn refuse_mapping(&self) {
        let event = Event::new(Severity::Warning, c"BGMappingTooLarge").unnamed();
        self.report(event.detail(
            c"Max",
            self.0.attempt.database().tuning().most_granules as i64,
        ));
    }

    fn select_worker(&self, granule: usize) -> Result<(), Fault> {
        let round = &self.0;
        let worker = round.found.borrow().get(granule).map(|found| found.worker);
        let workers = round.workers.borrow();
        let worker = worker.and_then(|worker| workers.get(&worker));
        let worker = worker.ok_or_else(|| Fault::violated("the worker of a granule is known"))?;
        let network = round.attempt.database().network();
        let place = self.host().place(&worker.wait_failure);
        let member = Member {
            interface: Rc::new(Interface::at(network, place)),
            distance: Distance::Distant,
        };
        let circle = Circle::of(
            self.host(),
            vec![member],
            Freshness::AlwaysFresh,
            round.attempt.database().tuning().balancing,
        );
        round.circle.replace(Some(Rc::new(circle)));
        Ok(())
    }

    fn is_calm(&self) -> bool {
        false
    }

    fn count_workers(&self) -> usize {
        self.0.workers.borrow().len()
    }

    fn mistake_worker(&self, _: usize) {}

    fn ask(&self, keys: &Shard) -> Operation<Vec<Chunk>> {
        let (round, keys) = (self.0.clone(), range(keys));
        async move {
            let (keys, tenant) = (keys?, round.domain.info());
            let circle = round.circle.borrow().clone().ok_or(Fault::INTERNAL)?;
            let (begin_version, read_version) = (round.begin, round.version.get());
            let summarize = round.summarize;
            let council =
                Council::new(circle, GRANULE_FILES, move |reply| BlobGranuleFileRequest {
                    range: keys.clone(),
                    begin_version,
                    read_version,
                    can_collapse_begin: Flag::On,
                    tenant: tenant.clone(),
                    summarize,
                    reply,
                });
            let reply = council.balanced(None).await?;
            let chunks = reply.chunks.iter().map(|chunk| Chunk {
                keys: shard(&chunk.range),
                prefix: chunk.tenant_prefix.clone(),
            });
            let chunks = chunks.collect();
            round.reply.replace(Some(reply));
            Ok(chunks)
        }
        .boxed_local()
    }

    fn worker_failed(&self) -> Operation<()> {
        let network = self.0.attempt.database().network();
        let circle = self.0.circle.borrow();
        let members = circle.iter().flat_map(|circle| circle.members());
        let mut endpoints =
            members.map(|member| member.interface.channel(GRANULE_FILES).endpoint());
        let failures = network.failures().clone();
        match endpoints.next() {
            Some(endpoint) => failures.until(endpoint, Availability::Failed).boxed_local(),
            None => pending().boxed_local(),
        }
    }

    fn gather(&self, chunk: usize, superseded: usize) {
        let reply = self.0.reply.borrow();
        let chunk = reply.as_ref().and_then(|reply| reply.chunks.get(chunk));
        let mut chunks = self.0.chunks.borrow_mut();
        let left = chunks.len() - superseded;
        chunks.truncate(left);
        chunks.extend(chunk.cloned());
    }

    fn conclude(&self, _: f64) {}
}

pub async fn collect(
    attempt: Rc<Attempt>,
    keys: KeyRange,
    window: Window,
    extent: Extent,
) -> Result<Haul, Fault> {
    let domain = attempt.domain().await?;
    let most = attempt.database().tuning().most_granules;
    let collector = Collector(Rc::new(Round {
        attempt,
        domain,
        keys: shard(&keys),
        begin: window.begin,
        summarize: Flag::from(extent != Extent::Everything),
        version: Cell::default(),
        found: RefCell::default(),
        workers: RefCell::default(),
        circle: RefCell::default(),
        reply: RefCell::default(),
        chunks: RefCell::default(),
    }));
    let sought = Sought {
        keys: shard(&keys),
        version: window.end.map(|version| version.0),
        extent,
        most_granules: most,
    };
    read_granules(collector.clone(), sought).await?;
    Ok(Haul {
        chunks: collector.0.chunks.take(),
        version: collector.0.version.get(),
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Summary {
    pub keys: KeyRange,
    pub snapshot_version: Version,
    pub snapshot_bytes: i64,
    pub delta_version: Version,
    pub delta_bytes: i64,
}

impl Summary {
    fn of(domain: &Domain, chunk: &BlobGranuleChunk) -> Result<Self, Fault> {
        let snapshot = chunk.snapshot_file.as_ref();
        let snapshot = snapshot.ok_or_else(|| Fault::violated("a summary has a snapshot file"))?;
        let bare = |key: &Bytes| key.slice(domain.prefix().len().min(key.len())..);
        let (begin, end) = (bare(chunk.range.begin()), bare(chunk.range.end()));
        Ok(Self {
            keys: KeyRange::new(begin, end).map_err(Fault::genuine)?,
            snapshot_version: chunk.snapshot_version,
            snapshot_bytes: snapshot.length,
            delta_version: chunk.included_version,
            delta_bytes: chunk.delta_files.iter().map(|file| file.length).sum(),
        })
    }
}

pub async fn summaries(
    attempt: Rc<Attempt>,
    keys: KeyRange,
    version: Option<Version>,
    limit: usize,
) -> Result<Vec<Summary>, Fault> {
    let domain = attempt.domain().await?;
    let window = Window {
        begin: Version(0),
        end: version,
    };
    let haul = collect(attempt, keys, window, Extent::Summaries(limit)).await?;
    let summaries = haul.chunks.iter().map(|chunk| Summary::of(&domain, chunk));
    summaries.collect()
}
