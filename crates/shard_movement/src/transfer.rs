use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Odds, Operation, Site},
    priority::Priority,
};
use futures::{
    FutureExt,
    future::{Either, join_all, select, try_join_all},
};

use crate::{
    database::{Blank, Database, Dialect, Privilege, Retrying, Transaction},
    identity::Id,
    jobs::Job,
    lease::Intent,
    mover::{
        Interval, Mover, Readiness, Shipment, Stage, listings, narrated, shard_ready,
        start_attempt, tag_book, warn_when_slow,
    },
    partition::span,
    placement::{Holding, Placement},
    queue::whole,
    reasons::{SERVER_REMOVED, TIMED_OUT},
    region_map::{Region, RegionMap, Rewrite, covered, uniform},
};

const SLOW_FETCH: Site = Site {
    component: "MoveKeys",
    number: 1,
};

pub type Assignment = futures::future::LocalBoxFuture<'static, Result<Rewrite, Fault>>;

#[derive(Default)]
struct Launched {
    batches: usize,
    shards: usize,
    most_tries: usize,
}

struct Batch {
    reached: Bytes,
    shards: usize,
}

pub fn holding(
    transaction: &impl Transaction,
    server: Id,
    keys: &KeyRange,
    holding: Holding,
) -> Assignment {
    RegionMap::server_keys(server)
        .assign(
            transaction.clone(),
            keys.clone(),
            whole(),
            uniform(keys, holding.encode()),
        )
        .boxed_local()
}

fn gaps(keys: &KeyRange, kept: &[KeyRange]) -> Vec<KeyRange> {
    let begins = [keys.begin()]
        .into_iter()
        .chain(kept.iter().map(KeyRange::end));
    let ends = kept.iter().map(KeyRange::begin).chain([keys.end()]);
    begins
        .zip(ends)
        .filter(|(begin, end)| begin < end)
        .map(|(begin, end)| span(begin, end))
        .collect()
}

pub fn serving<M: Mover>(
    mover: &M,
    server: &M::Server,
    keys: &KeyRange,
    least: Version,
) -> impl Future<Output = bool> + use<M> {
    mover
        .probe(server, keys)
        .map(move |version| matches!(version, Ok(Some(version)) if version >= least))
}

struct Recruiting {
    healthy: usize,
    most: usize,
    version: Version,
}

async fn added_sources<M: Mover>(
    mover: &M,
    keys: KeyRange,
    sources: Vec<M::Server>,
    destinations: Vec<M::Server>,
    goal: &Recruiting,
) -> Vec<Id> {
    match sources.len() >= goal.most {
        true => Vec::new(),
        false => {
            let anything = Version(0);
            let held = join_all(
                sources
                    .iter()
                    .map(|server| serving(mover, server, &keys, anything)),
            );
            let fetched = join_all(
                destinations
                    .iter()
                    .map(|server| serving(mover, server, &keys, goal.version)),
            );
            let (held, fetched) = futures::join!(held, fetched);
            let healthy = held.into_iter().filter(|serving| *serving).count();
            let room = goal.most - sources.len();
            let wanted = match goal.healthy.checked_sub(healthy) {
                Some(missing) => missing.min(room),
                None => usize::MAX,
            };
            destinations
                .iter()
                .zip(fetched)
                .filter(|(_, serving)| *serving)
                .map(|(server, _)| mover.server_id(server))
                .take(wanted)
                .collect()
        }
    }
}

struct Launch<M: Mover> {
    mover: M,
    order: Shipment,
    transaction: RefCell<Option<<M::Database as Database>::Transaction>>,
}

impl<M: Mover> Launch<M> {
    async fn added(
        &self,
        transaction: &impl Transaction,
        regions: &[Region],
    ) -> Result<Vec<Vec<Id>>, Fault> {
        let mover = &self.mover;
        let book = tag_book(mover, transaction).await?;
        let placements = regions.iter().map(|region| book.decode(&region.value));
        let placements: Vec<Placement> = placements.collect::<Result<_, _>>()?;
        let mut wanted = Vec::new();
        let mut known = BTreeMap::new();
        placements.iter().for_each(|placement| {
            let servers = placement.sources.iter().chain(&placement.destinations);
            servers.for_each(|server| {
                if let Entry::Vacant(vacant) = known.entry(*server) {
                    vacant.insert(wanted.len());
                    wanted.push(*server);
                }
            });
        });
        let servers: Vec<M::Server> = listings(transaction, wanted)
            .await?
            .iter()
            .map(|listing| {
                let server = mover.server(listing.as_ref().expect("placed servers are listed"))?;
                mover.database().spend(Blank::Server);
                Ok(server)
            })
            .collect::<Result<_, _>>()?;
        let goal = Recruiting {
            healthy: self.order.team.len(),
            most: (mover.rules().added_sources * self.order.team.len() as f64) as usize,
            version: transaction.read_version().await?,
        };
        let interface = |id: &Id| servers[known[id]].clone();
        let checks = regions.iter().zip(&placements).map(|(region, placement)| {
            let Placement {
                sources,
                destinations,
                ..
            } = placement;
            let fresh = destinations.iter().filter(|id| !sources.contains(id));
            added_sources(
                mover,
                region.keys.clone(),
                sources.iter().map(interface).collect(),
                fresh.map(interface).collect(),
                &goal,
            )
        });
        let checks: Vec<_> = checks.collect();
        drop(servers);
        Ok(join_all(checks).await)
    }

    async fn batch(
        &self,
        transaction: &<M::Database as Database>::Transaction,
        begin: &Bytes,
        twins: &mut Twins,
    ) -> Result<Batch, Fault> {
        let (mover, order) = (&self.mover, &self.order);
        start_attempt(transaction);
        order.lease.hold(mover, transaction, Intent::Change).await?;
        twins.load(mover, transaction).await?;
        let listed = listings(transaction, order.team.iter().copied()).await?;
        listed
            .iter()
            .all(Option::is_some)
            .then_some(())
            .ok_or(Fault::genuine(SERVER_REMOVED))?;
        let map = RegionMap::key_servers();
        let rest = order.keys.since(begin);
        let regions = map
            .read(transaction, &rest, mover.rules().portion())
            .await?;
        let keys = covered(&regions);
        let book = tag_book(mover, transaction).await?;
        let added = self.added(transaction, &regions).await?;
        let direct = transaction.direct();
        let mut kept: BTreeMap<Id, Vec<KeyRange>> = BTreeMap::new();
        let mut replaced = BTreeSet::new();
        for (region, added) in regions.iter().zip(added) {
            let placement = book.decode(&region.value)?;
            let sources: BTreeSet<Id> = placement.sources.into_iter().chain(added).collect();
            let sources: Vec<Id> = sources.into_iter().collect();
            map.replace(&direct, region, &book.encode(&sources, &order.team)?);
            replaced.extend(placement.destinations);
            sources.into_iter().for_each(|source| {
                kept.entry(source).or_default().push(region.keys.clone());
            });
        }
        let dropped = replaced
            .into_iter()
            .filter(|server| !order.team.contains(server))
            .flat_map(|server| {
                let kept = kept.get(&server).map(Vec::as_slice).unwrap_or_default();
                gaps(&keys, kept).into_iter().map(move |gap| (server, gap))
            })
            .map(|(server, gap)| holding(transaction, server, &gap, Holding::Nothing));
        let gained = order
            .team
            .iter()
            .map(|server| holding(transaction, *server, &keys, Holding::Assigned));
        try_join_all(dropped.chain(gained)).await?;
        transaction.commit().await?;
        Ok(Batch {
            reached: keys.end().clone(),
            shards: regions.len(),
        })
    }

    async fn persevere(&self, begin: &Bytes, twins: &mut Twins) -> Result<(Batch, usize), Fault> {
        let transaction = self.mover.database().begin(Dialect::ReadsItsWrites);
        self.transaction.replace(Some(transaction.clone()));
        let mut tries = 1;
        let mut outcome = Retrying::on(&transaction)
            .settle(self.batch(&transaction, begin, twins))
            .await;
        while let Err(fault) = outcome {
            match fault.code {
                SERVER_REMOVED => Err(fault)?,
                _ => transaction.recover(fault).await?,
            }
            self.complain(fault, begin, tries);
            tries += 1;
            outcome = Retrying::on(&transaction)
                .settle(self.batch(&transaction, begin, twins))
                .await;
        }
        outcome.map(|batch| (batch, tries))
    }

    fn complain(&self, fault: Fault, begin: &Bytes, tries: usize) {
        let severity = match tries {
            50 => Some(Severity::Alarm),
            tries if tries % 10 == 0 => Some(Severity::Warning),
            _ => None,
        };
        severity.into_iter().for_each(|severity| {
            self.mover.report(
                Event::new(severity, c"StartMoveKeysRetrying")
                    .because(fault)
                    .detail(c"Keys", &self.order.keys)
                    .detail(c"BeginKey", begin)
                    .detail(c"NumTries", tries),
            );
        });
    }

    async fn run(&self) -> Result<Launched, Fault> {
        let mut launched = Launched::default();
        let mut twins = Twins::Unknown;
        let mut begin = self.order.keys.begin().clone();
        while begin < *self.order.keys.end() {
            let (batch, tries) = self.persevere(&begin, &mut twins).await?;
            launched = Launched {
                batches: launched.batches + 1,
                shards: launched.shards + batch.shards,
                most_tries: launched.most_tries.max(tries),
            };
            begin = batch.reached;
        }
        Ok(launched)
    }
}

pub enum Twins {
    Unknown,
    Loaded,
}

impl Twins {
    pub async fn load<M: Mover>(
        &mut self,
        mover: &M,
        transaction: &<M::Database as Database>::Transaction,
    ) -> Result<(), Fault> {
        match self {
            Self::Loaded => {}
            Self::Unknown => mover.load_twins(transaction).await?,
        }
        *self = Self::Loaded;
        Ok(())
    }
}

pub async fn launch<M: Mover>(mover: M, order: Shipment) -> Result<(), Fault> {
    let _warning = warn_when_slow(&mover, c"StartMoveKeysTooLong", &order.team);
    let _permit = mover.permit(Stage::Starting).await?;
    let interval = Interval::open(&mover, c"RelocateShard_StartMoveKeys", |event| event);
    let failure = |fault| Some(interval.ending().then_because(fault));
    let launch = Launch {
        mover,
        order,
        transaction: RefCell::new(None),
    };
    let launched = narrated(&launch.mover, failure, launch.run()).await?;
    launch.mover.report(
        interval
            .ending()
            .detail(c"Batches", launched.batches)
            .detail(c"Shards", launched.shards)
            .detail(c"MaxRetries", launched.most_tries),
    );
    Ok(())
}

pub async fn within<M: Mover, T>(
    mover: &M,
    seconds: f64,
    work: impl Future<Output = Result<T, Fault>>,
) -> Result<Option<T>, Fault> {
    let over = mover.pause(seconds, Priority::MOVE_KEYS);
    match select(Box::pin(work), over).await {
        Either::Left((outcome, _)) => outcome.map(Some),
        Either::Right((over, _)) => over.map(|()| None),
    }
}

async fn watch_fetching<M: Mover>(mover: &M, order: &Shipment) -> Result<(), Fault> {
    let transaction = mover.database().begin(Dialect::Native);
    let mut outcome = fetching(mover, order, &transaction).await;
    while let Err(fault) = outcome {
        match fault.code {
            TIMED_OUT => transaction.reset(),
            _ => transaction.recover(fault).await?,
        }
        outcome = fetching(mover, order, &transaction).await;
    }
    mover.announce();
    Ok(())
}

pub async fn announce_fetching<M: Mover>(mover: M, order: Shipment) -> Result<(), Fault> {
    watch_fetching(&mover, &order).await
}

async fn fetching<M: Mover>(
    mover: &M,
    order: &Shipment,
    transaction: &impl Transaction,
) -> Result<(), Fault> {
    if mover.misbehaves(SLOW_FETCH, Odds::Usual) {
        mover.pause(5.0, Priority::DEFAULT_DELAY).await?;
    }
    transaction.hurry(Priority::MOVE_KEYS);
    transaction.claim(Privilege::FirstInLine);
    transaction.claim(Privilege::ReadSystemKeys);
    let listed = listings(transaction, order.healthy.iter().copied()).await?;
    let version = transaction.read_version().await?;
    let begin = |server: M::Server| {
        let keys = order.keys.clone();
        Job::start(shard_ready(
            mover.clone(),
            server,
            keys,
            version,
            Readiness::Fetching,
        ))
    };
    let mut requests = Vec::new();
    let mut twins = Vec::new();
    listed.iter().try_for_each(|listing| {
        let listing = listing.as_ref();
        let listing = listing.ok_or(Fault::genuine(SERVER_REMOVED))?;
        let server = mover.server(listing)?;
        let twin = mover.twin(mover.server_id(&server));
        requests.push(begin(server));
        twins.extend(twin.map(begin));
        Ok(())
    })?;
    let patience = mover.rules().ready_timeout;
    within(mover, patience, all_succeed(&requests))
        .await?
        .ok_or(Fault::genuine(TIMED_OUT))?;
    if !twins.is_empty() {
        within(mover, patience / 2.0, all_end(&twins)).await?;
    }
    Ok(())
}

pub fn all_succeed(jobs: &[Job]) -> Operation<()> {
    let outcomes = try_join_all(jobs.iter().map(Job::outcome));
    outcomes.map(|outcome| outcome.map(|_| ())).boxed_local()
}

pub fn all_end(jobs: &[Job]) -> Operation<()> {
    let outcomes = join_all(jobs.iter().map(Job::outcome));
    outcomes.map(|_| Ok(())).boxed_local()
}
