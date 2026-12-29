use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{database::Row, uid::Uid as Name};
use crustacean_balancing::team::Delivery;
use crustacean_core::{
    address::{Address, Ip},
    error::ErrorCode,
    key::KeyRange,
};
use crustacean_management::exclusion::Exclusion;
use crustacean_native_client::{
    chart::Direction,
    race::first,
    read_version::{Complaints, Consulting, Standing, consult},
    upheaval,
};
use crustacean_native_network::{
    cluster::{Cluster, well_known},
    service::{Interface, Place},
    station::Native,
};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Hosted, Operation},
    permits::{Permit, Permits},
    priority::Priority,
    promise::Promised,
    shared::Shared,
};
use crustacean_special_keys::{metrics::Shard, workers::Reply};
use crustacean_transport::{network::Manner, station::Station};
use crustacean_wire::{
    address::Host as HostAddress,
    domain::Flag,
    interface::{
        cluster::{ClientWorkerInterface, ClientWorkersRequest, RebootRequest},
        common::Void,
        coordination::GetLeaderRequest,
        proxy::{
            Exclusion as WireExclusion, ExclusionSafetyReply, ExclusionSafetyRequest,
            ShardMetricsReply, ShardMetricsRequest, SnapshotRequest,
        },
        storage::{StorageMetrics, WaitMetricsRequest},
    },
    packet::{decode, encode},
    reply::{ReplyPromise, Request},
    uid::Uid,
};
use futures::{FutureExt, TryFutureExt, future::pending, future::try_join_all};

use crate::{
    atlas::{Keepers, channel},
    circle::{Council, Weighed},
    database::NativeDatabase,
    knobs::RETRY_DELAY,
    leader::{NOMINEE, controller_of, nominee_of},
    locating::{Bearing, keepers_of_range},
    message::{LATEST, NOBODY},
    proxies::{Generation, commit},
};

const MOST_SHARDS: i32 = 1_000_000;
const MOST_CONNECTIONS: i64 = 400;
const KNOCK_PATIENCE: f64 = 10.0;
const SMART_FACTOR: f64 = 1.0;
const SHARD_LIMIT: i32 = 100;
const UNMEASURED: i64 = -1;

const NEVER: StorageMetrics = StorageMetrics {
    bytes: UNMEASURED,
    bytes_written_per_ksecond: 0,
    ios_per_ksecond: 0,
    bytes_read_per_ksecond: 0,
    operations_read_per_ksecond: 0,
};

impl Weighed for ShardMetricsReply {}
impl Weighed for ExclusionSafetyReply {}
impl Weighed for StorageMetrics {}
impl Weighed for Void {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Counter {
    Commits,
    Versions,
}

struct Petition<Q: Request> {
    database: NativeDatabase,
    counter: Counter,
    channel: u32,
    draft: Rc<dyn Fn(ReplyPromise<Q::Reply>) -> Q>,
    reply: RefCell<Option<Rc<Q::Reply>>>,
}

struct Petitioner<Q: Request>(Rc<Petition<Q>>);

impl<Q: Request> Clone for Petitioner<Q> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<Q: Request + 'static> Hosted for Petitioner<Q> {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.database.host()
    }
}

impl<Q> Consulting for Petitioner<Q>
where
    Q: Request + 'static,
    Q::Reply: Weighed + Clone + 'static,
{
    fn begin(&self) {}

    fn prepare(&self) {}

    fn proxies_changed(&self) -> Operation<()> {
        self.0.database.proxies_changed().boxed_local()
    }

    fn ask(&self) -> Operation<()> {
        let petition = self.0.clone();
        async move {
            let proxies = match petition.database.proxies(Generation::Regular) {
                Some(proxies) => proxies,
                None => pending().await,
            };
            let draft = petition.draft.clone();
            let delivery = Delivery::AtLeastOnce;
            let bench = match petition.counter {
                Counter::Commits => &proxies.commit,
                Counter::Versions => &proxies.grv,
            };
            let asked = bench.ask(petition.channel, delivery, move |reply| draft(reply));
            petition.reply.replace(Some(asked.await?));
            Ok(())
        }
        .boxed_local()
    }

    fn accept(&self) -> Result<Standing, Fault> {
        Ok(Standing::Current)
    }

    fn complain(&self, _: Fault) {}
}

pub async fn ask_proxy<Q>(
    database: &NativeDatabase,
    counter: Counter,
    channel: u32,
    draft: impl Fn(ReplyPromise<Q::Reply>) -> Q + 'static,
) -> Result<Rc<Q::Reply>, Fault>
where
    Q: Request + 'static,
    Q::Reply: Weighed + Clone + 'static,
{
    let petitioner = Petitioner(Rc::new(Petition {
        database: database.clone(),
        counter,
        channel,
        draft: Rc::new(draft),
        reply: RefCell::default(),
    }));
    consult(petitioner.clone(), Complaints::Unexpected).await?;
    petitioner.0.reply.take().ok_or(Fault::INTERNAL)
}

pub async fn shards(database: NativeDatabase, range: KeyRange) -> Result<Vec<Shard>, Fault> {
    let request = move |reply| ShardMetricsRequest {
        range: range.clone(),
        limit: MOST_SHARDS,
        reply,
    };
    let reply = ask_proxy(&database, Counter::Commits, commit::SHARD_METRICS, request).await?;
    let shard = |shard: &crustacean_wire::interface::proxy::ShardMetrics| Shard {
        begin: shard.begin.clone(),
        bytes: shard.bytes,
        bytes_per_kilosecond: shard.bytes_per_ksecond,
    };
    Ok(reply.shards.iter().map(shard).collect())
}

pub async fn snapshot(database: NativeDatabase, id: Uid, command: Bytes) -> Result<(), Fault> {
    let request = move |reply| SnapshotRequest {
        command: command.clone(),
        id,
        reply,
        debug_id: None,
    };
    ask_proxy(&database, Counter::Commits, commit::SNAPSHOT, request)
        .await
        .map(drop)
}

fn wire_exclusion(exclusion: &Exclusion) -> WireExclusion {
    WireExclusion {
        ip: HostAddress {
            ip: match exclusion.ip {
                Ip::Four(bits) => std::net::IpAddr::V4(bits.into()),
                Ip::Six(octets) => std::net::IpAddr::V6(octets.into()),
            },
        },
        port: exclusion.port.into(),
    }
}

pub struct Canvass {
    pub places: Vec<Address>,
    pub leaders: Vec<Shared<()>>,
}

impl Canvass {
    pub fn begin(database: &NativeDatabase, cluster: &Cluster) -> Self {
        let places = cluster.coordinators.clone();
        let ask = |address: &Address| {
            let network = database.network().clone();
            let (place, key) = (well_known(*address, NOMINEE), cluster.key.clone());
            Shared::launch(async move {
                let known = Uid::default();
                nominee_of(&network, place, key.into(), known)
                    .await
                    .map(drop)
            })
        };
        Self {
            leaders: places.iter().map(ask).collect(),
            places,
        }
    }

    pub fn majority(&self) -> usize {
        self.leaders.len() / 2 + 1
    }

    pub fn answered(&self) -> Vec<bool> {
        let has_answered = |leader: &Shared<()>| leader.promised().outcome().is_some();
        self.leaders.iter().map(has_answered).collect()
    }
}

pub async fn quorum<T: Clone>(waited: Vec<Promised<T>>, needed: usize) -> Result<(), Fault> {
    let mut waiting = waited;
    let mut left = needed;
    while left > 0 {
        let (outcome, _, rest) = futures::future::select_all(waiting).await;
        outcome?;
        waiting = rest;
        left -= 1;
    }
    Ok(())
}

pub async fn smart_quorum<T: Clone>(
    host: Native,
    waited: Vec<Promised<T>>,
    needed: usize,
    factor: f64,
) -> Result<(), Fault> {
    let began = host.now();
    quorum(waited.clone(), needed).await?;
    let patience = (host.now() - began) * factor;
    let everyone = async { try_join_all(waited).await.map(drop) };
    let elapsed = async { host.pause(patience, Priority::DEFAULT_DELAY).await };
    first(everyone, elapsed).await
}

struct Weighing {
    database: NativeDatabase,
    exclusions: Vec<Exclusion>,
    distributor: RefCell<Option<Rc<ExclusionSafetyReply>>>,
    canvass: RefCell<Option<Canvass>>,
    is_safe: RefCell<bool>,
}

#[derive(Clone)]
struct Scale(Rc<Weighing>);

impl Hosted for Scale {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.database.host()
    }
}

impl upheaval::Exclusion for Scale {
    fn ask_distributor(&self) -> Operation<()> {
        let weighing = self.0.clone();
        let exclusions: Vec<WireExclusion> =
            weighing.exclusions.iter().map(wire_exclusion).collect();
        async move {
            let request = move |reply| ExclusionSafetyRequest {
                exclusions: exclusions.clone(),
                reply,
            };
            let reply = ask_proxy(
                &weighing.database,
                Counter::Commits,
                commit::EXCLUSION,
                request,
            )
            .await?;
            weighing.distributor.replace(Some(reply));
            Ok(())
        }
        .boxed_local()
    }

    fn ask_coordinators(&self) {
        let cluster = self.0.database.record().cluster();
        let canvass = Canvass::begin(&self.0.database, &cluster);
        self.0.canvass.replace(Some(canvass));
    }

    fn quorum(&self) -> Operation<()> {
        let canvass = self.0.canvass.borrow();
        let asked = canvass.as_ref().map(|canvass| {
            let leaders = canvass.leaders.iter().map(Shared::promised).collect();
            smart_quorum(
                self.host().clone(),
                leaders,
                canvass.majority(),
                SMART_FACTOR,
            )
        });
        async move {
            match asked {
                Some(asked) => asked.await,
                None => pending().await,
            }
        }
        .boxed_local()
    }

    fn lament_silence(&self) {
        self.report(Event::info(c"ExclusionSafetyCheckNoCoordinatorQuorum").unnamed());
    }

    fn conclude(&self) {
        let canvass = self.0.canvass.borrow();
        let is_kept = canvass.as_ref().is_some_and(|canvass| {
            let answered = canvass.answered();
            let silent = answered.iter().filter(|answered| !**answered).count();
            let excluded = canvass.places.iter().zip(&answered);
            let excluded = excluded
                .filter(|(place, answered)| {
                    **answered && self.0.exclusions.iter().any(|entry| entry.excludes(place))
                })
                .count();
            excluded + silent <= (answered.len() - 1) / 2
        });
        let distributor = self.0.distributor.borrow();
        let approves = distributor
            .as_ref()
            .is_some_and(|reply| reply.safe == Flag::On);
        self.0.is_safe.replace(approves && is_kept);
    }
}

pub async fn deems_safe(
    database: NativeDatabase,
    exclusions: Vec<Exclusion>,
) -> Result<bool, Fault> {
    let scale = Scale(Rc::new(Weighing {
        database,
        exclusions,
        distributor: RefCell::default(),
        canvass: RefCell::default(),
        is_safe: RefCell::default(),
    }));
    upheaval::weigh_exclusion(scale.clone()).await?;
    let is_safe = *scale.0.is_safe.borrow();
    Ok(is_safe)
}

#[derive(Clone, Debug, PartialEq)]
pub struct Workman(pub ClientWorkerInterface);

impl Workman {
    pub fn address(&self) -> Address {
        Place::from(&self.0.reboot).contact.primary
    }

    pub fn second_address(&self) -> Option<Address> {
        Place::from(&self.0.reboot).contact.secondary
    }

    pub fn listing(&self) -> Bytes {
        let Self(interface) = self;
        encode(interface).finish()
    }

    pub fn read(listing: &[u8]) -> Result<Self, Fault> {
        let interface = decode(Bytes::copy_from_slice(listing));
        interface
            .map(Self)
            .map_err(|_| Fault::genuine(ErrorCode::SERIALIZATION_FAILED))
    }
}

pub async fn workers(database: NativeDatabase) -> Result<Vec<Workman>, Fault> {
    let leadership = database.leadership();
    let mut listed = None;
    while listed.is_none() {
        let controller = controller_of(&leadership).await?;
        let place = Place::from(&controller.get_client_workers);
        let controller = Interface::at(database.network(), place);
        let asked = async {
            match controller
                .attempt(0, |reply| ClientWorkersRequest { reply })
                .await
            {
                Ok(listed) => Ok(Some(listed.workers)),
                Err(_) => pending().await,
            }
        };
        let changed = leadership.next_change().map_ok(|()| None);
        listed = first(asked, changed).await?;
    }
    let workers = listed.unwrap_or_default().into_iter();
    Ok(workers.map(Workman).collect())
}

pub async fn worker_rows(database: NativeDatabase) -> Result<Vec<Row>, Fault> {
    let workers = workers(database).await?.into_iter();
    let row = |worker: Workman| Row {
        key: worker.address().to_string().into(),
        value: worker.listing(),
    };
    Ok(workers.map(row).collect())
}

struct Door {
    database: NativeDatabase,
    turns: Rc<Permits<Native>>,
    turn: RefCell<Option<Permit<Native>>>,
    address: Address,
    is_open: RefCell<bool>,
}

#[derive(Clone)]
struct Visit(Rc<Door>);

impl Hosted for Visit {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.database.host()
    }
}

impl upheaval::Knock for Visit {
    fn take_turn(&self) -> Operation<()> {
        let door = self.0.clone();
        async move {
            let turn = door.turns.clone().take(1, Priority::DEFAULT_YIELD).await?;
            door.turn.replace(Some(turn));
            Ok(())
        }
        .boxed_local()
    }

    fn hold_turn(&self) {}

    fn ask(&self) -> Operation<()> {
        let door = self.0.clone();
        async move {
            let place = well_known(door.address, NOMINEE);
            let interface = Interface::at(door.database.network(), place);
            let request = |reply| GetLeaderRequest {
                key: Bytes::new(),
                known_leader: Uid::default(),
                reply,
            };
            match interface.attempt(0, request).await {
                Ok(_) => Ok(()),
                Err(_) => pending().await,
            }
        }
        .boxed_local()
    }

    fn settle(&self, verdict: upheaval::Verdict) {
        let is_open = verdict == upheaval::Verdict::Granted;
        self.0.is_open.replace(is_open);
        self.0.turn.take();
    }
}

async fn visit(
    database: NativeDatabase,
    turns: Rc<Permits<Native>>,
    address: Address,
) -> Result<bool, Fault> {
    let visit = Visit(Rc::new(Door {
        database,
        turns,
        turn: RefCell::default(),
        address,
        is_open: RefCell::default(),
    }));
    upheaval::knock(visit.clone(), KNOCK_PATIENCE).await?;
    let is_open = *visit.0.is_open.borrow();
    Ok(is_open)
}

pub async fn knock(database: NativeDatabase, listings: Vec<Bytes>) -> Result<Vec<Reply>, Fault> {
    let turns = Permits::new(database.host().clone(), MOST_CONNECTIONS);
    let visits = listings.iter().map(|listing| {
        let (database, turns) = (database.clone(), turns.clone());
        let worker = Workman::read(listing);
        async move { visit(database, turns, worker?.address()).await }
    });
    let reply = |is_open: bool| match is_open {
        true => Reply::Received,
        false => Reply::Missing,
    };
    let replies = try_join_all(visits).await?;
    Ok(replies.into_iter().map(reply).collect())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Restart {
    pub check: Flag,
    pub seconds: u32,
}

struct Restarting {
    database: NativeDatabase,
    wanted: Vec<String>,
    restart: Restart,
    workers: RefCell<Vec<Workman>>,
    visits: RefCell<Vec<Shared<bool>>>,
    turns: Rc<Permits<Native>>,
    verdict: RefCell<upheaval::Verdict>,
}

#[derive(Clone)]
struct Rebooting(Rc<Restarting>);

fn without_tls(address: Address) -> String {
    let text = address.to_string();
    text.strip_suffix(":tls").unwrap_or(&text).to_owned()
}

impl Rebooting {
    fn worker_at(&self, place: usize) -> Option<Workman> {
        let wanted = &self.0.wanted[place];
        let workers = self.0.workers.borrow();
        let is_wanted = |worker: &&Workman| {
            let second = worker.second_address().map(without_tls);
            without_tls(worker.address()) == *wanted || second.as_ref() == Some(wanted)
        };
        workers.iter().find(is_wanted).cloned()
    }
}

impl Hosted for Rebooting {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.database.host()
    }
}

impl upheaval::Reboot for Rebooting {
    fn list_workers(&self) -> Operation<()> {
        let restarting = self.0.clone();
        async move {
            let workers = workers(restarting.database.clone()).await?;
            restarting.workers.replace(workers);
            Ok(())
        }
        .boxed_local()
    }

    fn requested(&self) -> usize {
        self.0.wanted.len()
    }

    fn worker(&self, place: usize) -> upheaval::Worker {
        match self.worker_at(place) {
            Some(_) => upheaval::Worker::Known,
            None => upheaval::Worker::Unknown,
        }
    }

    fn knock(&self, place: usize) {
        if let Some(worker) = self.worker_at(place) {
            let (database, turns) = (self.0.database.clone(), self.0.turns.clone());
            let visit = Shared::launch(visit(database, turns, worker.address()));
            self.0.visits.borrow_mut().push(visit);
        }
    }

    fn all_heard(&self) -> Operation<()> {
        let visits: Vec<Promised<bool>> = self
            .0
            .visits
            .borrow()
            .iter()
            .map(Shared::promised)
            .collect();
        async move { try_join_all(visits).await.map(drop) }.boxed_local()
    }

    fn silent(&self) -> usize {
        let visits = self.0.visits.borrow();
        let is_silent = |visit: &&Shared<bool>| visit.promised().outcome() != Some(Ok(true));
        visits.iter().filter(is_silent).count()
    }

    fn send(&self, place: usize) {
        if let Some(Workman(worker)) = self.worker_at(place) {
            let Restart { check, seconds } = self.0.restart;
            let request = RebootRequest {
                delete_data: Flag::Off,
                check_data: check,
                wait_for_duration: seconds,
            };
            let place = Place::from(&worker.reboot);
            place
                .send(self.0.database.network(), &request, Manner::Connecting)
                .unwrap_or_default();
        }
    }

    fn settle(&self, verdict: upheaval::Verdict) {
        self.0.verdict.replace(verdict);
    }
}

pub async fn reboot(
    database: NativeDatabase,
    addresses: &[u8],
    restart: Restart,
) -> Result<bool, Fault> {
    let turns = Permits::new(database.host().clone(), MOST_CONNECTIONS);
    let wanted = String::from_utf8_lossy(addresses);
    let rebooting = Rebooting(Rc::new(Restarting {
        database,
        wanted: wanted.split(',').map(str::to_owned).collect(),
        restart,
        workers: RefCell::default(),
        visits: RefCell::default(),
        turns,
        verdict: RefCell::new(upheaval::Verdict::Refused),
    }));
    upheaval::reboot(rebooting.clone()).await?;
    let is_granted = *rebooting.0.verdict.borrow() == upheaval::Verdict::Granted;
    Ok(is_granted)
}

pub async fn estimated_bytes(database: NativeDatabase, range: KeyRange) -> Result<i64, Fault> {
    let bearing = Bearing {
        channel: channel::METRICS,
        version: LATEST,
        generation: Generation::Regular,
    };
    let mut total = None;
    while total.is_none() {
        let (begin, end) = (range.begin(), range.end());
        let limit = SHARD_LIMIT.saturating_mul(SHARD_LIMIT);
        let direction = Direction::Forward;
        let located = keepers_of_range(&database, begin, end, direction, limit, bearing).await?;
        let measured = located.into_iter().map(|located| {
            let Keepers(circle) = located.place;
            let part = KeyRange::new(located.begin, located.end);
            async {
                let part = part.map_err(Fault::genuine)?;
                let council =
                    Council::new(circle, channel::METRICS, move |reply| WaitMetricsRequest {
                        range: part.clone(),
                        minimum: StorageMetrics { bytes: 0, ..NEVER },
                        maximum: NEVER,
                        reply,
                        tenant: NOBODY,
                        minimum_version: LATEST,
                    });
                council.balanced(None).await.map(|metrics| metrics.bytes)
            }
        });
        total = match try_join_all(measured).await {
            Ok(measured) => Some(measured.into_iter().sum()),
            Err(fault) => match fault.code {
                ErrorCode::WRONG_SHARD_SERVER | ErrorCode::ALL_ALTERNATIVES_FAILED => {
                    database.atlas().forget_between(begin, end);
                    let host = database.host();
                    host.pause(RETRY_DELAY, Priority::DEFAULT_ENDPOINT).await?;
                    None
                }
                _ => Err(fault)?,
            },
        };
    }
    total.ok_or(Fault::INTERNAL)
}

pub fn unique_id(host: &Native) -> Name {
    let Uid { first, second } = host.random_id();
    Name([first, second])
}
