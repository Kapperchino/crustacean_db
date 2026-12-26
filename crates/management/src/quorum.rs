use std::{
    collections::{BTreeMap, BTreeSet},
    pin::pin,
};

use bytes::Bytes;
use crustacean_backup::database::{Attempt, Database, Dialect, Privilege, Transaction, persevere};
use crustacean_core::{address::Address, key::KeyRange, system::COORDINATORS};
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::{Odds, Operation, Site},
    priority::Priority,
};
use futures::{FutureExt, select_biased, try_join};

use crate::{
    exclusion::{Exclusion, all_servers, covers},
    mode::name,
    number::lenient,
    staff::{Class, Staff, Worker, workers},
};

const PLACES: [&[u8]; 4] = [b"dcid", b"data_hall", b"zoneid", b"machineid"];
const ZONE: &[u8] = b"zoneid";
const PATIENCE: f64 = 5.0;
const LATE: Site = Site {
    component: "ManagementAPI",
    number: 1,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Outcome {
    InvalidAddresses = 0,
    SameAddresses = 1,
    BadState = 4,
    Unreachable = 5,
    NotEnoughMachines = 6,
    Success = 7,
}

impl Outcome {
    pub fn explanation(self) -> &'static str {
        match self {
            Self::InvalidAddresses => "The specified network addresses are invalid",
            Self::SameAddresses => "No change (existing configuration satisfies request)",
            Self::BadState => {
                "The database is in an unexpected state from which changing coordinators might be unsafe"
            }
            Self::Unreachable => "One of the specified coordinators is unreachable",
            Self::NotEnoughMachines => {
                "Too few fdbserver machines to provide coordination at the current redundancy level"
            }
            Self::Success => "",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reliability {
    Reliable,
    Unreliable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recognition {
    Known,
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Tolerance {
    pub retries: u32,
    pub pause: f64,
    pub acceptable: f64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Portrait {
    pub class: Bytes,
    pub locality: Bytes,
}

pub trait Connection: Clone {
    fn text(&self) -> Bytes;
    fn name(&self) -> Bytes;
    fn size(&self) -> usize;
    fn has_same_places(&self, other: &Self) -> bool;
    fn sorted(self) -> Self;
    fn resolve(&self) -> Operation<Vec<Address>>;
}

pub trait Reform<C: Council>: Clone + 'static {
    fn name(&self) -> Bytes;
    fn desired(
        &self,
        transaction: &C::Transaction,
        current: &[Address],
        connection: &C::Connection,
    ) -> Operation<Choice>;
}

pub trait Council: Staff {
    type Connection: Connection;

    fn tolerance(&self) -> Tolerance;
    fn connection(&self, text: &[u8]) -> Result<Self::Connection, Fault>;
    fn at(&self, places: &[Address], name: &[u8]) -> Self::Connection;
    fn renamed(&self, connection: &Self::Connection, name: &[u8]) -> Self::Connection;
    fn recorded_name(&self, transaction: &Self::Transaction) -> Option<Bytes>;
    fn portrait(&self, worker: &Self::Worker) -> Portrait;
    fn reliability(&self, address: &Address) -> Reliability;
    fn poll(&self, connection: &Self::Connection) -> Operation<Vec<Recognition>>;
    fn is_mutable(&self, connection: &Self::Connection) -> Operation<bool>;
    fn demand_untried(&self, stored: &[u8]) -> Result<(), Fault>;
    fn remember(&self, connection: &Self::Connection);
    fn forget(&self);
    fn protect(&self, coordinators: &[Address]) -> Result<(), Fault>;
    fn protect_reliable(&self, coordinators: &[Address]) -> Option<usize>;
    fn confirm_configuration(&self, transaction: &Self::Transaction) -> Operation<()>;
}

#[derive(Clone, Debug, Default)]
struct Crowd {
    limits: BTreeMap<&'static [u8], usize>,
    counts: BTreeMap<(&'static [u8], Bytes), usize>,
}

impl Crowd {
    fn new() -> Self {
        Self {
            limits: PLACES.iter().map(|place| (*place, 0)).collect(),
            counts: BTreeMap::new(),
        }
    }

    fn places(worker: &impl Worker) -> impl Iterator<Item = (&'static [u8], Bytes)> {
        PLACES
            .map(|place| (place, worker.attribute(place).unwrap_or_default()))
            .into_iter()
    }

    fn admits(&self, worker: &impl Worker) -> bool {
        Self::places(worker).all(|place| {
            let count = self.counts.get(&place).copied().unwrap_or_default();
            count < self.limits[place.0]
        })
    }

    fn open(&mut self) {
        self.limits
            .values_mut()
            .for_each(|limit| *limit = (*limit).max(1));
    }

    fn admit(&mut self, worker: &impl Worker) {
        Self::places(worker).for_each(|place| *self.counts.entry(place).or_default() += 1);
    }

    fn relax(&mut self, desired: usize) -> Option<()> {
        let place = PLACES.into_iter().find(|place| {
            let most = match *place == ZONE {
                true => 1,
                false => desired,
            };
            self.limits[place] < most
        })?;
        self.limits.entry(place).and_modify(|limit| *limit += 1);
        Some(())
    }
}

fn debugged(council: &impl Council, detail: impl FnOnce(Event) -> Event) {
    let event = Event::new(Severity::Debug, c"AutoSelectCoordinators").by(Reporter::Nobody);
    council.mention(event, detail);
}

fn eligible<C: Council>(council: &C, excluded: &BTreeSet<Exclusion>, worker: &C::Worker) -> bool {
    let address = worker.address();
    let reliability = (!covers(excluded, &address)).then(|| council.reliability(&address));
    if reliability == Some(Reliability::Unreliable) {
        council.report(
            Event::info(c"AutoSelectCoordinators")
                .by(Reporter::Nobody)
                .detail(c"SkipUnreliableWorker", address.to_string()),
        );
    }
    reliability == Some(Reliability::Reliable)
}

fn shuffled<C: Council>(council: &C, mut workers: Vec<C::Worker>) -> Vec<C::Worker> {
    let count = workers.len();
    (0..count).for_each(|index| {
        let other = council.between(index as i64..count as i64) as usize;
        workers.swap(index, other);
    });
    let is_preferred = |worker: &C::Worker| worker.class().kind == Class::COORDINATOR;
    let preferred = workers.iter().filter(|worker| is_preferred(worker)).count();
    let (front, back) = workers.split_at_mut(preferred);
    let misplaced = front.iter_mut().filter(|worker| !is_preferred(worker));
    let late = back.iter_mut().rev().filter(|worker| is_preferred(worker));
    misplaced
        .zip(late)
        .for_each(|(first, second)| std::mem::swap(first, second));
    workers
}

pub fn chosen<C: Council>(
    council: &C,
    workers: Vec<C::Worker>,
    desired: usize,
    excluded: &BTreeSet<Exclusion>,
) -> Vec<Address> {
    let mut remaining = shuffled(council, workers);
    debugged(council, |event| {
        event.detail(c"CandidateWorkers", remaining.len())
    });
    remaining.iter().for_each(|worker| {
        debugged(council, |event| {
            let Portrait { class, locality } = council.portrait(worker);
            event
                .detail(c"Worker", &class)
                .detail(c"Address", worker.address().to_string())
                .detail(c"Locality", &locality)
        });
    });
    debugged(council, |event| {
        event.detail(c"ExcludedAddress", excluded.len())
    });
    excluded.iter().for_each(|server| {
        debugged(council, |event| {
            event.detail(c"ExcludedAddress", server.to_string())
        });
    });
    let mut crowd = Crowd::new();
    let mut chosen = Vec::new();
    let mut search = Some(());
    while search.is_some() && chosen.len() < desired {
        let found = remaining
            .iter()
            .position(|worker| match eligible(council, excluded, worker) {
                false => false,
                true => {
                    crowd.open();
                    crowd.admits(worker)
                }
            });
        search = match found {
            Some(index) => {
                let worker = remaining.remove(index);
                crowd.admit(&worker);
                chosen.push(worker.address());
                Some(())
            }
            None => crowd.relax(desired),
        };
    }
    chosen
}

async fn redundancy(transaction: &impl Transaction) -> Result<i32, Fault> {
    let storage = transaction.get(&name(b"storage_replicas"));
    let log = transaction.get(&name(b"log_replicas"));
    let (storage, log) = try_join!(storage, log)?;
    [storage, log]
        .into_iter()
        .map(|replicas| {
            replicas
                .map(|replicas| lenient(&replicas))
                .ok_or_else(|| Fault::violated("a configuration states its redundancy"))
        })
        .try_fold(i32::MAX, |least, replicas| Ok(least.min(replicas?)))
}

fn share_no_zone<W: Worker>(workers: &[W], coordinators: &[Address]) -> bool {
    let zones = workers
        .iter()
        .map(|worker| (worker.address(), worker.attribute(ZONE)))
        .collect::<BTreeMap<_, _>>();
    let occupied = coordinators
        .iter()
        .map_while(|address| zones.get(address))
        .collect::<BTreeSet<_>>();
    occupied.len() == coordinators.len()
}

fn look_acceptable(
    current: &[Address],
    connection: &impl Connection,
    desired: usize,
    excluded: &BTreeSet<Exclusion>,
) -> bool {
    let machines = current
        .iter()
        .map(|address| address.ip)
        .collect::<BTreeSet<_>>();
    current.len() == connection.size()
        && current.len() >= desired
        && current.len() % 2 == 1
        && !current.iter().any(|address| covers(excluded, address))
        && machines.len() == current.len()
}

async fn within<T>(
    council: &impl Council,
    seconds: f64,
    priority: Priority,
    work: Operation<T>,
) -> Result<Option<T>, Fault> {
    let mut work = work.fuse();
    let mut late = pin!(async { council.pause(seconds, priority).await }.fuse());
    select_biased! {
        done = work => done.map(Some),
        late = late => late.map(|()| None),
    }
}

async fn answer(
    council: &impl Council<Connection = impl Connection>,
    recognized: Operation<Vec<Recognition>>,
) -> Result<bool, Fault> {
    let seconds = council.tolerance().acceptable;
    let answers = within(council, seconds, Priority::DEFAULT_DELAY, recognized).await?;
    Ok(answers.is_some_and(|answers| !answers.contains(&Recognition::Unknown)))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Choice {
    Kept,
    TooFew,
    Chosen(Vec<Address>),
}

pub async fn choose<C: Council>(
    council: &C,
    transaction: &impl Transaction,
    desired: Option<usize>,
    current: &[Address],
    connection: &C::Connection,
) -> Result<Choice, Fault> {
    let desired = match desired {
        Some(desired) => desired,
        None => (redundancy(transaction).await? * 2 - 1).max(0) as usize,
    };
    let excluded = all_servers(council, transaction).await?;
    let workers = workers(council, transaction).await?;
    let promising = share_no_zone(&workers, current)
        && look_acceptable(current, connection, desired, &excluded);
    let acceptable = match promising {
        true => answer(council, council.poll(connection)).await?,
        false => false,
    };
    Ok(match acceptable {
        true => Choice::Kept,
        false => {
            let eligible = workers.len();
            let mut chosen = chosen(council, workers, desired, &excluded);
            let few = chosen.is_empty() || chosen.len() < current.len();
            match (chosen.len() < desired, few) {
                (true, true) => {
                    council.report(
                        Event::info(c"NotEnoughMachinesForCoordinators")
                            .by(Reporter::Nobody)
                            .detail(c"EligibleWorkers", eligible)
                            .detail(c"ChosenWorkers", chosen.len())
                            .detail(c"DesiredCoordinators", desired)
                            .detail(c"CurrentCoordinators", current.len()),
                    );
                    Choice::TooFew
                }
                (true, false) => {
                    chosen.truncate((chosen.len() - 1) | 1);
                    Choice::Chosen(chosen)
                }
                (false, _) => Choice::Chosen(chosen),
            }
        }
    })
}

const REFORMER: &[Privilege] = &[
    Privilege::LockAware,
    Privilege::SystemKeys,
    Privilege::ProvisionalProxies,
    Privilege::FirstInLine,
];

async fn attempt_reading<C, T>(council: &C, transaction: &T) -> Result<Option<C::Connection>, Fault>
where
    C: Council<Transaction = T>,
    T: Transaction,
{
    transaction.read_version().await?;
    match transaction.get(COORDINATORS).await? {
        None => Ok(None),
        Some(stored) => {
            council.demand_untried(&stored)?;
            let connection = council.connection(&stored)?;
            let recorded = council.recorded_name(transaction);
            let ours = recorded.is_none_or(|recorded| recorded == connection.name());
            Ok(ours.then_some(connection))
        }
    }
}

async fn stored_connection<C, T>(
    council: &C,
    transaction: &T,
) -> Result<Option<C::Connection>, Fault>
where
    C: Council<Transaction = T>,
    T: Transaction,
{
    REFORMER
        .iter()
        .try_for_each(|privilege| transaction.claim(*privilege))?;
    let Tolerance { retries, pause, .. } = council.tolerance();
    let mut left = retries;
    let mut found = None;
    while found.is_none() && left > 0 {
        found = attempt_reading(council, transaction).await?;
        if found.is_none() {
            left -= 1;
            council.pause(pause, Priority::DEFAULT_DELAY).await?;
        }
    }
    Ok(found)
}

async fn reach<C: Council>(council: &C, connection: &C::Connection) -> Result<bool, Fault> {
    let polled = council.poll(connection);
    let reached = within(council, PATIENCE, Priority::DEFAULT_DELAY, polled).await?;
    Ok(reached.is_some())
}

enum Step {
    Settled(Outcome),
    Again,
}

struct Campaign<C: Council, R: Reform<C>> {
    council: C,
    reform: R,
    desired: Vec<Address>,
    refusals: u32,
    retries: u32,
}

impl<C, R, T> Campaign<C, R>
where
    C: Council<Transaction = T>,
    R: Reform<C>,
    T: Transaction,
{
    async fn step(&mut self, transaction: &T) -> Result<Step, Fault> {
        match stored_connection(&self.council, transaction).await? {
            None => Ok(Step::Settled(Outcome::BadState)),
            Some(connection) => {
                let current = connection.resolve().await?;
                let choice = match self.desired.is_empty() {
                    true => {
                        self.reform
                            .desired(transaction, &current, &connection)
                            .await?
                    }
                    false => Choice::Chosen(std::mem::take(&mut self.desired)),
                };
                match choice {
                    Choice::Kept => Ok(Step::Settled(Outcome::SameAddresses)),
                    Choice::TooFew => self.tolerate(transaction).await,
                    Choice::Chosen(desired) => {
                        self.desired = desired;
                        self.change(transaction, &connection, &current).await
                    }
                }
            }
        }
    }

    async fn tolerate(&mut self, transaction: &T) -> Result<Step, Fault> {
        match self.refusals {
            0 => {
                self.refusals += 1;
                self.council.pause(1.0, Priority::DEFAULT_DELAY).await?;
                transaction.reset()?;
                Ok(Step::Again)
            }
            _ => Ok(Step::Settled(Outcome::NotEnoughMachines)),
        }
    }

    async fn change(
        &mut self,
        transaction: &T,
        connection: &C::Connection,
        current: &[Address],
    ) -> Result<Step, Fault> {
        self.desired.sort();
        let wanted = self.reform.name();
        let name = match wanted.is_empty() {
            true => connection.name(),
            false => wanted.clone(),
        };
        let unchanged = current == self.desired && connection.name() == name;
        match (self.desired.is_empty(), unchanged, self.retries) {
            (true, _, _) => Ok(Step::Settled(Outcome::InvalidAddresses)),
            (false, true, 0) => Ok(Step::Settled(Outcome::SameAddresses)),
            (false, true, _) => Ok(Step::Settled(Outcome::Success)),
            (false, false, _) => {
                let next = self.council.at(&self.desired, &name);
                self.council.protect(&self.desired)?;
                self.council.report(
                    Event::info(c"AttemptingQuorumChange")
                        .by(Reporter::Nobody)
                        .detail(c"FromCS", connection.text())
                        .detail(c"ToCS", next.text()),
                );
                self.council.unique_id();
                let allowed = match wanted.is_empty() {
                    true => true,
                    false => self.council.is_mutable(&next).await?,
                };
                match allowed {
                    true => self.install(transaction, &next).await,
                    false => Ok(Step::Settled(Outcome::BadState)),
                }
            }
        }
    }

    async fn install(&self, transaction: &T, next: &C::Connection) -> Result<Step, Fault> {
        match reach(&self.council, next).await? {
            false => Ok(Step::Settled(Outcome::Unreachable)),
            true => {
                transaction.set(COORDINATORS, &next.text())?;
                transaction.commit().await?;
                Err(Fault::violated(
                    "a change of coordinators ends in a refused commit",
                ))
            }
        }
    }
}

pub async fn change<C, D>(council: C, database: D, reform: impl Reform<C>) -> Result<Outcome, Fault>
where
    C: Council<Transaction = D::Transaction>,
    D: Database,
{
    let transaction = database.begin(Dialect::Native);
    let mut campaign = Campaign {
        council,
        reform,
        desired: Vec::new(),
        refusals: 0,
        retries: 0,
    };
    let mut settled = None;
    while settled.is_none() {
        settled = match campaign.step(&transaction).await {
            Ok(Step::Settled(outcome)) => Some(outcome),
            Ok(Step::Again) => None,
            Err(fault) => {
                campaign.council.report(
                    Event::info(c"RetryQuorumChange")
                        .by(Reporter::Nobody)
                        .because(fault)
                        .detail(c"Retries", i64::from(campaign.retries)),
                );
                transaction.recover(fault).await?;
                campaign.retries += 1;
                None
            }
        };
    }
    settled.ok_or_else(|| Fault::violated("a campaign ends with an outcome"))
}

pub async fn reinstate<C, D>(
    council: &C,
    database: &D,
    transaction: &D::Transaction,
    proposed: C::Connection,
    name: Bytes,
) -> Result<(C::Connection, Option<Outcome>), Fault>
where
    C: Council<Transaction = D::Transaction>,
    D: Database,
{
    council.report(
        Event::info(c"ChangeQuorumCheckerStart")
            .by(Reporter::Nobody)
            .detail(c"NewConnectionString", proposed.text()),
    );
    match stored_connection(council, transaction).await? {
        None => Ok((proposed, Some(Outcome::BadState))),
        Some(current) => {
            let proposed = match proposed.size() {
                0 => current.clone(),
                _ => proposed,
            };
            let resolved = proposed.resolve().await?;
            match resolved.len() == proposed.size() {
                false => {
                    council.report(
                        Event::info(c"ChangeQuorumCheckerEarlyTermination")
                            .by(Reporter::Nobody)
                            .detail(c"Reason", "One or more hostnames are unresolvable"),
                    );
                    Ok((proposed, Some(Outcome::Unreachable)))
                }
                true => {
                    let name = match name.is_empty() {
                        true => current.name(),
                        false => name,
                    };
                    let (proposed, current) = (proposed.sorted(), current.sorted());
                    match proposed.has_same_places(&current) && current.name() == name {
                        true => {
                            council.forget();
                            council.confirm_configuration(transaction).await?;
                            settle(council, database).await?;
                            Ok((proposed, Some(Outcome::SameAddresses)))
                        }
                        false => {
                            let next = council.renamed(&proposed, &name);
                            council.remember(&next);
                            propose(council, transaction, current, next, resolved).await
                        }
                    }
                }
            }
        }
    }
}

async fn propose<C, T>(
    council: &C,
    transaction: &T,
    current: C::Connection,
    next: C::Connection,
    coordinators: Vec<Address>,
) -> Result<(C::Connection, Option<Outcome>), Fault>
where
    C: Council<Transaction = T>,
    T: Transaction,
{
    let needed = coordinators.len() / 2 + 1;
    let guarded = council.protect_reliable(&coordinators);
    let reached = match guarded {
        Some(reliable) if reliable < needed => {
            council.report(
                Event::info(c"NotEnoughReliableCoordinators")
                    .by(Reporter::Nobody)
                    .detail(c"NumReliable", reliable)
                    .detail(c"MinimumRequired", needed)
                    .detail(c"ConnectionString", next.text()),
            );
            false
        }
        _ => {
            council.unique_id();
            reach(council, &next).await?
        }
    };
    match reached {
        false => Ok((next, Some(Outcome::Unreachable))),
        true => {
            council.report(
                Event::info(c"ChangeQuorumCheckerSetCoordinatorsKey")
                    .by(Reporter::Nobody)
                    .detail(c"CurrentCoordinators", current.text())
                    .detail(c"NewCoordinators", next.text()),
            );
            transaction.set(COORDINATORS, &next.text())?;
            Ok((next, None))
        }
    }
}

const PREVIOUS: &[u8] = b"\xff/previousCoordinators";

async fn drop_previous(transaction: &impl Transaction) -> Result<(), Fault> {
    transaction.claim(Privilege::SystemKeys)?;
    transaction.clear(&KeyRange::single(PREVIOUS.into()))?;
    transaction.commit().await
}

async fn settle(council: &impl Council, database: &impl Database) -> Result<(), Fault> {
    match council.misbehaves(LATE, Odds::Chance(0.1)) {
        true => {
            let seconds = council.uniform() * 10.0;
            council.pause(seconds, Priority::DEFAULT_DELAY).await
        }
        false => Ok(()),
    }?;
    forget_previous(database).await
}

fn begin_anew<D: Database>(database: &D) -> D::Transaction {
    database.discard_unbound(Dialect::ReadsItsWrites);
    database.begin(Dialect::ReadsItsWrites)
}

pub async fn forget_previous(database: &impl Database) -> Result<(), Fault> {
    let mut transaction = begin_anew(database);
    while let Err(fault) = Attempt::on(&transaction)
        .settle(drop_previous(&transaction))
        .await
    {
        transaction.recover(fault).await?;
        transaction = begin_anew(database);
    }
    Ok(())
}

pub async fn read_connection<C, D>(council: C, database: D) -> Result<Option<C::Connection>, Fault>
where
    C: Council,
    D: Database,
{
    let privileges = [Privilege::ReadLockAware, Privilege::ReadSystemKeys];
    let transaction = database.begin(Dialect::Native);
    persevere(&transaction, &privileges, async |transaction| {
        let stored = transaction.get(COORDINATORS).await?;
        stored.map(|stored| council.connection(&stored)).transpose()
    })
    .await
}
