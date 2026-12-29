use std::collections::BTreeSet;

use bytes::Bytes;
use crustacean_core::{
    key::KeyRange,
    selector::{Anchor, KeySelector},
    version::Version,
};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

use crate::{
    database::{
        Blank, Database, Dialect, Direction, Isolation, Privilege, Selection, Transaction, persist,
    },
    identity::Id,
    inventory::{distribution_mode, start_reading},
    keyspace::{
        DATACENTER_REPLICAS, LEASE_OWNER, PRINT_TEAMS, REBALANCE_IGNORED, REBOOT_WHEN_DURABLE,
        SERVER_LIST,
    },
    lease::{Intent, Lease, read_id},
    mover::{Mover, everything, listings, narrated, tag_book},
    placement::Placement,
    region_map::RegionMap,
    salvage::shards,
    wire::{self, Reader, Writer},
};

pub const MODE_LOCK: Id = Id([6345, 3425]);

type TransactionOf<M> = <<M as Mover>::Database as Database>::Transaction;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Sources {
    pub servers: BTreeSet<Id>,
    pub complete: Vec<Id>,
}

fn complete_in_all(placements: &[Placement]) -> Vec<Id> {
    let mut sources = placements.iter().map(|placement| &placement.sources);
    let first = sources.next().cloned().unwrap_or_default();
    sources.fold(first, |mut complete, sources| {
        let mut place = 0;
        while place < complete.len() {
            match sources.contains(&complete[place]) {
                true => place += 1,
                false => {
                    complete.swap_remove(place);
                }
            }
        }
        complete
    })
}

async fn sources_once<M: Mover>(
    mover: &M,
    transaction: &TransactionOf<M>,
    keys: &KeyRange,
) -> Result<Sources, Fault> {
    start_reading(transaction);
    let book = tag_book(mover, transaction).await?;
    let located = RegionMap::key_servers().locate(keys);
    let most = mover.rules().source_rows;
    let at = |key: &Bytes, anchor, offset| KeySelector {
        key: key.clone(),
        anchor,
        offset,
    };
    let rows = transaction
        .select(&Selection {
            begin: at(located.begin(), Anchor::AfterKey, 0),
            end: at(located.end(), Anchor::BeforeKey, 1),
            rows: Some(most),
            bytes: None,
            isolation: Isolation::Serializable,
            direction: Direction::Forward,
        })
        .await?;
    let found = rows.boundaries();
    let sources = match found.len() < most as usize {
        true => {
            let placements = found.iter().map(|row| book.decode(&row.value));
            let placements: Vec<Placement> = placements.collect::<Result<_, _>>()?;
            assert!(
                placements.iter().all(|shard| !shard.sources.is_empty()),
                "every shard has an owner"
            );
            Sources {
                servers: placements
                    .iter()
                    .flat_map(|placement| placement.sources.iter().copied())
                    .collect(),
                complete: complete_in_all(&placements),
            }
        }
        false => {
            let listed = transaction
                .select(&everything(SERVER_LIST, Isolation::Serializable))
                .await?;
            let servers = listed.complete().iter();
            Sources {
                servers: servers
                    .map(|row| Ok(mover.server_id(&mover.server(&row.value)?)))
                    .collect::<Result<_, _>>()?,
                complete: Vec::new(),
            }
        }
    };
    assert!(!sources.servers.is_empty(), "some server has the keys");
    Ok(sources)
}

pub async fn sources<M: Mover>(mover: M, keys: KeyRange) -> Result<Sources, Fault> {
    let transaction = mover.database().begin(Dialect::Native);
    let attempt = async |transaction: &_| sources_once(&mover, transaction, &keys).await;
    persist(&transaction, attempt).await
}

pub struct Location<S> {
    pub keys: KeyRange,
    pub servers: Vec<S>,
}

async fn locations_once<M: Mover>(
    mover: &M,
    transaction: &TransactionOf<M>,
    keys: &KeyRange,
) -> Result<Vec<Location<M::Server>>, Fault> {
    let mut locations = Vec::new();
    for shard in shards(mover, transaction, keys).await? {
        let (keys, servers) = (shard.region.keys, shard.placement.sources);
        let found = listings(transaction, servers.iter().copied()).await?;
        let missing = servers.iter().zip(&found);
        missing
            .filter(|(_, listing)| listing.is_none())
            .for_each(|(server, _)| {
                mover.report(
                    Event::new(Severity::Alarm, c"GetSourceServerInterfacesMissing")
                        .unnamed()
                        .detail(c"StorageServer", *server)
                        .detail(c"Range", &keys),
                );
            });
        locations.push(Location {
            keys,
            servers: found
                .iter()
                .flatten()
                .map(|listing| mover.server(listing))
                .collect::<Result<_, _>>()?,
        });
    }
    Ok(locations)
}

pub async fn locations<M: Mover>(
    mover: M,
    keys: KeyRange,
) -> Result<Vec<Location<M::Server>>, Fault> {
    let transaction = mover.database().begin(Dialect::Native);
    start_reading(&transaction);
    persist(&transaction, async |transaction| {
        let failure = |fault| {
            Some(
                Event::new(Severity::Alarm, c"GetSourceServerInterfacesError")
                    .unnamed()
                    .because(fault)
                    .detail(c"Range", &keys),
            )
        };
        narrated(&mover, failure, locations_once(&mover, transaction, &keys)).await
    })
    .await
}

pub struct Replication {
    pub primary: Vec<Option<Bytes>>,
    pub remote: Vec<Option<Bytes>>,
    pub regions: i32,
    pub team_size: i32,
}

impl Replication {
    fn serves(&self, datacenter: &Option<Bytes>) -> bool {
        self.primary.first() == Some(datacenter)
            || self.regions > 1 && self.remote.first() == Some(datacenter)
    }
}

fn replicas_key(datacenter: &Option<Bytes>) -> Bytes {
    let writer = Writer::bare().with(DATACENTER_REPLICAS);
    writer.optional_text(datacenter.as_ref()).finish()
}

fn datacenter_of(key: &Bytes) -> Option<Bytes> {
    Reader::new(&key[DATACENTER_REPLICAS.len()..]).optional_text()
}

fn encode_replicas(replicas: i32) -> Bytes {
    Writer::new(wire::DATACENTER_REPLICAS)
        .with(&replicas.to_le_bytes())
        .finish()
}

fn decode_replicas(value: &Bytes) -> Result<i32, Fault> {
    let mut reader = Reader::new(value);
    reader.release()?;
    Ok(reader.number())
}

fn start_changing(transaction: &impl Transaction) {
    transaction.claim(Privilege::ChangeSystemKeys);
    transaction.claim(Privilege::FirstInLine);
}

pub async fn update_replicas<M: Mover>(mover: M, wanted: Replication) -> Result<(), Fault> {
    let transaction = mover.database().begin(Dialect::Native);
    persist(&transaction, async |transaction| {
        start_changing(transaction);
        let known = transaction
            .select(&everything(DATACENTER_REPLICAS, Isolation::Serializable))
            .await?;
        for row in known.complete() {
            let served = wanted.serves(&datacenter_of(&row.key));
            match (served, decode_replicas(&row.value)? > wanted.team_size) {
                (true, true) => transaction.set(&row.key, &encode_replicas(wanted.team_size)),
                (true, false) => {}
                (false, _) => transaction.clear(&KeyRange::single(row.key.clone())),
            }
        }
        transaction.commit().await
    })
    .await
}

pub async fn claim_replicas<M: Mover>(
    mover: M,
    datacenter: Option<Bytes>,
    team_size: i32,
) -> Result<i32, Fault> {
    let transaction = mover.database().begin(Dialect::Native);
    let key = replicas_key(&datacenter);
    persist(&transaction, async |transaction| {
        start_changing(transaction);
        let known = transaction.get(&key).await?;
        let known = known.map_or(Ok(0), |value| decode_replicas(&value))?;
        if known < team_size {
            let reboot = Bytes::from_static(REBOOT_WHEN_DURABLE);
            transaction.set(&reboot, &Bytes::new());
        }
        if known != team_size {
            transaction.set(&key, &encode_replicas(team_size));
            transaction.commit().await?;
        }
        Ok(known)
    })
    .await
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Activity {
    Disabled,
    Enabled,
}

fn activity<M: Mover>(mover: &M, mode: Option<i32>) -> Activity {
    match mode != Some(0) && mover.is_enabled() {
        true => Activity::Enabled,
        false => Activity::Disabled,
    }
}

fn mode_event<M: Mover>(mover: &M, kind: &'static std::ffi::CStr, mode: i32) -> Event {
    Event::new(Severity::Debug, kind)
        .unnamed()
        .detail(c"Mode", i64::from(mode))
        .detail(c"IsDDEnabled", i64::from(mover.is_enabled()))
}

async fn activity_by_mode<M: Mover>(
    mover: &M,
    transaction: &TransactionOf<M>,
) -> Result<Activity, Fault> {
    start_reading(transaction);
    let mode = distribution_mode(transaction).await?;
    mode.iter().for_each(|mode| {
        mover.report(mode_event(mover, c"WaitForDDEnabled", *mode));
    });
    let found = activity(mover, mode);
    if found == Activity::Disabled {
        transaction.reset();
    }
    Ok(found)
}

pub async fn wait_until_enabled<M: Mover>(mover: M) -> Result<(), Fault> {
    let transaction = mover.database().begin(Dialect::Native);
    let mut found = Activity::Disabled;
    while found == Activity::Disabled {
        let pause = mover.rules().enabled_pause;
        mover.pause(pause, Priority::DATA_DISTRIBUTION).await?;
        match activity_by_mode(&mover, &transaction).await {
            Ok(activity) => found = activity,
            Err(fault) => transaction.recover(fault).await?,
        }
    }
    mover.report(Event::info(c"WaitForDDEnabledSucceeded").unnamed());
    Ok(())
}

async fn activity_once<M: Mover>(
    mover: &M,
    transaction: &TransactionOf<M>,
) -> Result<Activity, Fault> {
    start_reading(transaction);
    let mode = distribution_mode(transaction).await?;
    match (activity(mover, mode), mode) {
        (Activity::Enabled, None) => Ok(Activity::Enabled),
        (Activity::Enabled, Some(mode)) => {
            mover.report(mode_event(mover, c"IsDDEnabledSucceeded", mode));
            Ok(Activity::Enabled)
        }
        (Activity::Disabled, _) => {
            let owner = read_id(transaction, LEASE_OWNER).await?;
            let (found, kind) = match mover.is_enabled() && owner != MODE_LOCK {
                true => (Activity::Enabled, c"IsDDEnabledSucceeded"),
                false => (Activity::Disabled, c"IsDDEnabledFailed"),
            };
            mover.report(
                Event::new(Severity::Debug, kind)
                    .unnamed()
                    .detail(c"CurrentOwner", owner)
                    .detail(c"DDModeLock", MODE_LOCK)
                    .detail(c"IsDDEnabled", i64::from(mover.is_enabled())),
            );
            Ok(found)
        }
    }
}

pub async fn current_activity<M: Mover>(mover: M) -> Result<Activity, Fault> {
    let transaction = mover.database().begin(Dialect::Native);
    persist(&transaction, async |transaction| {
        activity_once(&mover, transaction).await
    })
    .await
}

pub async fn poll_lease<M: Mover>(mover: M, lease: Lease) -> Result<(), Fault> {
    mover.database().spend(Blank::Transaction);
    let mut held = Ok(());
    let mut latest = None;
    while held.is_ok() {
        let pause = mover.rules().lease_pause;
        mover.pause(pause, Priority::DEFAULT_DELAY).await?;
        let transaction = latest.insert(mover.database().begin_untraced(Dialect::Native));
        held = persist(transaction, async |transaction| {
            start_reading(transaction);
            lease.hold(&mover, transaction, Intent::Observe).await
        })
        .await;
    }
    held
}

pub async fn rebalance_ignored<M: Mover>(mover: M) -> Result<Option<Bytes>, Fault> {
    let transaction = mover.database().begin(Dialect::Native);
    persist(&transaction, async |transaction| {
        start_reading(transaction);
        transaction
            .get(&Bytes::from_static(REBALANCE_IGNORED))
            .await
    })
    .await
}

pub async fn await_print_signal<M: Mover>(mover: M) -> Result<(), Fault> {
    let transaction = mover.database().begin(Dialect::ReadsItsWrites);
    persist(&transaction, async |transaction| {
        transaction.claim(Privilege::ChangeSystemKeys);
        let signal = transaction.watch(&Bytes::from_static(PRINT_TEAMS));
        transaction.commit().await?;
        signal.await
    })
    .await
}

pub trait Roster<T> {
    fn load(&self, transaction: &T) -> Operation<()>;
}

pub async fn take_roster<M: Mover>(
    mover: M,
    roster: impl Roster<TransactionOf<M>>,
) -> Result<Version, Fault> {
    let transaction = mover.database().begin(Dialect::Native);
    persist(&transaction, async |transaction| {
        start_reading(transaction);
        roster.load(transaction).await?;
        transaction.read_version().await
    })
    .await
}
