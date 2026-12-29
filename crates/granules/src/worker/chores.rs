use std::rc::Rc;

use bytes::Bytes;
use crustacean_backup::database::{Attempt, Database, Dialect, Privilege, Transaction, persevere};
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{
    event::Event, eventual::Eventual, fault::Fault, priority::Priority, promise::Promised,
};
use futures::{
    FutureExt,
    future::{Either, select},
    try_join,
};

use crate::{
    records::{MANAGER_EPOCH, affinity_key, decoded_epoch, worker_key},
    tenants::stored_listings,
    worker::{
        desk::{Desk, Room},
        granule::{Granule, Streaming},
        shortlist::Shortlist,
        world::{After, Answer, Budget, Counter, Feed, FlushRequest, World},
        writing::Reservation,
    },
};

const WRONG_SHARD: Fault = Fault::genuine(ErrorCode::WRONG_SHARD_SERVER);
const LAST_TENANT: &[u8] = b"\xff/tenant/lastId";
const COMPACTION_SPACING: f64 = 1.0;
const PATIENT_READER: &[Privilege] = &[Privilege::FirstInLine, Privilege::LockAware];
const SYSTEM_READER: &[Privilege] = &[
    Privilege::ReadSystemKeys,
    Privilege::FirstInLine,
    Privilege::LockAware,
];
const SYSTEM_WRITER: &[Privilege] = &[
    Privilege::SystemKeys,
    Privilege::FirstInLine,
    Privilege::LockAware,
];

async fn either(
    one: impl Future<Output = Result<(), Fault>> + Unpin,
    other: impl Future<Output = Result<(), Fault>> + Unpin,
) -> Result<(), Fault> {
    match select(one, other).await {
        Either::Left((settled, _)) | Either::Right((settled, _)) => settled,
    }
}

pub async fn check_read_versions<W: World>(desk: Rc<Desk<W>>) -> Result<(), Fault> {
    let world = &desk.world;
    let transaction = world.database().begin(Dialect::Native);
    let mut checking = Ok(());
    let mut idle: Eventual<()>;
    while checking.is_ok() {
        idle = Eventual::launch(world.pause(desk.knobs.grv_idle, Priority::DEFAULT_DELAY));
        while desk.grv.waiting() == 0 && !idle.is_settled() {
            either(desk.grv_wanted().promised(), idle.clone().into_future()).await?;
            desk.forget_grv_wish();
        }
        let batching = world.pause(desk.knobs.grv_batching, Priority::DEFAULT_DELAY);
        either(batching, idle.clone().into_future()).await?;
        transaction.reset()?;
        let checked = async {
            PATIENT_READER
                .iter()
                .try_for_each(|privilege| transaction.claim(*privilege))?;
            desk.note_grv(transaction.read_version().await?);
            world.count(Counter::CommitChecks, 1);
            Ok(())
        };
        checking = match Attempt::on(&transaction).settle(checked).await {
            Ok(()) => Ok(()),
            Err(fault) => transaction.recover(fault).await,
        };
    }
    checking
}

pub async fn drive_compactions<W: World>(desk: Rc<Desk<W>>) -> Result<(), Fault> {
    let world = &desk.world;
    let mut idle = true;
    let mut driving = Ok(());
    while driving.is_ok() {
        if idle {
            desk.compaction_wanted().promised().await?;
            desk.forget_compaction_wish();
            world.pause(0.0, Priority::DEFAULT_DELAY).await?;
        }
        let mut shortlist = Shortlist::new(desk.knobs.read_driven_parallelism);
        desk.roster
            .active()
            .into_iter()
            .filter_map(|post| post.tenure.serving)
            .filter_map(|serving| {
                let urgency = serving.granule.urgency(&desk.knobs);
                urgency.map(|weight| (weight, serving.granule.clone()))
            })
            .for_each(|(weight, granule)| shortlist.offer(weight, granule));
        let settling: Vec<Eventual<()>> = std::iter::from_fn(|| shortlist.pop())
            .map(|granule| hasten(&desk, &granule))
            .collect();
        idle = settling.is_empty();
        if !idle {
            let settled = Eventual::<()>::all(settling);
            let spaced = world.pause(COMPACTION_SPACING, Priority::DEFAULT_DELAY);
            driving = try_join!(settled.into_future(), spaced).map(|_| ());
        }
    }
    driving
}

fn hasten<W: World>(desk: &Desk<W>, granule: &Rc<Granule<W>>) -> Eventual<()> {
    desk.world.count(Counter::ReadDrivenCompactions, 1);
    let durable = granule.durable_snapshot.get();
    let settled = either_settled(
        granule.durable_snapshot.at_least(Version(durable.0 + 1)),
        granule.cancelled.promised(),
    );
    granule.haste().settle(Ok(()));
    settled
}

fn either_settled(one: Promised<()>, other: Promised<()>) -> Eventual<()> {
    Eventual::launch(either(one, other))
}

pub async fn watch_tenants<W: World>(desk: Rc<Desk<W>>) -> Result<(), Fault> {
    let world = &desk.world;
    let transaction = world.database().begin(Dialect::ReadsItsWrites);
    let mut watching = Ok(());
    let mut watch: Option<Eventual<()>> = None;
    while watching.is_ok() {
        let refreshed = async {
            SYSTEM_WRITER
                .iter()
                .try_for_each(|privilege| transaction.claim(*privilege))?;
            let listings = stored_listings(&transaction, desk.knobs.most_tenants).await?;
            desk.tenants.add(listings);
            let changed = Eventual::launch(transaction.watch(LAST_TENANT));
            drop(watch.replace(changed.clone()));
            transaction.commit().await?;
            desk.note_grv(transaction.read_version().await?);
            changed.await?;
            transaction.reset()
        };
        watching = match Attempt::on(&transaction).settle(refreshed).await {
            Ok(()) => Ok(()),
            Err(fault) => transaction.recover(fault).await,
        };
    }
    watching
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Registration {
    Listed,
    Removed,
}

pub async fn watch_removal<W: World>(desk: Rc<Desk<W>>) -> Result<(), Fault> {
    let database = desk.world.database();
    database.discard_unbound(Dialect::ReadsItsWrites);
    let key = worker_key(desk.id());
    let mut kept = None;
    let mut watch: Option<Eventual<()>> = None;
    let mut registration = Registration::Listed;
    while registration == Registration::Listed {
        let transaction = database.begin(Dialect::ReadsItsWrites);
        drop(kept.replace(transaction.clone()));
        let observed = async {
            SYSTEM_READER
                .iter()
                .try_for_each(|privilege| transaction.claim(*privilege))?;
            match transaction.get(&key).await? {
                None => Ok(Registration::Removed),
                Some(_) => {
                    let changed = Eventual::launch(transaction.watch(&key));
                    drop(watch.replace(changed.clone()));
                    transaction.commit().await?;
                    changed.await?;
                    Ok(Registration::Listed)
                }
            }
        };
        registration = match Attempt::on(&transaction).settle(observed).await {
            Ok(registration) => registration,
            Err(fault) => transaction
                .recover(fault)
                .await
                .map(|()| Registration::Listed)?,
        };
    }
    Ok(())
}

pub async fn register<W: World>(desk: &Desk<W>, previous: Option<Bytes>) -> Result<(), Fault> {
    let world = &desk.world;
    let transaction = world.database().begin(Dialect::ReadsItsWrites);
    let key = worker_key(desk.id());
    world.report(Event::info(c"BlobWorkerRegister"));
    persevere(&transaction, SYSTEM_WRITER, async |transaction| {
        if let Some(affinity) = &previous {
            transaction.set(&affinity_key(desk.id()), affinity)?;
        }
        transaction.guard_reads(&KeyRange::single(key.clone()))?;
        transaction.set(&key, &world.registration())?;
        let epoch = transaction.get(MANAGER_EPOCH).await?;
        let epoch = epoch.ok_or_else(|| Fault::violated("a blob manager has an epoch"))?;
        desk.standing(decoded_epoch(&epoch)?);
        transaction.commit().await?;
        world.report(Event::info(c"BlobWorkerRegistered"));
        Ok(())
    })
    .await
}

pub async fn crowd_writes<W: World>(desk: Rc<Desk<W>>) -> Result<(), Fault> {
    let world = &desk.world;
    let left = (1.0 + 2.0 * world.uniform()) * desk.knobs.delta_file_bytes as f64;
    let amount = desk.knobs.delta_budget - left as i64;
    match amount <= 0 {
        true => Ok(()),
        false => {
            world.take(Budget::DeltaWrites, amount).await?;
            let _reservation = Reservation::new(desk.clone(), Budget::DeltaWrites, amount);
            let seconds = world.between(10..60) as f64;
            let mut over = Eventual::launch(world.pause(seconds, Priority::DEFAULT_DELAY))
                .into_future()
                .map(|over| over.map(|()| true))
                .boxed_local();
            let mut crowding = true;
            while crowding {
                let check = async { world.pause(5.0, Priority::DEFAULT_DELAY).await }.boxed_local();
                crowding = match select(&mut over, check).await {
                    Either::Left((over, _)) => over.map(|over| !over)?,
                    Either::Right((checked, _)) => checked.map(|()| !world.is_hurried())?,
                };
            }
            Ok(())
        }
    }
}

pub async fn crowd_memory<W: World>(desk: Rc<Desk<W>>) -> Result<(), Fault> {
    let world = &desk.world;
    let mut crowding = true;
    while crowding {
        let seconds = world.between(5..20) as f64;
        world.pause_about(seconds, Priority::DEFAULT_DELAY).await?;
        crowding = !world.is_hurried();
        desk.room.set(match (crowding, desk.room.get()) {
            (true, Room::Free) => Room::Full,
            (true, Room::Full) | (false, _) => Room::Free,
        });
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Flushing {
    Waiting,
    Durable,
    Refused,
}

pub async fn flush<W: World>(
    desk: Rc<Desk<W>>,
    request: FlushRequest,
    answer: W::Done,
) -> Result<(), Fault> {
    desk.world.count(Counter::FlushRequests, 1);
    let post = desk.roster.containing(&request.range);
    let matching = match request.epoch {
        -1 => {
            post.range.begin() <= request.range.begin() && request.range.end() <= post.range.end()
        }
        _ => post.range == request.range,
    };
    let granule = post
        .tenure
        .serving
        .map(|serving| serving.granule.clone())
        .filter(|granule| matching && granule.is_active());
    let outcome = match granule {
        None => Err(WRONG_SHARD),
        Some(granule) => match flush_granule(&granule, &request).await? {
            Flushing::Durable => Ok(()),
            Flushing::Waiting | Flushing::Refused => Err(WRONG_SHARD),
        },
    };
    answer.send(outcome);
    Ok(())
}

async fn unless_cancelled<W: World>(
    granule: &Granule<W>,
    work: Promised<()>,
) -> Result<Flushing, Fault> {
    match select(work, granule.cancelled.promised()).await {
        Either::Left((settled, _)) => settled.map(|()| Flushing::Durable),
        Either::Right((cancelled, _)) => cancelled.map(|()| Flushing::Refused),
    }
}

async fn flush_granule<W: World>(
    granule: &Rc<Granule<W>>,
    request: &FlushRequest,
) -> Result<Flushing, Fault> {
    match unless_cancelled(granule, granule.readable.promised()).await? {
        Flushing::Durable => {
            let version = granule.revise(|progress| {
                let written = progress.pending_snapshot < request.version
                    && progress.pending_delta >= request.version;
                match (request.after, written) {
                    (After::Nothing, _) => request.version,
                    (After::Compaction, written) => {
                        let version = match written {
                            true => Version(progress.pending_delta.0 + 1),
                            false => request.version,
                        };
                        progress.compact_after = progress.compact_after.max(version);
                        version
                    }
                }
            });
            let mut flushing = Flushing::Waiting;
            while flushing == Flushing::Waiting {
                flushing = attempt_flush(granule, version).await?;
            }
            match (flushing, request.after) {
                (Flushing::Durable, After::Compaction) => {
                    unless_cancelled(granule, granule.durable_snapshot.at_least(version)).await
                }
                (settled, _) => Ok(settled),
            }
        }
        refused => Ok(refused),
    }
}

async fn attempt_flush<W: World>(
    granule: &Rc<Granule<W>>,
    version: Version,
) -> Result<Flushing, Fault> {
    let pending = || granule.progress.get().pending_delta;
    let streaming = match (version > pending(), granule.feed.get()) {
        (false, _) => Streaming::Reached,
        (true, None) => Streaming::Cancelled,
        (true, Some(feed)) if feed.version() >= version => Streaming::Reached,
        (true, Some(_)) => granule.wait_until_cancelled_or_streamed(version).await?,
    };
    match streaming {
        Streaming::Cancelled | Streaming::Behind => Ok(Flushing::Refused),
        Streaming::Reached => {
            let demands = granule.flush_demand();
            if version > pending() && version > demands.get() {
                demands.set(version);
            }
            drop(demands);
            let durable = select(
                granule.durable_delta.at_least(version),
                granule.feed.next_change(),
            );
            match select(durable, granule.cancelled.promised()).await {
                Either::Left((Either::Left((durable, _)), _)) => {
                    durable.map(|()| Flushing::Durable)
                }
                Either::Left((Either::Right((switched, _)), _)) => {
                    switched.map(|()| Flushing::Waiting)
                }
                Either::Right((cancelled, _)) => cancelled.map(|()| Flushing::Refused),
            }
        }
    }
}
