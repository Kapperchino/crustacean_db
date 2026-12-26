use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

use crate::{scan::Stored, shard_assignment::Availability};

const LATEST: Version = Version(-2);
const NEVER: Version = Version(-1);
const END: &[u8] = b"\xff\xff";
const SETTLING: f64 = 0.0001;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Table {
    PendingCheckpoints,
    Checkpoints,
    Available,
    Assigned,
    Feeds,
    Tenants,
    Shards,
    Moves,
}

impl Table {
    fn prefix(self) -> usize {
        match self {
            Self::PendingCheckpoints => b"\xff\xffPendingCheckpoint/".len(),
            Self::Checkpoints => b"\xff\xffCheckpoint/".len(),
            Self::Available => b"\xff\xffShardAvailable/".len(),
            Self::Assigned => b"\xff\xffShardAssigned/".len(),
            Self::Feeds => b"\xff\xffCF/".len(),
            Self::Tenants => b"\xff\xffTM/".len(),
            Self::Shards => b"\xff\xffStorageServerShard/".len(),
            Self::Moves => b"\xff\xffMoveInShard/".len(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Layout {
    Ranges,
    PhysicalShards,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Identity {
    pub version: Version,
    pub layout: Layout,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recollection {
    Nothing,
    Server,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Share {
    None,
    Arriving,
    Partial,
    Whole,
}

pub trait Archive {
    type Host: Host;
    type Row: Stored;
    fn host(&self) -> &Self::Host;
    fn open(&self);
    fn facts_read(&self) -> Operation<()>;
    fn tables_read(&self) -> Operation<()>;
    fn sample_outlined(&self) -> Operation<()>;
    fn begin(&self) -> Recollection;
    fn abandon(&self);
    fn identify(&self) -> Result<Identity, Fault>;
    fn rows(&self, table: Table) -> &[Self::Row];
    fn count(&self, table: Table);
    fn restore(&self, table: Table, row: usize) -> Result<(), Fault>;
    fn merge_feeds(&self);
    fn mark(&self, range: &KeyRange, newest: Version);
    fn is_marked(&self, range: &KeyRange, newest: Version) -> bool;
    fn assign(&self, range: &KeyRange, availability: Availability) -> Result<(), Fault>;
    fn marked(&self, newest: Version) -> Vec<KeyRange>;
    fn erase(&self, range: &KeyRange) -> Result<(), Fault>;
    fn validate(&self) -> Result<(), Fault>;
    fn admit_sample(&self);
    fn begin_shards(&self);
    fn share(&self, row: usize, range: &KeyRange) -> Result<Share, Fault>;
    fn place_share(&self) -> Result<(), Fault>;
    fn check_readable(&self, range: &KeyRange) -> Result<(), Fault>;
    fn renew(&self, range: &KeyRange) -> Result<(), Fault>;
    fn check_available(&self, range: &KeyRange, availability: Availability) -> Result<(), Fault>;
    fn check_assigned(&self, range: &KeyRange, availability: Availability) -> Result<(), Fault>;
    fn finish_shards(&self) -> Result<(), Fault>;
}

async fn give_way(archive: &impl Archive) -> Result<(), Fault> {
    match archive.host().give_way(Priority::DEFAULT_YIELD) {
        Some(turn) => turn.await,
        None => Ok(()),
    }
}

fn stretch(archive: &impl Archive, table: Table, row: usize) -> Result<KeyRange, Fault> {
    let rows = archive.rows(table);
    let bound = |row: &_| Bytes::copy_from_slice(&Stored::key(row)[table.prefix()..]);
    let end = rows.get(row + 1).map_or(Bytes::from_static(END), bound);
    KeyRange::new(bound(&rows[row]), end).map_err(Fault::genuine)
}

fn availability(archive: &impl Archive, table: Table, row: usize) -> Availability {
    match archive.rows(table)[row].value() {
        b"0" => Availability::Absent,
        _ => Availability::Present,
    }
}

fn whole(range: KeyRange) -> Result<KeyRange, Fault> {
    (!range.is_empty())
        .then_some(range)
        .ok_or_else(|| Fault::violated("a stored range is not empty"))
}

async fn restore(archive: &impl Archive, table: Table) -> Result<(), Fault> {
    for row in 0..archive.rows(table).len() {
        archive.restore(table, row)?;
        give_way(archive).await?;
    }
    Ok(())
}

async fn restore_available(archive: &impl Archive) -> Result<(), Fault> {
    for row in 0..archive.rows(Table::Available).len() {
        let range = whole(stretch(archive, Table::Available, row)?)?;
        let newest = match availability(archive, Table::Available, row) {
            Availability::Absent => NEVER,
            _ => LATEST,
        };
        archive.mark(&range, newest);
        give_way(archive).await?;
    }
    Ok(())
}

fn check_unmarked(archive: &impl Archive, range: &KeyRange) -> Result<(), Fault> {
    archive
        .is_marked(range, NEVER)
        .then_some(())
        .ok_or_else(|| Fault::violated("a range of another server holds no data"))
}

async fn restore_assigned(archive: &impl Archive) -> Result<(), Fault> {
    for row in 0..archive.rows(Table::Assigned).len() {
        let range = whole(stretch(archive, Table::Assigned, row)?)?;
        let availability = availability(archive, Table::Assigned, row);
        archive.assign(&range, availability)?;
        if availability == Availability::Absent {
            check_unmarked(archive, &range)?;
        }
        give_way(archive).await?;
    }
    Ok(())
}

async fn restore_share(archive: &impl Archive, row: usize) -> Result<(), Fault> {
    let range = stretch(archive, Table::Shards, row)?;
    match archive.share(row, &range)? {
        Share::None => check_unmarked(archive, &range),
        share => {
            archive.place_share()?;
            match share {
                Share::Whole => archive.check_readable(&range)?,
                Share::Arriving => archive.renew(&range)?,
                Share::None | Share::Partial => {}
            }
            give_way(archive).await
        }
    }
}

async fn restore_shards(archive: &impl Archive) -> Result<(), Fault> {
    archive.begin_shards();
    restore(archive, Table::Moves).await?;
    for row in 0..archive.rows(Table::Shards).len() {
        restore_share(archive, row).await?;
    }
    for row in 0..archive.rows(Table::Available).len() {
        let range = whole(stretch(archive, Table::Available, row)?)?;
        archive.check_available(&range, availability(archive, Table::Available, row))?;
        give_way(archive).await?;
    }
    for row in 0..archive.rows(Table::Assigned).len() {
        let range = whole(stretch(archive, Table::Assigned, row)?)?;
        archive.check_assigned(&range, availability(archive, Table::Assigned, row))?;
        give_way(archive).await?;
    }
    archive.finish_shards()
}

async fn recollect_server(archive: &impl Archive) -> Result<(), Fault> {
    let identity = archive.identify()?;
    restore(archive, Table::PendingCheckpoints).await?;
    restore(archive, Table::Checkpoints).await?;
    archive.count(Table::Available);
    restore_available(archive).await?;
    [Table::Assigned, Table::Shards, Table::Moves]
        .into_iter()
        .for_each(|table| archive.count(table));
    match identity.layout {
        Layout::PhysicalShards => restore_shards(archive).await?,
        Layout::Ranges => restore_assigned(archive).await?,
    }
    archive.count(Table::Feeds);
    restore(archive, Table::Feeds).await?;
    archive.merge_feeds();
    restore(archive, Table::Tenants).await?;
    archive
        .host()
        .pause(SETTLING, Priority::DEFAULT_DELAY)
        .await?;
    if identity.layout == Layout::Ranges {
        archive
            .marked(NEVER)
            .iter()
            .try_for_each(|range| archive.erase(range))?;
    }
    archive.validate()?;
    archive.admit_sample();
    Ok(())
}

pub async fn recollect(archive: impl Archive) -> Result<Recollection, Fault> {
    archive.open();
    archive.facts_read().await?;
    archive.tables_read().await?;
    archive.sample_outlined().await?;
    let recollection = archive.begin();
    match recollection {
        Recollection::Nothing => archive.abandon(),
        Recollection::Server => recollect_server(&archive).await?,
    }
    Ok(recollection)
}
