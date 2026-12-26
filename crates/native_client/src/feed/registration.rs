use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    tasks::awaited,
};

const UNREGISTERED: Fault = Fault::genuine(ErrorCode::CHANGE_FEED_NOT_REGISTERED);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Entry {
    Known,
    Missing,
}

pub trait Registry: Host {
    fn is_cached(&self) -> bool;
    fn prepare(&self) -> Result<(), Fault>;
    fn read_version(&self) -> Operation<i64>;
    fn reset(&self);
    fn read(&self) -> Operation<()>;
    fn entry(&self) -> Entry;
    fn complain(&self);
    fn keep(&self) -> Result<(), Fault>;
    fn recover(&self, fault: Fault) -> Operation<()>;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Search {
    Open,
    Found,
}

async fn look_up(registry: &impl Registry, begin: Version, rest: f64) -> Result<Search, Fault> {
    registry.prepare()?;
    let read_version = registry.read_version().await?;
    match read_version < begin.0 {
        true => {
            registry.pause(rest, Priority::DEFAULT_DELAY).await?;
            registry.reset();
            Ok(Search::Open)
        }
        false => {
            registry.read().await?;
            match registry.entry() {
                Entry::Missing => {
                    registry.complain();
                    Err(UNREGISTERED)
                }
                Entry::Known => registry.keep().map(|()| Search::Found),
            }
        }
    }
}

pub async fn find_range(registry: impl Registry, begin: Version, rest: f64) -> Result<(), Fault> {
    let mut search = match registry.is_cached() {
        true => Search::Found,
        false => Search::Open,
    };
    while search == Search::Open {
        search = match look_up(&registry, begin, rest).await {
            Ok(search) => search,
            Err(fault) => awaited(registry.recover(fault))
                .await
                .map(|()| Search::Open)?,
        };
    }
    Ok(())
}

pub trait Record: Host {
    fn prepare(&self) -> Result<(), Fault>;
    fn read(&self) -> Operation<()>;
    fn entry(&self) -> Entry;
    fn popped(&self) -> Result<Version, Fault>;
    fn complain(&self);
    fn write(&self);
    fn commit(&self) -> Operation<()>;
    fn recover(&self, fault: Fault) -> Operation<()>;
}

async fn pop_once(record: &impl Record, version: Version) -> Result<(), Fault> {
    record.prepare()?;
    record.read().await?;
    match record.entry() {
        Entry::Missing => {
            record.complain();
            Err(UNREGISTERED)
        }
        Entry::Known => {
            if version > record.popped()? {
                record.write();
            }
            record.commit().await
        }
    }
}

pub async fn pop_by_transaction(record: impl Record, version: Version) -> Result<(), Fault> {
    let mut outcome = pop_once(&record, version).await;
    while let Err(fault) = outcome {
        record.recover(fault).await?;
        outcome = pop_once(&record, version).await;
    }
    Ok(())
}
