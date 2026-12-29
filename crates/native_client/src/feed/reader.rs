use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    tasks::awaited,
    witness::witnessed,
};

use super::cache::{Cached, Opening, Reading, Recording, opening};

const FINISHED: Fault = Fault::genuine(ErrorCode::END_OF_STREAM);
const POPPED: Fault = Fault::genuine(ErrorCode::CHANGE_FEED_POPPED);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Store {
    Absent,
    Present,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Supply {
    Open,
    Exhausted,
    Ended,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Page {
    pub rows: usize,
    pub supply: Supply,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Sent {
    Nothing,
    Mutations,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Shipment {
    pub sent: Sent,
    pub supply: Supply,
}

pub trait Reader: Host {
    fn store(&self) -> Store;
    fn store_filled(&self) -> Operation<()>;
    fn learn_prefix(&self) -> Operation<()>;
    fn cached(&self) -> Option<Cached>;
    fn reading(&self) -> Reading;
    fn load(&self) -> Operation<()>;
    fn page(&self) -> Page;
    fn send(&self, row: usize) -> Result<Shipment, Fault>;
    fn consumed(&self) -> Operation<()>;
    fn return_sent(&self);
    fn step(&self);
    fn record(&self, recording: Recording);
    fn follow(&self) -> Operation<()>;
    fn end(&self, fault: Fault);
    fn retire(&self);
}

async fn send_page(reader: &impl Reader, page: Page) -> Result<Supply, Fault> {
    let mut supply = page.supply;
    let mut rows = 0..page.rows;
    while supply != Supply::Ended
        && let Some(row) = rows.next()
    {
        let shipment = reader.send(row)?;
        if shipment.sent == Sent::Mutations {
            awaited(reader.consumed()).await?;
            reader.pause(0.0, Priority::DEFAULT_DELAY).await?;
            reader.return_sent();
        }
        reader.step();
        if shipment.supply == Supply::Ended {
            supply = Supply::Ended;
        }
    }
    Ok(supply)
}

async fn read_disk(reader: &impl Reader) -> Result<Supply, Fault> {
    let mut supply = Supply::Open;
    while supply == Supply::Open {
        awaited(reader.load()).await?;
        supply = send_page(reader, reader.page()).await?;
    }
    Ok(supply)
}

async fn open(reader: &impl Reader) -> Result<(), Fault> {
    reader.store_filled().await?;
    reader.learn_prefix().await?;
    let ending = match opening(reader.cached(), reader.reading().begin) {
        Opening::Popped => Some(POPPED),
        Opening::ReadDisk => (read_disk(reader).await? == Supply::Ended).then_some(FINISHED),
        Opening::Skip => None,
    };
    match ending {
        Some(ending) => {
            reader.end(ending);
            Ok(())
        }
        None => {
            reader.record(reader.reading().recording(reader.cached()));
            reader.follow().await
        }
    }
}

async fn run(reader: &impl Reader) -> Result<(), Fault> {
    match reader.store() {
        Store::Absent => reader.follow().await,
        Store::Present => open(reader).await,
    }
}

pub async fn read_feed(reader: impl Reader) -> Result<(), Fault> {
    witnessed(|_| reader.retire(), run(&reader)).await?;
    reader.retire();
    Ok(())
}
