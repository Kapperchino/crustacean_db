use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    tasks::awaited,
};

const STAMP: [u8; 10] = [0; 10];
const STAMP_PLACE_BYTES: usize = 4;
const MOST_FAILURES: usize = 10;
const PENANCE: f64 = 10.0;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Report {
    pub name: Bytes,
    pub body: Bytes,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Slicing {
    pub bytes: usize,
    pub id: Bytes,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Chunk {
    pub key: Bytes,
    pub value: Bytes,
}

impl Chunk {
    fn size(&self) -> usize {
        self.key.len() + self.value.len()
    }

    fn stored_size(&self) -> usize {
        self.size() - STAMP_PLACE_BYTES
    }
}

impl Report {
    pub fn chunks(&self, prefix: &[u8], slicing: &Slicing) -> Vec<Chunk> {
        let count = self.body.len().div_ceil(slicing.bytes) as u32;
        let slash: &[u8] = match self.name.is_empty() {
            true => b"",
            false => b"/",
        };
        (0..self.body.len())
            .step_by(slicing.bytes)
            .zip(1u32..)
            .map(|(start, number)| Chunk {
                key: [
                    prefix,
                    &STAMP,
                    b"/",
                    &slicing.id,
                    b"/",
                    &number.to_be_bytes(),
                    &count.to_be_bytes(),
                    b"/",
                    &self.name,
                    slash,
                    &(prefix.len() as u32).to_le_bytes(),
                ]
                .concat()
                .into(),
                value: self
                    .body
                    .slice(start..self.body.len().min(start + slicing.bytes)),
            })
            .collect()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Opening {
    Checked,
    Forced,
}

pub fn batch(chunks: &[Chunk], capacity: usize, opening: Opening) -> &[Chunk] {
    let forced = match opening {
        Opening::Checked => 0,
        Opening::Forced => 1,
    };
    let count = chunks
        .iter()
        .scan(0, |bytes, chunk| {
            *bytes += chunk.size();
            Some(*bytes)
        })
        .take_while(|bytes| *bytes <= capacity)
        .count();
    &chunks[..count.max(forced).min(chunks.len())]
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Lot {
    Lost,
    Won,
}

#[derive(Clone, Debug)]
pub struct Terms {
    pub prefix: Bytes,
    pub least_capacity: usize,
    pub most_read: i64,
}

pub trait Profiling: Host {
    fn refresh(&self) -> Operation<()>;
    fn rest(&self) -> f64;
    fn reports(&self) -> Vec<Report>;
    fn slicing(&self) -> Slicing;
    fn capacity(&self) -> usize;
    fn forget_reports(&self);
    fn configured(&self) -> Operation<()>;
    fn lot(&self) -> Lot;
    fn most_kept(&self) -> i64;
    fn begin(&self);
    fn put(&self, chunk: &Chunk);
    fn count(&self, bytes: i64);
    fn commit(&self) -> Operation<()>;
    fn recover(&self, fault: Fault) -> Operation<()>;
    fn lament(&self, fault: Fault, bytes: usize);
    fn give_up(&self, fault: Fault);
    fn announce_trim(&self);
    fn read_total(&self) -> Operation<()>;
    fn total(&self) -> Option<i64>;
    fn read_oldest(&self, bytes: i64) -> Operation<()>;
    fn oldest(&self) -> Vec<i64>;
    fn clear_oldest(&self, rows: usize, bytes: i64);
}

async fn write_once(profiling: &impl Profiling, chunks: &[Chunk]) -> Result<(), Fault> {
    profiling.begin();
    chunks.iter().for_each(|chunk| profiling.put(chunk));
    profiling.count(chunks.iter().map(|chunk| chunk.stored_size() as i64).sum());
    profiling.commit().await
}

async fn write(profiling: &impl Profiling, chunks: &[Chunk]) -> Result<(), Fault> {
    let mut failures = 0;
    let mut outcome = write_once(profiling, chunks).await;
    while let Err(fault) = outcome {
        failures += 1;
        match failures == MOST_FAILURES {
            true => Err(fault),
            false => Ok(()),
        }?;
        awaited(profiling.recover(fault)).await?;
        outcome = write_once(profiling, chunks).await;
    }
    Ok(())
}

fn halved(capacity: usize, terms: &Terms) -> Result<usize, Fault> {
    let capacity = capacity / 2;
    match capacity >= terms.least_capacity {
        true => Ok(capacity),
        false => Err(Fault::genuine(ErrorCode::INTERNAL_ERROR)),
    }
}

async fn send(profiling: &impl Profiling, chunks: &[Chunk], terms: &Terms) -> Result<(), Fault> {
    let mut capacity = profiling.capacity();
    let mut opening = Opening::Checked;
    let mut rest = chunks;
    while !rest.is_empty() {
        let next = batch(rest, capacity, opening);
        (rest, opening) = match write(profiling, next).await {
            Ok(()) => (&rest[next.len()..], Opening::Forced),
            Err(fault) if fault.code == ErrorCode::TRANSACTION_TOO_LARGE => {
                capacity = halved(capacity, terms)?;
                (rest, Opening::Checked)
            }
            Err(fault) => {
                profiling.lament(fault, next.iter().map(Chunk::size).sum());
                Err(fault)?
            }
        };
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Trim {
    Unfinished,
    Finished,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Excess {
    pub rows: usize,
    pub bytes: i64,
}

impl Excess {
    pub fn of(rows: &[i64], excess: i64) -> Self {
        let sums: Vec<i64> = rows
            .iter()
            .scan(0, |bytes, row| {
                *bytes += row;
                Some(*bytes)
            })
            .collect();
        let rows = sums.partition_point(|bytes| *bytes < excess) + 1;
        let rows = rows.min(sums.len());
        Self {
            rows,
            bytes: sums[..rows].last().copied().unwrap_or(0),
        }
    }
}

async fn clear_excess(
    profiling: &impl Profiling,
    excess: i64,
    terms: &Terms,
) -> Result<Trim, Fault> {
    awaited(profiling.read_oldest(excess.min(terms.most_read))).await?;
    let found = Excess::of(&profiling.oldest(), excess);
    if found.bytes != 0 {
        profiling.clear_oldest(found.rows, found.bytes);
        profiling.count(-found.bytes);
        profiling.commit().await?;
    }
    Ok(match excess <= found.bytes {
        true => Trim::Finished,
        false => Trim::Unfinished,
    })
}

async fn trim_once(profiling: &impl Profiling, terms: &Terms, kept: i64) -> Result<Trim, Fault> {
    profiling.begin();
    awaited(profiling.read_total()).await?;
    match profiling.total() {
        Some(total) if total >= kept => clear_excess(profiling, total - kept, terms).await,
        Some(_) | None => Ok(Trim::Finished),
    }
}

async fn trim(profiling: &impl Profiling, terms: &Terms) -> Result<(), Fault> {
    let kept = profiling.most_kept();
    profiling.announce_trim();
    let mut trim = Trim::Unfinished;
    while trim == Trim::Unfinished {
        trim = match trim_once(profiling, terms, kept).await {
            Ok(trim) => trim,
            Err(fault) => {
                awaited(profiling.recover(fault)).await?;
                Trim::Unfinished
            }
        };
    }
    Ok(())
}

async fn upload_once(profiling: &impl Profiling, terms: &Terms) -> Result<(), Fault> {
    let chunks: Vec<Chunk> = profiling
        .reports()
        .iter()
        .flat_map(|report| report.chunks(&terms.prefix, &profiling.slicing()))
        .collect();
    send(profiling, &chunks, terms).await?;
    profiling.forget_reports();
    awaited(profiling.configured()).await?;
    if !chunks.is_empty() && profiling.lot() == Lot::Won {
        trim(profiling, terms).await?;
    }
    profiling
        .pause(profiling.rest(), Priority::DEFAULT_DELAY)
        .await
}

pub async fn upload(profiling: impl Profiling, terms: Terms) -> Result<(), Fault> {
    loop {
        awaited(profiling.refresh()).await?;
        if let Err(fault) = upload_once(&profiling, &terms).await {
            profiling.forget_reports();
            profiling.give_up(fault);
            profiling.pause(PENANCE, Priority::DEFAULT_DELAY).await?;
        }
    }
}
