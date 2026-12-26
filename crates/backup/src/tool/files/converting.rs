use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::{event::Severity, fault::Fault, host::Host};

use crate::{
    change::{Change, Decoded},
    container::{
        entry::LogEntry,
        listing::{ALWAYS, Inventory, NewLog, log_path},
        shelf::{Shelf, by_versions, sorted},
    },
    file::{logs::hashed, submission::Place, writing::LogBlocks},
    services::LogFile,
    tool::{
        console::Console,
        files::{
            conversion::Conversion,
            merging::Merged,
            request::{FIRST, tell_contents},
        },
        office::Office,
    },
    trace::unsigned,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct ConvertKnobs {
    pub protocol: u64,
    pub chunk_bytes: i64,
    pub versions_per_hash: i64,
    pub block_bytes: i32,
}

struct Batch {
    version: Version,
    text: Vec<u8>,
}

impl Batch {
    fn new(version: Version) -> Self {
        Self {
            version,
            text: Vec::new(),
        }
    }

    fn push(&mut self, change: &Change) {
        [change.first.len(), change.second.len()]
            .into_iter()
            .fold(
                u32::from(change.kind.0).to_le_bytes().to_vec(),
                |header, length| [header, (length as u32).to_le_bytes().to_vec()].concat(),
            )
            .into_iter()
            .chain(change.first.iter().copied())
            .chain(change.second.iter().copied())
            .for_each(|byte| self.text.push(byte));
    }

    fn key(&self, part: u32, versions_per_hash: i64) -> Bytes {
        let Version(version) = self.version;
        let hash = hashed((version / versions_per_hash) as u32);
        [&[hash][..], &version.to_be_bytes(), &part.to_be_bytes()]
            .concat()
            .into()
    }

    async fn write<F: LogFile>(
        &self,
        blocks: &mut LogBlocks<F>,
        knobs: &ConvertKnobs,
    ) -> Result<(), Fault> {
        let value = match self.text.is_empty() {
            true => Vec::new(),
            false => [
                &knobs.protocol.to_le_bytes()[..],
                &(self.text.len() as u32).to_le_bytes(),
                &self.text,
            ]
            .concat(),
        };
        for (part, chunk) in (0..).zip(value.chunks(knobs.chunk_bytes as usize)) {
            let key = self.key(part, knobs.versions_per_hash);
            blocks
                .write_row(&key, &Bytes::copy_from_slice(chunk))
                .await?;
        }
        Ok(())
    }
}

fn relevant<S: Shelf>(shelf: &S, logs: Vec<LogEntry>, conversion: &Conversion) -> Vec<LogEntry> {
    let overlaps = |log: &LogEntry| {
        log.begin <= conversion.end
            && log.end >= conversion.begin
            && log.partition_id() >= 0
            && log.bytes > 0
    };
    let logs = logs.into_iter().filter(overlaps).collect();
    let logs = sorted(shelf, logs, |log: &LogEntry| by_versions(log.span()));
    let covered = logs.windows(2).map(|pair| pair[0].is_within(&pair[1]));
    let covered: Vec<bool> = covered.chain([false]).collect();
    logs.into_iter()
        .zip(covered)
        .filter_map(|(log, is_covered)| (!is_covered).then_some(log))
        .collect()
}

pub async fn convert<O: Office>(
    office: &O,
    conversion: &Conversion,
    knobs: &ConvertKnobs,
) -> Result<(), Fault> {
    let console = office.terminal();
    let shelf = office.open(&Place {
        url: conversion.container().to_string().into(),
        proxy: None,
        key_file: None,
    })?;
    let Inventory { logs, .. } = Inventory::take(&shelf, FIRST, ALWAYS).await?;
    let logs = sorted(&shelf, logs, |log| by_versions(log.span()));
    office.host().report(
        unsigned(Severity::Info, c"Container")
            .detail(c"URL", conversion.container().to_string())
            .detail(c"Logs", logs.len()),
    );
    tell_contents(&shelf, console, &office.calendar()).await?;
    let logs = relevant(&shelf, logs, conversion);
    console.say(&format!("Range has {} log files\n", logs.len()));
    logs.iter().for_each(|log| console.say(&format!("{log}\n")));
    console.say("\n");
    let versions = conversion.begin..conversion.end;
    let mut merged = Merged::open(&shelf, logs, &versions).await?;
    let path = log_path(
        &shelf,
        NewLog {
            begin: conversion.begin,
            end: conversion.end,
            block_bytes: knobs.block_bytes,
            partition: None,
        },
    );
    let file = shelf.create(&path).await?;
    let mut blocks = LogBlocks::new(file.clone(), knobs.block_bytes.into());
    console.say(&format!("Output file: {}\n", file.name()));
    let mut batch = Batch::new(Version(-1));
    while let Some(record) = merged.next().await? {
        if batch.version != record.at.version {
            batch.write(&mut blocks, knobs).await?;
            batch = Batch::new(record.at.version);
        }
        let decoded = Decoded::try_from(&record.text)?;
        let seal = decoded.seal.map(|seal| seal.to_string());
        let change = decoded.checked(office.host());
        let seal = seal.unwrap_or_default();
        console.say(&format!("{} m = {seal}{change}\n", record.at));
        batch.push(&change);
    }
    batch.write(&mut blocks, knobs).await?;
    file.finish().await
}
