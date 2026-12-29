use std::{collections::VecDeque, ops::Range};

use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::{event::Severity, fault::Fault, host::Host, last_first::gathered};
use futures::future::try_join_all;

use crate::{
    change::Decoded,
    container::{
        entry::LogEntry,
        shelf::{Contents, Rank, Shelf, sorted},
    },
    messages::Moment,
    restore::block::{BAD_READ, PARTITIONED, Record, Texts, UNSUPPORTED},
    tool::files::request::FIRST,
    trace::unsigned,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Supply {
    Open,
    Ended,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Search {
    Seeking,
    Settled,
}

#[derive(Clone, Copy, Debug)]
struct Tally {
    read: i64,
    kept: i64,
    latest: Version,
}

struct Stream<C> {
    contents: C,
    file: LogEntry,
    offset: i64,
    supply: Supply,
    records: VecDeque<Record>,
}

impl<C: Contents> Stream<C> {
    fn is_spent(&self) -> bool {
        self.supply == Supply::Ended && self.records.is_empty()
    }

    fn next_version(&self) -> Option<Version> {
        self.records.front().map(|record| record.at.version)
    }

    fn rank(&self) -> Rank {
        let next = self.next_version();
        Rank([
            next.is_none().into(),
            next.map_or(0, |version| version.0),
            0,
        ])
    }

    async fn fill(&mut self, host: &impl Host, versions: &Range<Version>) -> Result<(), Fault> {
        let latest = self.records.back().map(|record| record.at.version);
        let is_filled = latest.is_some_and(|latest| latest >= versions.start);
        let mut search = match is_filled || self.is_spent() {
            true => Search::Settled,
            false => Search::Seeking,
        };
        while search == Search::Seeking {
            let bytes = i64::from(self.file.block_bytes).min(self.file.bytes - self.offset);
            let advanced = self.advance(host, bytes, versions).await;
            search = advanced.inspect_err(|fault| {
                host.report(self.damaged(c"CorruptedLogFileBlock", *fault, bytes));
            })?;
        }
        Ok(())
    }

    fn damaged(
        &self,
        kind: &'static std::ffi::CStr,
        fault: Fault,
        bytes: i64,
    ) -> crustacean_runtime::event::Event {
        unsigned(Severity::Warning, kind)
            .because(fault)
            .detail(c"Filename", self.contents.name())
            .detail(c"BlockOffset", self.offset)
            .detail(c"BlockLen", bytes)
    }

    async fn advance(
        &mut self,
        host: &impl Host,
        bytes: i64,
        versions: &Range<Version>,
    ) -> Result<Search, Fault> {
        match bytes {
            0 => {
                self.supply = Supply::Ended;
                Ok(Search::Settled)
            }
            bytes => {
                let block = self.contents.read(self.offset, bytes).await?;
                match block.len() as i64 == bytes {
                    true => self.take_block(host, block, versions),
                    false => Err(BAD_READ),
                }
            }
        }
    }

    fn take_block(
        &mut self,
        host: &impl Host,
        block: Bytes,
        versions: &Range<Version>,
    ) -> Result<Search, Fault> {
        let bytes = block.len() as i64;
        host.report(
            unsigned(Severity::Info, c"ReadFile")
                .detail(c"Name", self.contents.name())
                .detail(c"Length", bytes)
                .detail(c"Offset", self.offset),
        );
        let mut texts = Texts::new(block);
        let taken = self.take_records(host, &mut texts, versions);
        let reached = texts.offset();
        let tally = taken.inspect_err(|fault| {
            host.report(
                self.damaged(c"CorruptLogFileBlock", *fault, bytes)
                    .detail(c"ErrorRelativeOffset", reached)
                    .detail(c"ErrorAbsoluteOffset", self.offset + reached as i64),
            );
        })?;
        self.offset += bytes;
        host.report(
            unsigned(Severity::Info, c"Decoded")
                .detail(c"Name", self.contents.name())
                .detail(c"Count", tally.read)
                .detail(c"Insert", tally.kept)
                .detail(c"BlockOffset", reached)
                .detail(c"Total", self.records.len())
                .detail(c"EOF", i64::from(self.supply == Supply::Ended))
                .detail(c"Version", tally.latest.0)
                .detail(c"NewOffset", self.offset),
        );
        Ok(match tally.kept {
            0 => Search::Seeking,
            _ => Search::Settled,
        })
    }

    fn take_records(
        &mut self,
        host: &impl Host,
        texts: &mut Texts,
        versions: &Range<Version>,
    ) -> Result<Tally, Fault> {
        let mut tally = Tally {
            read: 0,
            kept: 0,
            latest: Version(-1),
        };
        let mut search = match texts.little_u32()? {
            PARTITIONED => Search::Seeking,
            _ => Err(UNSUPPORTED)?,
        };
        while search == Search::Seeking && !texts.is_padding() {
            let record = Record {
                at: Moment {
                    version: Version(texts.big_u64()? as i64),
                    sub: texts.big_u32()?,
                },
                text: texts.big_text()?,
            };
            Decoded::try_from(&record.text)?.checked(host);
            tally.read += 1;
            tally.latest = record.at.version;
            if tally.latest >= versions.end {
                host.report(
                    unsigned(Severity::Info, c"FileDecodeEnd")
                        .detail(c"MaxV", versions.end.0)
                        .detail(c"Version", tally.latest.0)
                        .detail(c"File", self.contents.name()),
                );
                self.supply = Supply::Ended;
                search = Search::Settled;
            } else if tally.latest >= versions.start {
                self.records.push_back(record);
                tally.kept += 1;
            }
        }
        Ok(tally)
    }
}

pub struct Merged<'a, S: Shelf> {
    shelf: &'a S,
    streams: Vec<Stream<S::Contents>>,
    end: Version,
}

impl<'a, S: Shelf> Merged<'a, S> {
    pub async fn open(
        shelf: &'a S,
        files: Vec<LogEntry>,
        versions: &Range<Version>,
    ) -> Result<Self, Fault> {
        let opened = gathered(files.iter().map(|file| shelf.open(&file.name))).await?;
        let mut streams: Vec<_> = opened
            .into_iter()
            .zip(files)
            .map(|(contents, file)| Stream {
                contents,
                file,
                offset: 0,
                supply: Supply::Open,
                records: VecDeque::new(),
            })
            .collect();
        let filled = streams
            .iter_mut()
            .map(|stream| stream.fill(shelf.host(), versions));
        try_join_all(filled).await?;
        let mut streams = sorted(shelf, streams, Stream::rank);
        streams.retain(|stream| !stream.is_spent());
        Ok(Self {
            shelf,
            streams,
            end: versions.end,
        })
    }

    pub async fn next(&mut self) -> Result<Option<Record>, Fault> {
        match self.streams.first_mut() {
            None => Ok(None),
            Some(first) => {
                let record = first.records.pop_front();
                if first.records.is_empty() {
                    first.fill(self.shelf.host(), &(FIRST..self.end)).await?;
                }
                match first.is_spent() {
                    true => {
                        self.streams.remove(0);
                    }
                    false => self.settle_first(),
                }
                Ok(record)
            }
        }
    }

    fn settle_first(&mut self) {
        let next = self.streams[0].next_version();
        let earlier = self.streams[1..]
            .iter()
            .take_while(|stream| stream.next_version() < next)
            .count();
        self.streams[..=earlier].rotate_left(1);
    }
}
