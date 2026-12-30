use bytes::Bytes;
use crustacean_backup::database::{Transaction, transact};
use crustacean_core::{
    key::KeyRange,
    selector::KeySelector,
    tuple::{of_integer, string},
    version::Version,
};
use crustacean_native_database::message::{NO_COMMITS, NO_SPAN, NOBODY};
use crustacean_wire::{
    interface::storage::{GetMappedKeyValuesReply, GetMappedKeyValuesRequest},
    reply::ReplyPromise,
};

use crate::{load::visit, town::Town};

pub const RECORDS: i64 = 2_000;
pub const PARTS: i64 = 4;
const BATCH: usize = 100;
const TEXT: usize = 300;
const EVERY_TENTH: i64 = 10;

pub fn packed(elements: &[Bytes]) -> Bytes {
    elements.concat().into()
}

pub fn entry(record: i64) -> Bytes {
    packed(&[string(b"index"), of_integer(record)])
}

pub fn part_of(record: i64) -> i64 {
    record % (PARTS + 1)
}

pub fn part_key(record: i64, part: i64) -> Bytes {
    packed(&[string(b"record"), of_integer(record), of_integer(part)])
}

pub fn text(record: i64, part: i64) -> Bytes {
    let line = format!("{record}/{part} ");
    line.repeat(TEXT / line.len()).into_bytes().into()
}

pub fn has_parts(record: i64) -> bool {
    record % EVERY_TENTH != 0
}

fn rows_of(record: i64) -> Vec<(Bytes, Bytes)> {
    let parts = 0..PARTS * i64::from(has_parts(record));
    let pointer = packed(&[of_integer(part_of(record)), string(&text(record, 0))]);
    parts
        .map(|part| (part_key(record, part), text(record, part)))
        .chain([(entry(record), pointer)])
        .collect()
}

pub fn stow(town: &Town) {
    let rows: Vec<(Bytes, Bytes)> = (0..RECORDS).flat_map(rows_of).collect();
    visit(&town.folder, async move |database| {
        for batch in rows.chunks(BATCH) {
            let stowed = transact(&database, async |transaction| {
                batch
                    .iter()
                    .try_for_each(|(key, value)| transaction.set(key, value))
            });
            stowed.await.unwrap();
        }
    });
}

pub fn to_parts() -> Bytes {
    packed(&[string(b"record"), string(b"{K[1]}"), string(b"{...}")])
}

pub fn to_one_part() -> Bytes {
    packed(&[string(b"record"), string(b"{K[1]}"), string(b"{V[0]}")])
}

#[derive(Clone, Debug)]
pub struct Survey {
    pub begin: KeySelector,
    pub end: KeySelector,
    pub mapper: Bytes,
    pub version: Version,
    pub limit: i32,
    pub byte_limit: i32,
}

impl Survey {
    pub fn of(range: &KeyRange, mapper: Bytes, version: Version) -> Self {
        Self {
            begin: KeySelector::first_at_or_after(range.begin().clone()),
            end: KeySelector::first_at_or_after(range.end().clone()),
            mapper,
            version,
            limit: 10_000,
            byte_limit: 10_000_000,
        }
    }

    pub fn asked(&self, reply: ReplyPromise<GetMappedKeyValuesReply>) -> GetMappedKeyValuesRequest {
        let asked = self.clone();
        GetMappedKeyValuesRequest {
            begin: asked.begin,
            end: asked.end,
            mapper: asked.mapper,
            version: asked.version,
            limit: asked.limit,
            byte_limit: asked.byte_limit,
            tags: None,
            reply,
            span: NO_SPAN,
            tenant: NOBODY,
            options: None,
            commit_versions: NO_COMMITS,
        }
    }
}
