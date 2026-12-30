use std::rc::Rc;

use bytes::Bytes;
use crustacean_core::{
    key::KeyRange,
    selector::{Anchor, KeySelector},
    version::Version,
};
use crustacean_native_network::service::Interface;
use crustacean_runtime::fault::Fault;
use crustacean_wire::{
    domain::Flag,
    interface::{
        proxy::{KeyLocationsReply, KeyLocationsRequest, Shard},
        storage::{
            GetKeyValuesReply, GetKeyValuesRequest, GetValueRequest, ReadHotRange,
            ReadHotRangesRequest, StorageServerInterface,
        },
    },
};

use crate::{
    atlas::channel,
    database::NativeDatabase,
    errands::{Counter, ask_proxy},
    knobs::SHARDS_PER_KEY,
    message::{LATEST, NO_COMMITS, NO_SPAN, NOBODY},
    proxies::commit,
};

const SHARDS_AT_ONCE: i32 = 100;

async fn located(
    database: &NativeDatabase,
    begin: Bytes,
    end: Option<Bytes>,
    limit: i32,
    version: Version,
) -> Result<Rc<KeyLocationsReply>, Fault> {
    let request = move |reply| KeyLocationsRequest {
        begin: begin.clone(),
        end: end.clone(),
        limit,
        reverse: Flag::Off,
        reply,
        span: NO_SPAN,
        tenant: NOBODY,
        minimum_tenant_version: version,
    };
    ask_proxy(database, Counter::Commits, commit::LOCATIONS, request).await
}

pub async fn shards(database: NativeDatabase, range: KeyRange) -> Result<Vec<Shard>, Fault> {
    let (begin, end) = (range.begin().clone(), Some(range.end().clone()));
    let found = located(&database, begin, end, SHARDS_AT_ONCE, LATEST).await?;
    Ok(found.shards.clone())
}

pub async fn holders(
    database: NativeDatabase,
    key: Bytes,
    version: Version,
) -> Result<Vec<StorageServerInterface>, Fault> {
    let found = located(&database, key, None, SHARDS_PER_KEY, version).await?;
    let shard = found.shards.first();
    Ok(shard.map(|shard| shard.servers.clone()).unwrap_or_default())
}

fn first_at(key: &Bytes) -> KeySelector {
    KeySelector {
        key: key.clone(),
        anchor: Anchor::BeforeKey,
        offset: 1,
    }
}

fn door(database: &NativeDatabase, server: &StorageServerInterface) -> Interface {
    Interface::at(database.network(), database.host().place(&server.get_value))
}

pub async fn held(
    database: NativeDatabase,
    server: StorageServerInterface,
    key: Bytes,
    version: Version,
) -> Result<Option<Bytes>, Fault> {
    let request = |reply| GetValueRequest {
        key,
        version,
        tags: None,
        reply,
        span: NO_SPAN,
        tenant: NOBODY,
        options: None,
        commit_versions: NO_COMMITS,
    };
    let door = door(&database, &server);
    let answered = door.inquire(channel::VALUE, request).await?;
    Ok(answered.answer.value)
}

pub async fn held_rows(
    database: NativeDatabase,
    server: StorageServerInterface,
    range: KeyRange,
    version: Version,
) -> Result<GetKeyValuesReply, Fault> {
    let (rows, bytes) = (database.tuning().map_rows, database.tuning().map_bytes);
    let request = |reply| GetKeyValuesRequest {
        begin: first_at(range.begin()),
        end: first_at(range.end()),
        version,
        limit: rows,
        byte_limit: bytes,
        tags: None,
        reply,
        span: NO_SPAN,
        tenant: NOBODY,
        options: None,
        commit_versions: NO_COMMITS,
    };
    let door = door(&database, &server);
    door.attempt(channel::RANGE, request).await
}

pub async fn hot_ranges(
    database: NativeDatabase,
    server: StorageServerInterface,
    range: KeyRange,
    kind: u8,
    chunk_count: i32,
) -> Result<Vec<ReadHotRange>, Fault> {
    let request = |reply| ReadHotRangesRequest {
        range,
        reply,
        kind,
        chunk_count,
    };
    let door = door(&database, &server);
    let answered = door.inquire(channel::HOT_RANGES, request).await?;
    Ok(answered.answer.ranges)
}
