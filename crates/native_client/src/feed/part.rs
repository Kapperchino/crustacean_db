use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    tasks::{awaited, checkpoint},
};
use futures::{FutureExt, TryFutureExt, future::pending};

use super::cursor::{Cursor, Reply};
use crate::race::first;

const FINISHED: Fault = Fault::genuine(ErrorCode::END_OF_STREAM);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Arrival {
    pub reply: Reply,
    pub last: Version,
    pub least_of_server: Version,
    pub is_latest: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Head {
    pub version: Version,
    pub mutations: usize,
}

pub trait Part: Host {
    fn hear(&self) -> Operation<()>;
    fn arrival(&self) -> Arrival;
    fn adopt(&self);
    fn is_quiet(&self) -> bool;
    fn is_consumed(&self) -> bool;
    fn consumed(&self) -> Operation<()>;
    fn wish(&self, version: Version);
    fn batch(&self, position: usize) -> Head;
    fn pass_on(&self, position: usize);
    fn pass_empty(&self) -> Version;
    fn end(&self, fault: Fault);
    fn is_current(&self) -> bool;
    fn catch_up(&self);
    fn server_version(&self) -> Version;
    fn server_reaches(&self, version: Version) -> Operation<()>;
    fn raise_server(&self, version: Version);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Turn {
    Heard,
    Quiet,
    Consumed,
}

fn lull(part: &impl Part, cursor: &Cursor) -> Operation<Turn> {
    let is_idle = cursor.is_at_latest() && part.is_quiet();
    match (is_idle, part.is_consumed()) {
        (true, true) => part
            .server_reaches(cursor.next())
            .map_ok(|()| Turn::Quiet)
            .boxed_local(),
        (true, false) => part.consumed().map_ok(|()| Turn::Consumed).boxed_local(),
        (false, _) => pending().boxed_local(),
    }
}

async fn deliver(part: &impl Part, cursor: &Cursor, batches: usize) -> Result<(), Fault> {
    for position in 0..batches {
        awaited(part.consumed()).await?;
        let head = part.batch(position);
        match cursor.takes(head.version) {
            true => {
                part.pass_on(position);
                part.wish(head.version);
            }
            false => assert_eq!(head.mutations, 0),
        }
    }
    Ok(())
}

async fn take_in(part: &impl Part, cursor: &mut Cursor, arrival: Arrival) -> Result<(), Fault> {
    part.adopt();
    if !part.is_consumed()
        && let Some(empty) = cursor.take_last_empty()
    {
        part.wish(empty);
    }
    deliver(part, cursor, arrival.reply.batches).await?;
    cursor.pass(arrival.last);
    if part.is_current() && !cursor.is_at_latest() && arrival.is_latest {
        cursor.reach_latest();
        part.catch_up();
    }
    if part.is_current() && arrival.least_of_server > part.server_version() {
        part.raise_server(arrival.least_of_server);
    }
    Ok(())
}

async fn take_turn(part: &impl Part, cursor: &mut Cursor) -> Result<(), Fault> {
    checkpoint().await;
    let heard = part.hear().map_ok(|()| Turn::Heard);
    match first(heard, async { lull(part, cursor).await }).await? {
        Turn::Heard => {
            let arrival = part.arrival();
            match cursor.is_greeting(arrival.reply) {
                true => Ok(()),
                false => take_in(part, cursor, arrival).await,
            }
        }
        Turn::Quiet => {
            let sent = part.pass_empty();
            cursor.pass_empty(sent, part.server_version());
            Ok(())
        }
        Turn::Consumed => Ok(()),
    }
}

async fn run(part: &impl Part, mut cursor: Cursor) -> Result<(), Fault> {
    while !cursor.is_finished() {
        take_turn(part, &mut cursor).await?;
    }
    Err(FINISHED)
}

pub async fn follow_part(part: impl Part, cursor: Cursor) -> Result<(), Fault> {
    match run(&part, cursor).await {
        Err(fault) if fault.code != ErrorCode::OPERATION_CANCELLED => {
            part.end(fault);
            Ok(())
        }
        outcome => outcome,
    }
}
