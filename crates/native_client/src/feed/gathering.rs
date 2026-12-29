use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    tasks::{awaited, checkpoint},
};

use super::merge::{Merge, Round};
use crate::race::first;

const FINISHED: Fault = Fault::genuine(ErrorCode::END_OF_STREAM);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Content {
    Nothing,
    Mutations,
}

pub trait Gathering: Host + Clone + 'static {
    fn streams(&self) -> usize;
    fn failed(&self) -> Operation<()>;
    fn hear(&self, stream: usize) -> Operation<i64>;
    fn is_consumed(&self) -> bool;
    fn consumed(&self) -> Operation<()>;
    fn returned(&self) -> Version;
    fn advance(&self, version: Version);
    fn next(&self) -> Version;
    fn unite(&self, round: &Round) -> Content;
    fn deliver(&self);
}

async fn settle(desk: &impl Gathering) -> Result<(), Fault> {
    awaited(desk.consumed()).await?;
    desk.pause(0.0, Priority::DEFAULT_DELAY).await
}

async fn return_through(desk: &impl Gathering, version: Version) {
    if version > desk.returned() {
        desk.advance(version);
    }
    checkpoint().await;
}

async fn hear_all(
    desk: &impl Gathering,
    merge: &mut Merge,
    streams: Vec<usize>,
) -> Result<(), Fault> {
    for stream in streams {
        match desk.hear(stream).await {
            Ok(version) => merge.offer(stream, Version(version)),
            Err(fault) if fault.code == ErrorCode::END_OF_STREAM => {}
            Err(fault) => Err(fault)?,
        }
    }
    Ok(())
}

async fn merge_all(desk: impl Gathering) -> Result<(), Fault> {
    let mut merge = Merge::default();
    settle(&desk).await?;
    assert!(desk.is_consumed());
    return_through(&desk, Version(desk.next().0 - 1)).await;
    let mut waiting = (0..desk.streams()).collect();
    loop {
        hear_all(&desk, &mut merge, waiting).await?;
        let round = merge.next_round().ok_or(FINISHED)?;
        desk.pause(0.0, Priority::DEFAULT_DELAY).await?;
        assert!(round.version >= desk.next());
        match desk.unite(&round) {
            Content::Nothing => assert!(desk.is_consumed()),
            Content::Mutations => {
                assert!(round.version > desk.returned());
                desk.deliver();
                settle(&desk).await?;
            }
        }
        return_through(&desk, round.version).await;
        waiting = round.streams;
    }
}

pub async fn gather(desk: impl Gathering) -> Result<(), Fault> {
    let failed = desk.failed();
    let merging = Eventual::launch(merge_all(desk.clone())).into_future();
    first(failed, merging).await
}
