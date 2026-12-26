use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::{
    event::Severity,
    fault::Fault,
    host::{Host, Operation},
};

use crate::{
    container::{entry::Listed, path::Folders},
    services::LogFile,
    trace::unsigned,
    uid::Uid,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Knobs {
    pub longest_log: i64,
    pub concurrent_deletions: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Presence {
    Present,
    Missing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Rank(pub [i64; 3]);

pub trait Contents: 'static {
    fn size(&self) -> Operation<i64>;
    fn name(&self) -> String;
    fn read(&self, offset: i64, bytes: i64) -> Operation<Bytes>;
}

pub trait Shelf: Clone + 'static {
    type Host: Host;
    type Contents: Contents;
    type File: LogFile;

    fn host(&self) -> &Self::Host;
    fn knobs(&self) -> &Knobs;
    fn unique_id(&self) -> Uid;
    fn url(&self) -> String;
    fn find(&self) -> Operation<Presence>;
    fn list(&self, folder: &str, folders: Folders) -> Operation<Vec<Listed>>;
    fn open(&self, path: &str) -> Operation<Self::Contents>;
    fn create(&self, path: &str) -> Operation<Self::File>;
    fn store(&self, path: &str, contents: Bytes) -> Operation<()>;
    fn delete(&self, path: &str) -> Operation<()>;

    fn order(&self, ranks: &[Rank]) -> Vec<usize> {
        let mut order: Vec<usize> = (0..ranks.len()).collect();
        order.sort_by_key(|index| ranks[*index]);
        order
    }
}

pub fn sorted<S: Shelf, T>(shelf: &S, items: Vec<T>, rank: impl Fn(&T) -> Rank) -> Vec<T> {
    let ranks: Vec<Rank> = items.iter().map(rank).collect();
    let mut items: Vec<Option<T>> = items.into_iter().map(Some).collect();
    let order = shelf.order(&ranks);
    order
        .into_iter()
        .filter_map(|index| items[index].take())
        .collect()
}

pub fn by_versions((begin, end): (Version, Version)) -> Rank {
    Rank([begin.0, end.0, 0])
}

pub async fn read_whole<S: Shelf>(shelf: &S, path: &str) -> Result<Bytes, Fault> {
    let contents = shelf.open(path).await?;
    let bytes = contents.size().await?;
    contents.read(0, bytes).await
}

pub async fn write_whole<S: Shelf>(shelf: &S, path: &str, contents: Bytes) -> Result<(), Fault> {
    let file = shelf.create(path).await?;
    file.append(contents).await?;
    file.finish().await
}

pub fn complain<S: Shelf>(shelf: &S, fault: Fault, kind: &'static std::ffi::CStr, path: &str) {
    let event = unsigned(Severity::Warning, kind).because(fault);
    let event = event.detail(c"URL", shelf.url());
    shelf.host().report(event.detail(c"Path", path.to_string()));
}
