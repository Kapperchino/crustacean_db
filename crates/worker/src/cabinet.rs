use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_wire::uid::Uid;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Access {
    Locked,
    LockedReplacement,
    ReadOnly,
    Replacement,
}

pub trait Paper {
    fn size(&self) -> Operation<i64>;
    fn read(&self, length: i64) -> Operation<Bytes>;
    fn write(&self, contents: Vec<u8>) -> Operation<()>;
    fn sync(&self) -> Operation<()>;
}

pub trait Cabinet {
    type Paper: Paper;

    fn open(&self, name: &str, access: Access) -> Operation<Self::Paper>;
    fn holds(&self, name: &str) -> bool;
    fn remove(&self, name: &str) -> Operation<()>;
    fn fresh_id(&self) -> Uid;
    fn complain(&self, purpose: &str, name: &str);
}

pub enum Search<P> {
    Found(P),
    Missing,
}

pub async fn sought<C: Cabinet>(
    cabinet: &C,
    name: &str,
    access: Access,
) -> Result<Search<C::Paper>, Fault> {
    match cabinet.open(name, access).await {
        Ok(paper) => Ok(Search::Found(paper)),
        Err(fault) if fault.code == ErrorCode::FILE_NOT_FOUND && !cabinet.holds(name) => {
            Ok(Search::Missing)
        }
        Err(fault) => Err(fault),
    }
}
