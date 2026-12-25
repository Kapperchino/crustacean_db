use bytes::Bytes;
use crustacean_coordination::store::Store;
use crustacean_runtime::{fault::Fault, host::Host};

use crate::{dialect::Dialect, mutation::Mutation};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Tally {
    CompactRequests,
    RollbackRequests,
    RollforwardRequests,
    SuccessfulChangeRequests,
    FailedChangeRequests,
    SnapshotRequests,
    GetCommittedVersionRequests,
    LockRequests,
    SuccessfulCommits,
    FailedCommits,
    SetMutations,
    ClearMutations,
    GetValueRequests,
    GetGenerationRequests,
}

pub trait Station: Dialect {
    type Host: Host;
    type Store: Store;

    fn host(&self) -> &Self::Host;
    fn store(&self) -> &Self::Store;
    fn mutation(&self, document: Bytes) -> Result<Mutation, Fault>;
    fn count(&self, tally: Tally);
}
