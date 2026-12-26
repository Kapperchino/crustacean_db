use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::fault::Fault;
use crustacean_wire::{table, uid::Uid};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum ClusterState {
    Registering,
    Ready,
    Removing,
    Restoring,
}

impl ClusterState {
    const ALL: [Self; 4] = [
        Self::Registering,
        Self::Ready,
        Self::Removing,
        Self::Restoring,
    ];

    pub fn of_number(number: i32) -> Result<Self, Fault> {
        Self::ALL
            .into_iter()
            .find(|state| *state as i32 == number)
            .ok_or_else(|| Fault::violated("a data cluster is in a known state"))
    }

    pub fn admitted_among(self, tolerated: &[Self]) -> Result<(), Fault> {
        let refusal = match self {
            Self::Ready => None,
            state if tolerated.contains(&state) => None,
            Self::Registering => Some(ErrorCode::CLUSTER_NOT_FOUND),
            Self::Removing => Some(ErrorCode::CLUSTER_REMOVED),
            Self::Restoring => Some(ErrorCode::CLUSTER_RESTORING),
        };
        refusal.map_or(Ok(()), |code| Err(Fault::genuine(code)))
    }
}

table!(ClusterUsage => { tenant_groups: i32 });

table!(ClusterEntry = 929511 => {
    id: Uid,
    capacity: ClusterUsage,
    allocated: ClusterUsage,
    state: i32,
});

impl ClusterEntry {
    pub fn has_capacity(&self) -> bool {
        self.allocated.tenant_groups < self.capacity.tenant_groups
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct DataCluster {
    pub entry: ClusterEntry,
    pub connection: Bytes,
}
