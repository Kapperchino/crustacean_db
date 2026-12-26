use bytes::Bytes;
use crustacean_backup::database::Selection;
use crustacean_core::{error::ErrorCode, key::KeyRange, protocol::Direction, tuple};
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_tenancy::{
    deed::Deed,
    stored::{amount, elements, storable, text},
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    cluster::{ClusterEntry, ClusterState},
    metadata::cluster_entry,
};

const CAPACITY: &[u8] = b"metacluster/clusterCapacityIndex/";
const TENANT_COUNTS: &[u8] = b"metacluster/clusterTenantCount/";
const TENANTS: &[u8] = b"metacluster/dataCluster/tenantMap/";
const GROUPS: &[u8] = b"metacluster/dataCluster/tenantGroupMap/";
const AWAITED: i64 = -1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Occupant<'a> {
    Settled { name: &'a [u8], id: i64 },
    Awaited { name: &'a [u8] },
}

impl Occupant<'_> {
    fn key(self, cluster: &[u8]) -> Bytes {
        let (name, id) = match self {
            Self::Settled { name, id } => (name, id),
            Self::Awaited { name } => (name, AWAITED),
        };
        let place = [
            tuple::bytes(cluster),
            tuple::bytes(name),
            tuple::of_integer(id),
        ];
        [TENANTS, &place.concat()].concat().into()
    }
}

pub struct Ledger<'a, X: Deed>(pub &'a X);

impl<X: Deed> Ledger<'_, X> {
    fn capacity_key(name: &[u8], entry: &ClusterEntry) -> Bytes {
        let groups = tuple::of_integer(entry.allocated.tenant_groups.into());
        [CAPACITY, &groups, &tuple::bytes(name)].concat().into()
    }

    fn count_key(cluster: &[u8]) -> Bytes {
        [TENANT_COUNTS, &tuple::bytes(cluster)].concat().into()
    }

    fn group_key(cluster: &[u8], group: &[u8]) -> Bytes {
        let place = [tuple::bytes(cluster), tuple::bytes(group)].concat();
        [GROUPS, &place].concat().into()
    }

    pub fn tenants_of(&self, cluster: &[u8]) -> Operation<i64> {
        self.0
            .property(&Self::count_key(cluster))
            .and_then(async |count| count.map_or(Ok(0), |count| amount(&count)))
            .boxed_local()
    }

    pub fn add_tenants(&self, cluster: &[u8], change: i64) -> Result<(), Fault> {
        self.0.add(&Self::count_key(cluster), change)
    }

    pub fn admit(&self, cluster: &[u8], occupant: Occupant) -> Result<(), Fault> {
        self.0.set(&occupant.key(cluster), b"")
    }

    pub fn dismiss(&self, cluster: &[u8], occupant: Occupant) -> Result<(), Fault> {
        self.0.erase(&occupant.key(cluster))
    }

    pub fn admit_group(&self, cluster: &[u8], group: &[u8]) -> Result<(), Fault> {
        self.0.set(&Self::group_key(cluster, group), b"")
    }

    pub fn dismiss_group(&self, cluster: &[u8], group: &[u8]) -> Result<(), Fault> {
        self.0.erase(&Self::group_key(cluster, group))
    }

    pub async fn fullest_with_capacity(&self, clusters: i32) -> Result<Vec<Bytes>, Fault> {
        let selection = Selection {
            rows: Some(clusters),
            direction: Direction::Reverse,
            ..Selection::from(&KeyRange::starting_with(Bytes::from_static(CAPACITY)))
        };
        let rows = self.0.select_properties(&selection).await?.every();
        rows.into_iter()
            .map(|row| {
                let place = elements(row.key.slice(CAPACITY.len()..))?;
                text(place.get(1).ok_or(Fault::INTERNAL)?)
            })
            .collect()
    }

    pub fn revise(
        &self,
        name: &[u8],
        previous: &ClusterEntry,
        updated: &ClusterEntry,
    ) -> Result<(), Fault> {
        let is_leaving = [ClusterState::Ready, ClusterState::Removing]
            .contains(&ClusterState::of_number(updated.state)?);
        let refusal = match (ClusterState::of_number(previous.state)?, is_leaving) {
            (ClusterState::Registering, false) => Some(ErrorCode::CLUSTER_NOT_FOUND),
            (ClusterState::Removing, _) => Some(ErrorCode::CLUSTER_REMOVED),
            (ClusterState::Restoring, false) => Some(ErrorCode::CLUSTER_RESTORING),
            _ => None,
        };
        refusal.map_or(Ok(()), |code| Err(Fault::genuine(code)))?;
        self.0.set(&cluster_entry(name), &storable(updated))?;
        match previous.has_capacity() {
            true => self.0.erase(&Self::capacity_key(name, previous)),
            false => Ok(()),
        }?;
        match updated.has_capacity() {
            true => self.0.set(&Self::capacity_key(name, updated), b""),
            false => Ok(()),
        }
    }
}
