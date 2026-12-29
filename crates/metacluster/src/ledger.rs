use bytes::Bytes;
use crustacean_backup::database::{Rows, Selection};
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, successor},
    protocol::Direction,
    tuple,
};
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_tenancy::{
    deed::Deed,
    stored::{amount, elements, integer, storable, text},
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    cluster::{ClusterEntry, ClusterState, DataCluster},
    metadata::{cluster_connection, cluster_entry},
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rest {
    Exhausted,
    Remaining,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page<T> {
    pub entries: Vec<T>,
    pub rest: Rest,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tenancy {
    pub name: Bytes,
    pub id: Option<i64>,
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

    fn within(place: &[u8], cluster: &[u8]) -> Result<KeyRange, Fault> {
        let [begin, end] =
            [cluster, &successor(cluster)].map(|name| [place, &tuple::bytes(name)].concat().into());
        KeyRange::new(begin, end).map_err(Fault::genuine)
    }

    async fn page(
        &self,
        place: &'static [u8],
        cluster: &[u8],
        rows: usize,
    ) -> Result<Page<Vec<Bytes>>, Fault> {
        let range = Self::within(place, cluster)?;
        let (rows, rest) = match self.0.properties(&range, rows).await? {
            Rows::Complete(rows) => (rows, Rest::Exhausted),
            Rows::Limited(rows) => (rows, Rest::Remaining),
        };
        let entries = rows
            .into_iter()
            .map(|row| elements(row.key.slice(place.len()..)))
            .collect::<Result<_, _>>()?;
        Ok(Page { entries, rest })
    }

    fn clear_through(&self, place: &[u8], cluster: &[u8], name: &[u8]) -> Result<(), Fault> {
        let range = Self::within(place, cluster)?;
        let end = [
            place,
            &tuple::bytes(cluster),
            &tuple::bytes(&successor(name)),
        ]
        .concat();
        let cleared = KeyRange::new(range.begin().clone(), end.into());
        self.0.clear(&cleared.map_err(Fault::genuine)?)
    }

    pub async fn tenancies(&self, cluster: &[u8], rows: usize) -> Result<Page<Tenancy>, Fault> {
        let Page { entries, rest } = self.page(TENANTS, cluster, rows).await?;
        let entries = entries
            .iter()
            .map(|place| match &place[..] {
                [_, name, id] => Ok(Tenancy {
                    name: text(name)?,
                    id: Some(integer(id)?).filter(|id| *id != AWAITED),
                }),
                _ => Err(Fault::violated("an assigned tenant has a name and an id")),
            })
            .collect::<Result<_, _>>()?;
        Ok(Page { entries, rest })
    }

    pub async fn groups(&self, cluster: &[u8], rows: usize) -> Result<Page<Bytes>, Fault> {
        let Page { entries, rest } = self.page(GROUPS, cluster, rows).await?;
        let entries = entries
            .iter()
            .map(|place| match &place[..] {
                [_, name] => text(name),
                _ => Err(Fault::violated("an assigned tenant group has a name")),
            })
            .collect::<Result<_, _>>()?;
        Ok(Page { entries, rest })
    }

    pub fn dismiss_through(&self, cluster: &[u8], tenant: &[u8]) -> Result<(), Fault> {
        self.clear_through(TENANTS, cluster, tenant)
    }

    pub fn dismiss_groups_through(&self, cluster: &[u8], group: &[u8]) -> Result<(), Fault> {
        self.clear_through(GROUPS, cluster, group)
    }

    pub fn offer(&self, name: &[u8], entry: &ClusterEntry) -> Result<(), Fault> {
        match entry.has_capacity() {
            true => self.0.set(&Self::capacity_key(name, entry), b""),
            false => Ok(()),
        }
    }

    pub fn withhold(&self, name: &[u8], entry: &ClusterEntry) -> Result<(), Fault> {
        self.0.erase(&Self::capacity_key(name, entry))
    }

    pub fn enter(&self, name: &[u8], cluster: &DataCluster) -> Result<(), Fault> {
        self.0
            .set(&cluster_entry(name), &storable(&cluster.entry))?;
        self.connect(name, &cluster.connection)
    }

    pub fn connect(&self, name: &[u8], connection: &[u8]) -> Result<(), Fault> {
        self.0.set(&cluster_connection(name), connection)
    }

    pub fn strike(&self, name: &[u8]) -> Result<(), Fault> {
        self.0.erase(&cluster_entry(name))?;
        self.0.erase(&cluster_connection(name))?;
        self.0.erase(&Self::count_key(name))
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
        self.rewrite(name, previous, updated)
    }

    pub fn rewrite(
        &self,
        name: &[u8],
        previous: &ClusterEntry,
        updated: &ClusterEntry,
    ) -> Result<(), Fault> {
        self.0.set(&cluster_entry(name), &storable(updated))?;
        match previous.has_capacity() {
            true => self.withhold(name, previous),
            false => Ok(()),
        }?;
        self.offer(name, updated)
    }
}
