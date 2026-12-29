use bytes::Bytes;
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use crustacean_tenancy::{deed::Deed, registration::Registration};
use crustacean_wire::uid::Uid;

use crate::cluster::{ClusterState, DataCluster};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Side {
    Management,
    Data,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Link {
    #[default]
    Closed,
    Open,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Membership {
    #[default]
    Registered,
    Unregistered,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Standing {
    pub cluster_name: Option<Bytes>,
    pub registration: Option<Registration>,
    pub cluster: Option<DataCluster>,
    pub link: Link,
    pub membership: Membership,
    pub tolerated: Vec<ClusterState>,
}

impl Standing {
    pub fn admitted(&self) -> Result<(), Fault> {
        let state = self.cluster.as_ref().map(|cluster| cluster.entry.state);
        state
            .map_or(Ok(ClusterState::Ready), ClusterState::of_number)?
            .admitted_among(&self.tolerated)
    }

    pub fn without_cluster(self) -> Self {
        Self {
            cluster_name: None,
            registration: self.registration.map(Registration::into_management),
            cluster: None,
            link: Link::Closed,
            ..self
        }
    }
}

pub trait Neighbor: Clone + 'static {
    type Transaction: Deed;

    fn open(&self) -> Operation<()>;
    fn begin(&self) -> Self::Transaction;
}

pub trait Office: Hosted {
    type Transaction: Deed;

    fn begin(&self, side: Side) -> Self::Transaction;
    fn standing(&self) -> Result<Standing, Fault>;
    fn keep(&self, standing: &Standing);
    fn open(&self) -> Operation<()>;
}

pub trait Territory: Office {
    type Neighbor: Neighbor<Transaction = Self::Transaction>;

    fn neighbor(&self, connection: &Bytes) -> Self::Neighbor;
    fn adopt(&self, neighbor: Self::Neighbor);
    fn apart(&self) -> Self;
    fn unique_id(&self) -> Uid;
}
