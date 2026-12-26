use bytes::Bytes;
use crustacean_backup::database::{Privilege, Transaction, persevere};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{crew::Crew, fault::Fault, host::Site};
use crustacean_tenancy::{
    deed::{Candour, Deed},
    kind::registered,
    registration::ClusterKind,
};

use crate::{
    cluster::{ClusterState, DataCluster},
    metadata::active_restore_ids,
    office::{Link, Membership, Neighbor, Office, Side, Standing, Territory},
    search::{cluster, perhaps_cluster},
};

const COMMITTING: Site = Site {
    component: "MetaclusterOperationContext",
    number: 1,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Choice {
    Made,
    Open,
}

impl From<&Standing> for Choice {
    fn from(standing: &Standing) -> Self {
        match standing.cluster_name {
            Some(_) => Self::Made,
            None => Self::Open,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Reception {
    Refused,
    Accepted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Welcome {
    pub disconnected: Reception,
    pub mismatched: Reception,
}

impl Welcome {
    pub const STRICT: Self = Self {
        disconnected: Reception::Refused,
        mismatched: Reception::Refused,
    };
}

#[derive(Clone)]
pub struct Context<O: Office> {
    office: O,
}

impl<O: Office> From<O> for Context<O> {
    fn from(office: O) -> Self {
        Self { office }
    }
}

impl<O: Office> Context<O> {
    pub fn host(&self) -> &O::Host {
        self.office.host()
    }

    pub fn cluster(&self) -> Result<DataCluster, Fault> {
        let cluster = self.office.standing()?.cluster;
        cluster.ok_or_else(|| Fault::violated("a data cluster is chosen"))
    }

    pub fn revise(&self, cluster: DataCluster) -> Result<(), Fault> {
        self.office.keep(&Standing {
            cluster: Some(cluster),
            ..self.office.standing()?
        });
        Ok(())
    }

    pub async fn manage<T>(
        &self,
        work: impl AsyncFn(&O::Transaction) -> Result<T, Fault>,
    ) -> Result<T, Fault> {
        let transaction = self.office.begin(Side::Management);
        let choice = Choice::from(&self.office.standing()?);
        let crew = Crew::default();
        persevere(&transaction, &[], async |transaction| {
            self.enter(transaction, choice, &crew).await?;
            let result = work(transaction).await?;
            let candour = Candour::at(self.office.host(), COMMITTING);
            transaction.commit_with(candour).await?;
            Ok(result)
        })
        .await
    }

    pub async fn reach<T>(
        &self,
        welcome: Welcome,
        work: impl AsyncFn(&O::Transaction) -> Result<T, Fault>,
    ) -> Result<T, Fault> {
        let standing = self.office.standing()?;
        reachable(&standing, welcome)?;
        standing.admitted()?;
        let transaction = self.office.begin(Side::Data);
        let crew = Crew::default();
        persevere(&transaction, &[], async |transaction| {
            self.approach(transaction, welcome, &crew).await?;
            let result = work(transaction).await?;
            transaction.commit().await?;
            Ok(result)
        })
        .await
    }

    pub async fn choose(&self, transaction: &O::Transaction, name: Bytes) -> Result<(), Fault> {
        let standing = self.office.standing()?;
        let is_open = standing.cluster_name.is_none() && standing.cluster.is_none();
        is_open
            .then_some(())
            .ok_or_else(|| Fault::violated("a cluster is chosen once"))?;
        self.office.keep(&Standing {
            cluster_name: Some(name.clone()),
            ..standing
        });
        let found = cluster(transaction.clone(), name.clone()).await?;
        let standing = self.office.standing()?;
        let registration = standing
            .registration
            .ok_or_else(|| Fault::violated("the management cluster is known"))?
            .into_data_cluster(name, found.entry.id)?;
        self.office.keep(&Standing {
            registration: Some(registration),
            cluster: Some(found),
            ..standing
        });
        self.connect().await?;
        self.office.standing()?.admitted()
    }

    pub fn leave(&self) -> Result<(), Fault> {
        self.office.keep(&self.office.standing()?.without_cluster());
        Ok(())
    }

    async fn enter(
        &self,
        transaction: &O::Transaction,
        choice: Choice,
        crew: &Crew,
    ) -> Result<(), Fault> {
        match choice {
            Choice::Made => {}
            Choice::Open => self.leave()?,
        }
        transaction.claim(Privilege::SystemKeys)?;
        crew.dismiss();
        let name = self.office.standing()?.cluster_name;
        let sought = name
            .clone()
            .map(|name| crew.launch(perhaps_cluster(transaction.clone(), name)));
        let registration = registered(transaction).await?;
        let found = match sought {
            Some(sought) => sought.await?,
            None => None,
        };
        let registration = registration
            .filter(|registration| registration.kind == ClusterKind::Management)
            .ok_or(Fault::genuine(ErrorCode::INVALID_METACLUSTER_OPERATION))?;
        let standing = self.office.standing()?;
        standing
            .registration
            .as_ref()
            .is_none_or(|known| known.matches(&registration))
            .then_some(())
            .ok_or(Fault::genuine(ErrorCode::METACLUSTER_MISMATCH))?;
        let registration = match (name, &found) {
            (None, _) => Ok(registration),
            (Some(_), None) => Err(Fault::genuine(ErrorCode::CLUSTER_REMOVED)),
            (Some(name), Some(found)) => registration.into_data_cluster(name, found.entry.id),
        }?;
        let standing = Standing {
            registration: standing.registration.or(Some(registration)),
            ..standing
        };
        self.office.keep(&standing);
        let is_replaced = standing
            .cluster
            .as_ref()
            .zip(found.as_ref())
            .is_some_and(|(known, found)| known.entry.id != found.entry.id);
        match (is_replaced, found) {
            (true, _) => Err(Fault::genuine(ErrorCode::CLUSTER_REMOVED)),
            (false, None) => Ok(()),
            (false, Some(found)) => {
                self.office.keep(&Standing {
                    cluster: Some(found),
                    ..standing
                });
                self.connect().await
            }
        }?;
        self.office.standing()?.admitted()
    }

    async fn connect(&self) -> Result<(), Fault> {
        match self.office.standing()?.link {
            Link::Open => Ok(()),
            Link::Closed => self.office.open().await,
        }
    }

    async fn approach(
        &self,
        transaction: &O::Transaction,
        welcome: Welcome,
        crew: &Crew,
    ) -> Result<(), Fault> {
        transaction.claim(Privilege::SystemKeys)?;
        crew.dismiss();
        let standing = self.office.standing()?;
        let restores = match standing.tolerated.contains(&ClusterState::Restoring) {
            true => None,
            false => Some(crew.launch(transaction.properties(&active_restore_ids(), 1))),
        };
        let registration = registered(transaction).await?;
        let is_expected = registration.as_ref().is_some_and(|current| {
            let known = standing.registration.as_ref();
            known.is_some_and(|known| known.matches(current))
        });
        let kind = registration.map(|registration| registration.kind);
        match (kind, is_expected) {
            (None, _) => welcome.disconnected.answer(),
            (Some(ClusterKind::Data), true) => Ok(()),
            (Some(ClusterKind::Data), false) => welcome.mismatched.answer(),
            (Some(ClusterKind::Standalone | ClusterKind::Management), _) => {
                Reception::Refused.answer()
            }
        }?;
        match restores {
            Some(restores) => restores
                .await?
                .every()
                .is_empty()
                .then_some(())
                .ok_or(Fault::genuine(ErrorCode::CLUSTER_RESTORING)),
            None => Ok(()),
        }?;
        self.office.keep(&Standing {
            membership: match kind {
                Some(_) => Membership::Registered,
                None => Membership::Unregistered,
            },
            ..self.office.standing()?
        });
        Ok(())
    }
}

impl<O: Territory> Context<O> {
    pub fn visit(
        &self,
        transaction: &O::Transaction,
        name: Bytes,
    ) -> impl Future<Output = Result<O::Neighbor, Fault>> + 'static + use<O> {
        let (office, transaction) = (self.office.clone(), transaction.clone());
        async move {
            let found = cluster(transaction, name).await?;
            let neighbor = office.neighbor(&found.connection);
            neighbor.open().await?;
            Ok(neighbor)
        }
    }
}

impl Reception {
    fn answer(self) -> Result<(), Fault> {
        match self {
            Self::Accepted => Ok(()),
            Self::Refused => Err(Fault::genuine(ErrorCode::CLUSTER_REMOVED)),
        }
    }
}

fn reachable(standing: &Standing, welcome: Welcome) -> Result<(), Fault> {
    let kind = standing.registration.as_ref().map(|known| known.kind);
    let is_known = match welcome.disconnected {
        Reception::Accepted => kind.is_some(),
        Reception::Refused => standing.cluster.is_some() && kind == Some(ClusterKind::Data),
    };
    (is_known && standing.link == Link::Open)
        .then_some(())
        .ok_or_else(|| Fault::violated("a known data cluster is reached"))
}
