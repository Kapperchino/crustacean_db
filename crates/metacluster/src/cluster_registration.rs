use std::cell::{Cell, OnceCell};

use bytes::Bytes;
use crustacean_backup::database::{Privilege, Transaction, persevere};
use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_runtime::{
    crew::Crew,
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::{Host, Site},
    witness::witnessed,
};
use crustacean_tenancy::{
    book::{Book, Local, Span},
    deed::{Candour, Deed},
    kind::{REGISTRATION, registered},
    registration::{ClusterKind, Registration, RegistrationEntry},
    stored::storable,
};
use crustacean_wire::uid::Uid;

use crate::{
    cluster::{ClusterEntry, ClusterState, ClusterUsage, DataCluster},
    cluster_removal::{Removal, Removing, Rigor, Suspect, Vantage},
    context::Context,
    ledger::Ledger,
    metadata::{active_restore_id, active_restore_ids, registration_tombstone},
    office::{Neighbor, Territory},
    search::perhaps_cluster,
};

const CONFIGURING: Site = Site {
    component: "RegisterCluster",
    number: 1,
};
const ROLLBACK_PATIENCE: f64 = 5.0;
const SYSTEM: &[u8] = b"\xff";
const BEYOND_NAMES: &[u8] = b"\xff\xff";
const NOT_EMPTY: Fault = Fault::genuine(ErrorCode::CLUSTER_NOT_EMPTY);

pub fn ordinary_keys() -> Result<KeyRange, Fault> {
    KeyRange::new(Bytes::new(), Bytes::from_static(SYSTEM)).map_err(Fault::genuine)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClusterName(Bytes);

impl ClusterName {
    pub fn new(name: Bytes) -> Result<Self, Fault> {
        (!name.starts_with(SYSTEM))
            .then_some(Self(name))
            .ok_or(Fault::genuine(ErrorCode::INVALID_CLUSTER_NAME))
    }

    pub fn into_bytes(self) -> Bytes {
        self.0
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Application {
    pub name: ClusterName,
    pub connection: Bytes,
    pub capacity: ClusterUsage,
}

pub struct Registering<O: Territory> {
    office: O,
    context: Context<O>,
    name: Bytes,
    connection: Bytes,
    capacity: ClusterUsage,
    batch: usize,
}

impl<O: Territory> Registering<O> {
    pub fn new(office: O, application: Application, batch: usize) -> Self {
        Self {
            context: Context::from(office.clone()),
            office,
            name: application.name.into_bytes(),
            connection: application.connection,
            capacity: application.capacity,
            batch,
        }
    }

    pub async fn run(self) -> Result<(), Fault> {
        let entry = self
            .context
            .manage(async |transaction| self.enlist(transaction).await)
            .await?;
        self.establish(entry.id).await?;
        self.context
            .manage(async |transaction| self.open(transaction, entry.id).await)
            .await
    }

    fn announce(&self, event: Event, id: Uid, capacity: &ClusterUsage) {
        let capacity = format!("NumTenantGroups: {}", capacity.tenant_groups);
        self.office.host().report(
            event
                .detail(c"ClusterName", &self.name)
                .detail(c"ClusterID", id.abbreviated())
                .detail(c"Capacity", capacity)
                .detail(c"ConnectionString", &self.connection),
        );
    }

    async fn enlist(&self, transaction: &O::Transaction) -> Result<ClusterEntry, Fault> {
        let entry = match perhaps_cluster(transaction.clone(), self.name.clone()).await? {
            Some(known) => self.resumed(known),
            None => {
                let cluster = DataCluster {
                    entry: ClusterEntry {
                        id: self.office.unique_id(),
                        capacity: self.capacity.clone(),
                        allocated: ClusterUsage { tenant_groups: 0 },
                        state: ClusterState::Registering as i32,
                    },
                    connection: self.connection.clone(),
                };
                transaction.erase(&active_restore_id(&self.name))?;
                Ledger(transaction).enter(&self.name, &cluster)?;
                Ok(cluster.entry)
            }
        }?;
        let registering = Event::info(c"RegisteringDataCluster");
        self.announce(registering, entry.id, &entry.capacity);
        Ok(entry)
    }

    fn resumed(&self, known: DataCluster) -> Result<ClusterEntry, Fault> {
        let is_alike = known.entry.capacity == self.capacity && known.connection == self.connection;
        match (ClusterState::of_number(known.entry.state)?, is_alike) {
            (ClusterState::Removing, _) => Err(Fault::genuine(ErrorCode::CLUSTER_REMOVED)),
            (ClusterState::Registering, true) => Ok(known.entry),
            _ => Err(Fault::genuine(ErrorCode::CLUSTER_ALREADY_EXISTS)),
        }
    }

    async fn establish(&self, id: Uid) -> Result<(), Fault> {
        let rollback = OnceCell::new();
        let begin_rollback = |_| drop(rollback.set(self.roll_back(id)));
        let configured = witnessed(begin_rollback, self.configure(id)).await;
        if let Some(rollback) = rollback.into_inner() {
            rollback.await.unwrap_or_default();
        }
        configured
    }

    fn roll_back(&self, id: Uid) -> Eventual<()> {
        let removal = Removal {
            name: self.name.clone(),
            rigor: Rigor::Forced,
            patience: ROLLBACK_PATIENCE,
            batch: self.batch,
            suspect: Some(Suspect {
                id,
                state: ClusterState::Registering,
            }),
        };
        let removing = Removing::new(self.office.apart(), removal);
        let (host, name) = (self.office.host().clone(), self.name.clone());
        let connection = self.connection.clone();
        let conclude = move |event: Event| {
            host.report(
                event
                    .detail(c"ClusterName", &name)
                    .detail(c"ConnectionString", &connection),
            );
        };
        Eventual::launch(async move {
            let failed = Event::new(Severity::Warning, c"RegisterClusterRollbackFailed");
            let fail = |_| conclude(failed.clone());
            witnessed(fail, removing.run(Vantage::Management)).await?;
            conclude(Event::info(c"RegisterClusterRolledBack"));
            Ok(())
        })
    }

    async fn configure(&self, id: Uid) -> Result<(), Fault> {
        let neighbor = self.office.neighbor(&self.connection);
        neighbor.open().await?;
        let transaction = neighbor.begin();
        let management = self
            .office
            .standing()?
            .registration
            .ok_or_else(|| Fault::violated("the management cluster is known"))?;
        let (crew, contents) = (Crew::default(), Cell::new(None));
        let ordinary = ordinary_keys()?;
        let every_name = Span {
            begin: Bytes::new(),
            end: Bytes::from_static(BEYOND_NAMES),
            rows: 1,
        };
        persevere(
            &transaction,
            &[Privilege::SystemKeys],
            async |transaction| {
                crew.dismiss();
                let book = Book::<_, Local>::of(transaction);
                let tenants = crew.launch(book.names(&every_name));
                contents.set(Some(transaction.defer_rows(&ordinary, 1)));
                let tombstone = crew.launch(transaction.property(&registration_tombstone(id)));
                match registered(transaction).await? {
                    Some(known) if self.is_registered_as(&known, &management, id) => Ok(()),
                    Some(_) => Err(Fault::genuine(ErrorCode::CLUSTER_ALREADY_REGISTERED)),
                    None => {
                        match tombstone.await? {
                            Some(_) => Err(Fault::genuine(ErrorCode::CLUSTER_REMOVED)),
                            None => Ok(()),
                        }?;
                        self.vacant(&tenants.await?, c"CannotRegisterClusterWithTenants")?;
                        let contents = contents.take().ok_or(Fault::INTERNAL)?;
                        let contents = contents().await?.every();
                        self.vacant(&contents, c"CannotRegisterClusterWithData")?;
                        let registration = management
                            .clone()
                            .into_data_cluster(self.name.clone(), id)?;
                        let registration = RegistrationEntry::from(registration);
                        transaction.set(REGISTRATION, &storable(&registration))?;
                        book.forget_last_id()?;
                        transaction.clear(&active_restore_ids())?;
                        let candour = Candour::at(self.office.host(), CONFIGURING);
                        transaction.commit_with(candour).await?;
                        let version = transaction.committed_version().0;
                        let configured =
                            Event::info(c"ConfiguredDataCluster").detail(c"Version", version);
                        self.announce(configured, id, &self.capacity);
                        Ok(())
                    }
                }
            },
        )
        .await
    }

    fn is_registered_as(&self, known: &Registration, management: &Registration, id: Uid) -> bool {
        let is_same_cluster =
            known.kind == ClusterKind::Data && known.name == self.name && known.id == id;
        is_same_cluster && known.matches(management)
    }

    fn vacant<T>(&self, found: &[T], complaint: &'static std::ffi::CStr) -> Result<(), Fault> {
        found.is_empty().then_some(()).ok_or_else(|| {
            let complaint = Event::new(Severity::Warning, complaint);
            let complaint = complaint.detail(c"ClusterName", &self.name);
            self.office.host().report(complaint);
            NOT_EMPTY
        })
    }

    async fn open(&self, transaction: &O::Transaction, id: Uid) -> Result<(), Fault> {
        let found = perhaps_cluster(transaction.clone(), self.name.clone()).await?;
        let found = found.ok_or(Fault::genuine(ErrorCode::CLUSTER_REMOVED))?;
        let is_same = found.entry.id == id;
        match (ClusterState::of_number(found.entry.state)?, is_same) {
            (ClusterState::Removing, _) => Err(Fault::genuine(ErrorCode::CLUSTER_REMOVED)),
            (_, false) => Err(Fault::genuine(ErrorCode::CLUSTER_ALREADY_EXISTS)),
            (ClusterState::Ready, true) => Ok(()),
            (ClusterState::Restoring, true) => Err(Fault::genuine(ErrorCode::CLUSTER_RESTORING)),
            (ClusterState::Registering, true) => {
                let cluster = DataCluster {
                    entry: ClusterEntry {
                        state: ClusterState::Ready as i32,
                        ..found.entry
                    },
                    connection: self.connection.clone(),
                };
                let ledger = Ledger(transaction);
                ledger.offer(&self.name, &cluster.entry)?;
                ledger.enter(&self.name, &cluster)?;
                let registered = Event::info(c"RegisteredDataCluster");
                self.announce(registered, id, &cluster.entry.capacity);
                Ok(())
            }
        }
    }
}
