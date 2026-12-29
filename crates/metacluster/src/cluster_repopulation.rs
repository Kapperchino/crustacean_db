use std::{
    cell::Cell,
    collections::{HashMap, HashSet},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::database::{Privilege, Transaction, persevere};
use crustacean_core::{error::ErrorCode, tuple::printable};
use crustacean_runtime::{
    crew::Crew,
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Site},
    last_first::every,
};
use crustacean_tenancy::{
    book::{Book, Handle, Local},
    creation::{IdPrefix, id_prefix},
    deed::{Candour, Deed},
    entry::TenantEntry,
    kind::{REGISTRATION, registered},
    registration::{Registration, RegistrationEntry},
    stored::storable,
};
use crustacean_wire::uid::Uid;

use crate::{
    cluster::{ClusterEntry, ClusterState, ClusterUsage, DataCluster},
    cluster_restore::{Claim, Effect, PrefixReuse, Residents, Restoring},
    context::{Reception, Welcome},
    groups::{Quarters, seat},
    ledger::{Ledger, Occupant},
    metadata::registration_tombstone,
    office::{Neighbor, Territory},
    search::perhaps_cluster,
    tenant::{AssignedTenant, Global},
};

const ATTACHING: Site = Site {
    component: "RestoreCluster",
    number: 2,
};
const TAKEN: Fault = Fault::genuine(ErrorCode::TENANT_ALREADY_EXISTS);
const UNNUMBERED: i64 = -1;

pub async fn repopulate<O: Territory>(restoring: Restoring<O>) -> Result<(), Fault> {
    let (context, plan) = (&restoring.context, &restoring.plan);
    let id = Cell::new(Uid::default());
    context
        .manage(async |transaction| enter(&restoring, transaction, &id).await)
        .await?;
    let known_last_id = attach(&restoring, id.get()).await?;
    match plan.effect {
        Effect::Applied => {
            restoring
                .manage(|transaction| {
                    let restoring = restoring.clone();
                    async move {
                        let name = restoring.plan.name.clone();
                        restoring.context.choose(&transaction, name).await
                    }
                })
                .await
        }
        Effect::Rehearsed => Ok(()),
    }?;
    let assigned = restoring.roll().await?.tenants;
    let disconnected = match plan.effect {
        Effect::Applied => Reception::Refused,
        Effect::Rehearsed => {
            let neighbor = restoring.office.neighbor(&plan.connection);
            neighbor.open().await?;
            restoring.office.adopt(neighbor);
            Reception::Accepted
        }
    };
    let welcome = Welcome {
        disconnected,
        mismatched: Reception::Refused,
    };
    let residents = restoring.residents(welcome).await?;
    let last_id = Rc::new(Cell::new(None));
    let repopulating = Repopulating {
        restoring: restoring.clone(),
        known_last_id,
        last_id: last_id.clone(),
    };
    repopulating.fill(&assigned, &residents).await?;
    match plan.effect {
        Effect::Applied => {
            restoring
                .conclude(c"DataClusterRestoredToMetacluster", async |transaction| {
                    let book = Book::<_, Local>::of(transaction);
                    match (restoring.release(transaction).await?, last_id.get()) {
                        (Claim::Gone, _) => Ok(()),
                        (Claim::Released, Some(last)) => book.write_last_id(last),
                        (Claim::Released, None) => book.forget_last_id(),
                    }
                })
                .await
        }
        Effect::Rehearsed => Ok(()),
    }
}

async fn enter<O: Territory>(
    restoring: &Restoring<O>,
    transaction: &O::Transaction,
    id: &Cell<Uid>,
) -> Result<(), Fault> {
    let name = &restoring.plan.name;
    let known = perhaps_cluster(transaction.clone(), name.clone()).await?;
    let known = known
        .map(|known| own_entry(known.entry, id.get()))
        .transpose()?;
    match (known, restoring.plan.effect) {
        (Some(None), _) => {
            let refusal = Event::info(c"RestoredClusterAlreadyExists");
            restoring.report(refusal.detail(c"ClusterName", name));
            Err(Fault::genuine(ErrorCode::CLUSTER_ALREADY_EXISTS))
        }
        (_, Effect::Rehearsed) => Ok(()),
        (known, Effect::Applied) => {
            restoring.claim(transaction)?;
            if known.is_none() {
                id.set(restoring.office.unique_id());
            }
            let none = ClusterUsage { tenant_groups: 0 };
            let cluster = DataCluster {
                entry: ClusterEntry {
                    id: id.get(),
                    capacity: none.clone(),
                    allocated: none,
                    state: ClusterState::Restoring as i32,
                },
                connection: restoring.plan.connection.clone(),
            };
            Ledger(transaction).enter(name, &cluster)?;
            let version = transaction.committed_version().0;
            restoring.report(
                Event::info(c"RegisteredRestoringDataCluster")
                    .detail(c"ClusterName", name)
                    .detail(c"ClusterID", id.get().abbreviated())
                    .detail(c"Capacity", "NumTenantGroups: 0")
                    .detail(c"Version", version)
                    .detail(c"ConnectionString", &cluster.connection),
            );
            Ok(())
        }
    }
}

fn own_entry(entry: ClusterEntry, id: Uid) -> Result<Option<ClusterEntry>, Fault> {
    let is_restoring = ClusterState::of_number(entry.state)? == ClusterState::Restoring;
    let is_own = id != Uid::default() && entry.id == id;
    Ok(Some(entry).filter(|_| is_restoring && is_own))
}

async fn attach<O: Territory>(restoring: &Restoring<O>, id: Uid) -> Result<Option<i64>, Fault> {
    let neighbor = restoring.office.neighbor(&restoring.plan.connection);
    neighbor.open().await?;
    let transaction = neighbor.begin();
    let crew = Crew::default();
    persevere(
        &transaction,
        &[Privilege::SystemKeys],
        async |transaction| {
            crew.dismiss();
            let tombstone = crew.launch(transaction.property(&registration_tombstone(id)));
            let last_id = crew.launch(Book::<_, Local>::of(transaction).last_id());
            let known = registered(transaction).await?;
            match tombstone.await? {
                Some(_) => Err(Fault::genuine(ErrorCode::CLUSTER_REMOVED)),
                None => Ok(()),
            }?;
            let last_id = last_id.await?;
            let management = restoring
                .office
                .standing()?
                .registration
                .ok_or_else(|| Fault::violated("the management cluster is known"))?;
            let registration = management.into_data_cluster(restoring.plan.name.clone(), id)?;
            match (known, restoring.plan.effect) {
                (Some(known), _) if registration.matches(&known) => Ok(()),
                (Some(known), _) => Err(engaged(restoring, &known, &registration)),
                (None, Effect::Applied) => {
                    let registration = RegistrationEntry::from(registration);
                    transaction.set(REGISTRATION, &storable(&registration))?;
                    restoring.claim(transaction)?;
                    let candour = Candour::at(&restoring.office, ATTACHING);
                    transaction.commit_with(candour).await
                }
                (None, Effect::Rehearsed) => Ok(()),
            }?;
            Ok(last_id)
        },
    )
    .await
}

fn engaged<O: Territory>(
    restoring: &Restoring<O>,
    known: &Registration,
    wanted: &Registration,
) -> Fault {
    restoring.report(
        Event::new(
            Severity::Warning,
            c"MetaclusterRestoreClusterAlreadyRegistered",
        )
        .detail(c"ExistingRegistration", known.description())
        .detail(c"NewRegistration", wanted.description()),
    );
    Fault::genuine(ErrorCode::CLUSTER_ALREADY_REGISTERED)
}

struct Repopulating<O: Territory> {
    restoring: Restoring<O>,
    known_last_id: Option<i64>,
    last_id: Rc<Cell<Option<i64>>>,
}

impl<O: Territory> Clone for Repopulating<O> {
    fn clone(&self) -> Self {
        Self {
            restoring: self.restoring.clone(),
            known_last_id: self.known_last_id,
            last_id: self.last_id.clone(),
        }
    }
}

impl<O: Territory> Repopulating<O> {
    async fn fill(
        &self,
        assigned: &HashMap<i64, AssignedTenant>,
        residents: &Residents,
    ) -> Result<(), Fault> {
        let plan = &self.restoring.plan;
        let prefix = self
            .restoring
            .manage(|transaction| self.clone().continue_ids(transaction))
            .await?;
        let (mut added, mut batch) = (0, Vec::new());
        for (id, resident) in residents.tenants.iter() {
            match assigned.get(id) {
                None => {
                    added += 1;
                    batch.push(resident.clone());
                }
                Some(assigned) => self.confirm_same(assigned, resident)?,
            }
            if batch.len() == plan.batch {
                self.add(std::mem::take(&mut batch), prefix).await?;
            }
        }
        match batch.is_empty() {
            true => Ok(()),
            false => self.add(batch, prefix).await,
        }?;
        match plan.effect {
            Effect::Applied => {}
            Effect::Rehearsed => self.restoring.tell(&format!(
                "Restore will add {added} tenant(s) to the management cluster from the data cluster `{}'",
                printable(&plan.name)
            )),
        }
        Ok(())
    }

    fn confirm_same(&self, assigned: &AssignedTenant, resident: &TenantEntry) -> Result<(), Fault> {
        let is_at_home =
            assigned.name == resident.name && assigned.cluster == self.restoring.plan.name;
        (is_at_home && assigned.agrees_with(resident))
            .then_some(())
            .ok_or_else(|| {
                self.restoring.tell(&format!(
                    "The tenant `{}' has the same ID {} as an existing tenant `{}' on cluster `{}'",
                    printable(&resident.name),
                    resident.id,
                    printable(&assigned.name),
                    printable(&assigned.cluster)
                ));
                TAKEN
            })
    }

    async fn continue_ids(self, transaction: O::Transaction) -> Result<IdPrefix, Fault> {
        let plan = &self.restoring.plan;
        let book = Book::<_, Global>::of(&transaction);
        let last_id = book.last_id().await?;
        let prefix = match last_id {
            Some(last) => IdPrefix::of_id(last),
            None => {
                let prefix = id_prefix(&transaction).await?;
                IdPrefix::new(
                    prefix
                        .ok_or_else(|| Fault::violated("a management cluster has an id prefix"))?,
                )?
            }
        };
        let shared = self
            .known_last_id
            .filter(|known| IdPrefix::of_id(*known) == prefix);
        match (shared, plan.reuse) {
            (None, _) => Ok(()),
            (Some(_), PrefixReuse::Refused) => {
                self.restoring.tell(&format!(
                    "The data cluster being added is using the same tenant ID prefix {} as the management cluster.",
                    prefix.number()
                ));
                Err(Fault::genuine(ErrorCode::INVALID_METACLUSTER_CONFIGURATION))
            }
            (Some(known), PrefixReuse::Forced) => {
                self.last_id.set(Some(known));
                match plan.effect {
                    Effect::Applied if known > last_id.unwrap_or(UNNUMBERED) => {
                        book.write_last_id(known)
                    }
                    Effect::Applied | Effect::Rehearsed => Ok(()),
                }
            }
        }?;
        Ok(prefix)
    }

    async fn add(&self, batch: Vec<TenantEntry>, prefix: IdPrefix) -> Result<(), Fault> {
        self.restoring
            .manage(|transaction| self.clone().add_batch(transaction, batch.clone(), prefix))
            .await
    }

    async fn add_batch(
        self,
        transaction: O::Transaction,
        batch: Vec<TenantEntry>,
        prefix: IdPrefix,
    ) -> Result<(), Fault> {
        transaction.claim(Privilege::ReadSystemKeys)?;
        let ids = batch.iter().map(|tenant| tenant.id);
        let largest = ids.filter(|id| IdPrefix::of_id(*id) == prefix).max();
        self.last_id.set(self.last_id.get().max(largest));
        let groups: Vec<Option<Bytes>> = batch.iter().map(|tenant| tenant.group.clone()).collect();
        let added = batch
            .into_iter()
            .map(|tenant| self.clone().admit(transaction.clone(), tenant));
        let added = every(added).await?;
        let fresh = groups
            .into_iter()
            .zip(added)
            .filter(|(_, quarters)| *quarters == Quarters::Fresh)
            .map(|(group, _)| group);
        let (named, unnamed): (Vec<_>, Vec<_>) = fresh.partition(Option::is_some);
        let named: HashSet<Option<Bytes>> = named.into_iter().collect();
        match self.restoring.plan.effect {
            Effect::Applied => {
                let added = (named.len() + unnamed.len()) as i32;
                self.record(&transaction, added, largest).await
            }
            Effect::Rehearsed => Ok(()),
        }
    }

    async fn record(
        &self,
        transaction: &O::Transaction,
        added_groups: i32,
        largest: Option<i64>,
    ) -> Result<(), Fault> {
        let entry = self.restoring.context.cluster()?.entry;
        match (added_groups, ClusterState::of_number(entry.state)?) {
            (0, _) => Ok(()),
            (_, ClusterState::Restoring) => {
                let updated = ClusterEntry {
                    allocated: ClusterUsage {
                        tenant_groups: entry.allocated.tenant_groups + added_groups,
                    },
                    ..entry.clone()
                };
                Ledger(transaction).rewrite(&self.restoring.plan.name, &entry, &updated)
            }
            _ => Err(Fault::genuine(ErrorCode::CONFLICTING_RESTORE)),
        }?;
        let book = Book::<_, Global>::of(transaction);
        let last_id = book.last_id().await?.unwrap_or(UNNUMBERED);
        match largest.filter(|largest| *largest > last_id) {
            Some(largest) => book.write_last_id(largest),
            None => Ok(()),
        }?;
        book.touch()
    }

    async fn admit(
        self,
        transaction: O::Transaction,
        resident: TenantEntry,
    ) -> Result<Quarters, Fault> {
        let book = Book::<_, Global>::of(&transaction);
        let group = resident.group.as_ref().map(|name| book.group(name));
        self.confirm_numbered(&resident)?;
        let handle = Handle::Name(resident.name.clone());
        match book.perhaps(handle).await? {
            Some(existing) => self.meet(&existing, &resident),
            None => {
                let name = self.restoring.plan.name.clone();
                let tenant = AssignedTenant::adopted(resident, name);
                match self.restoring.plan.effect {
                    Effect::Applied => enter_tenant(&transaction, &tenant),
                    Effect::Rehearsed => Ok(()),
                }?;
                let group = match group {
                    Some(group) => group.await?,
                    None => None,
                };
                let quarters = match group {
                    None => Ok(Quarters::Fresh),
                    Some(group) if group.cluster == tenant.cluster => Ok(Quarters::Shared),
                    Some(group) => Err(self.scattered(&tenant, &group.cluster)),
                }?;
                match self.restoring.plan.effect {
                    Effect::Applied => seat(&transaction, &tenant, quarters),
                    Effect::Rehearsed => Ok(()),
                }?;
                Ok(quarters)
            }
        }
    }

    fn confirm_numbered(&self, resident: &TenantEntry) -> Result<(), Fault> {
        let is_ahead = self.known_last_id.is_some_and(|last| {
            IdPrefix::of_id(resident.id) == IdPrefix::of_id(last) && resident.id > last
        });
        match (is_ahead, self.restoring.plan.effect) {
            (true, Effect::Applied) => Err(Fault::violated("a tenant id was handed out before")),
            _ => Ok(()),
        }
    }

    fn meet(&self, existing: &AssignedTenant, resident: &TenantEntry) -> Result<Quarters, Fault> {
        let is_known = existing.id == resident.id && existing.agrees_with(resident);
        let is_at_home = existing.cluster == self.restoring.plan.name;
        let name = printable(&resident.name);
        match (is_at_home, is_known, self.restoring.plan.effect) {
            (true, true, _) => Ok(Quarters::Shared),
            (true, false, Effect::Applied) => {
                Err(Fault::violated("a tenant stays as it is during a restore"))
            }
            (true, false, Effect::Rehearsed) => {
                self.restoring.tell(&format!(
                    "The tenant `{name}' was modified concurrently with the restore dry-run"
                ));
                Err(TAKEN)
            }
            (false, ..) => {
                self.restoring.tell(&format!(
                    "The tenant `{name}' already exists on cluster `{}'",
                    printable(&existing.cluster)
                ));
                Err(TAKEN)
            }
        }
    }

    fn scattered(&self, tenant: &AssignedTenant, home: &[u8]) -> Fault {
        self.restoring.tell(&format!(
            "The tenant `{}' is part of a tenant group `{}' that already exists on cluster `{}'",
            printable(&tenant.name),
            printable(tenant.group.as_deref().unwrap_or_default()),
            printable(home)
        ));
        Fault::genuine(ErrorCode::INVALID_TENANT_CONFIGURATION)
    }
}

fn enter_tenant<X: Deed>(transaction: &X, tenant: &AssignedTenant) -> Result<(), Fault> {
    let (book, ledger) = (Book::<_, Global>::of(transaction), Ledger(transaction));
    book.write(tenant)?;
    book.name(&tenant.name, tenant.id)?;
    book.add_to_count(1)?;
    ledger.add_tenants(&tenant.cluster, 1)?;
    let occupant = Occupant::Settled {
        name: &tenant.name,
        id: tenant.id,
    };
    ledger.admit(&tenant.cluster, occupant)
}
