use std::{cell::Cell, collections::BTreeMap, rc::Rc};

use bytes::Bytes;
use crustacean_backup::database::{Privilege, Transaction, persevere};
use crustacean_core::{error::ErrorCode, tuple::printable};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Site},
    last_first::every,
};
use crustacean_tenancy::{
    book::{Book, Handle, Local},
    configuration::configure,
    deed::{Candour, Deed},
    entry::TenantEntry,
    kind::{REGISTRATION, registered},
    registration::{ClusterKind, Registration, RegistrationEntry},
    removal::remove,
    renaming::{Renaming, Subject, rename},
    stored::storable,
};
use futures::future::try_join;

use crate::{
    cluster::{ClusterEntry, ClusterState},
    cluster_restore::{Effect, Joining, Residents, Restoring, Roll},
    context::{Reception, Welcome},
    ledger::Ledger,
    office::{Neighbor, Territory},
    tenant::{AssignedTenant, Global, TenantState},
};

const RECOGNIZING: Site = Site {
    component: "RestoreCluster",
    number: 1,
};
const DETOUR: &[u8] = b"\xfe/restoreTenant/";
const LOST: &[u8] = b"The tenant is missing after restoring its data cluster";
const FOREIGN: Fault = Fault::genuine(ErrorCode::CLUSTER_ALREADY_REGISTERED);

pub async fn realign<O: Territory>(restoring: Restoring<O>) -> Result<(), Fault> {
    let (context, plan) = (&restoring.context, &restoring.plan);
    context
        .manage(async |transaction| context.choose(transaction, plan.name.clone()).await)
        .await?;
    recognize(&restoring).await?;
    match plan.effect {
        Effect::Applied => close(&restoring).await,
        Effect::Rehearsed => Ok(()),
    }?;
    let roll = restoring.roll().await?;
    let welcome = Welcome {
        disconnected: Reception::Refused,
        mismatched: match (plan.effect, plan.joining) {
            (Effect::Rehearsed, Joining::Forced) => Reception::Accepted,
            _ => Reception::Refused,
        },
    };
    let residents = restoring.residents(welcome).await?;
    let realigning = Realigning {
        restoring: restoring.clone(),
        roll: Rc::new(roll),
        residents: Rc::new(residents),
    };
    realigning.reconcile().await?;
    realigning.mark_missing().await?;
    match plan.effect {
        Effect::Applied => {
            restoring
                .conclude(
                    c"MetaclusterRepopulatedFromDataCluster",
                    async |transaction| restoring.release(transaction).await.map(drop),
                )
                .await
        }
        Effect::Rehearsed => Ok(()),
    }
}

async fn recognize<O: Territory>(restoring: &Restoring<O>) -> Result<(), Fault> {
    let neighbor = restoring.office.neighbor(&restoring.plan.connection);
    neighbor.open().await?;
    let transaction = neighbor.begin();
    persevere(
        &transaction,
        &[Privilege::SystemKeys],
        async |transaction| {
            let known = registered(transaction)
                .await?
                .ok_or(Fault::genuine(ErrorCode::INVALID_DATA_CLUSTER))?;
            let expected = restoring
                .office
                .standing()?
                .registration
                .ok_or_else(|| Fault::violated("a restored cluster has a registration"))?;
            match known.matches(&expected) {
                true => namesake(restoring, &known),
                false => join(restoring, transaction, &known, expected),
            }?;
            restoring.office.adopt(neighbor.clone());
            match restoring.plan.effect {
                Effect::Applied => {
                    let candour = Candour::at(&restoring.office, RECOGNIZING);
                    transaction.commit_with(candour).await
                }
                Effect::Rehearsed => Ok(()),
            }
        },
    )
    .await
}

fn namesake<O: Territory>(restoring: &Restoring<O>, known: &Registration) -> Result<(), Fault> {
    let name = &restoring.plan.name;
    (known.name == *name).then_some(()).ok_or_else(|| {
        restoring.report(
            Event::new(Severity::Warning, c"MetaclusterRestoreClusterNameMismatch")
                .detail(c"ExistingName", &known.name)
                .detail(c"ManagementClusterRegistration", name),
        );
        FOREIGN
    })
}

fn join<O: Territory>(
    restoring: &Restoring<O>,
    transaction: &O::Transaction,
    known: &Registration,
    expected: Registration,
) -> Result<(), Fault> {
    match (restoring.plan.joining, restoring.plan.effect) {
        (Joining::Matching, _) => {
            restoring.report(
                Event::new(Severity::Warning, c"MetaclusterRestoreClusterMismatch")
                    .detail(c"ExistingRegistration", known.description())
                    .detail(c"ManagementClusterRegistration", expected.description()),
            );
            Err(FOREIGN)
        }
        (Joining::Forced, Effect::Applied) => {
            (expected.kind == ClusterKind::Data)
                .then_some(())
                .ok_or_else(|| Fault::violated("a restored cluster is a data cluster"))?;
            transaction.set(REGISTRATION, &storable(&RegistrationEntry::from(expected)))
        }
        (Joining::Forced, Effect::Rehearsed) => {
            restoring.tell(&format!(
                "Move data cluster to new metacluster\n        original: {}\n        updated:  {}",
                known.description(),
                expected.description()
            ));
            Ok(())
        }
    }
}

async fn close<O: Territory>(restoring: &Restoring<O>) -> Result<(), Fault> {
    let last_id = Cell::new(None);
    let marked = restoring
        .context
        .manage(async |transaction| {
            mark_restoring(restoring, transaction)?;
            last_id.set(Book::<_, Global>::of(transaction).last_id().await?);
            let marked = Event::info(c"MarkedDataClusterRestoring");
            restoring.report(marked.detail(c"Name", &restoring.plan.name));
            Ok(())
        })
        .await;
    match marked {
        Err(fault) if fault.code != ErrorCode::CLUSTER_RESTORING => Err(fault),
        _ => Ok(()),
    }?;
    restoring
        .context
        .reach(Welcome::STRICT, async |transaction| {
            restoring.claim(transaction)?;
            let book = Book::<_, Local>::of(transaction);
            match last_id.get() {
                Some(last) => book.write_last_id(last),
                None => book.forget_last_id(),
            }
        })
        .await
}

fn mark_restoring<O: Territory>(
    restoring: &Restoring<O>,
    transaction: &O::Transaction,
) -> Result<(), Fault> {
    restoring.claim(transaction)?;
    let entry = restoring.context.cluster()?.entry;
    match ClusterState::of_number(entry.state)? {
        ClusterState::Restoring => Ok(()),
        _ => {
            let updated = ClusterEntry {
                state: ClusterState::Restoring as i32,
                ..entry.clone()
            };
            let (name, ledger) = (&restoring.plan.name, Ledger(transaction));
            ledger.revise(name, &entry, &updated)?;
            ledger.connect(name, &restoring.plan.connection)?;
            match updated.has_capacity() {
                true => ledger.withhold(name, &updated),
                false => Ok(()),
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Stray {
    Unknown,
    Elsewhere(Bytes),
    Leaving,
}

impl Stray {
    fn reason(&self) -> String {
        match self {
            Self::Unknown => String::new(),
            Self::Elsewhere(cluster) => format!(
                " because it is now located on the cluster `{}'",
                printable(cluster)
            ),
            Self::Leaving => " because it is in the REMOVING state".into(),
        }
    }

    fn description(&self) -> &'static str {
        match self {
            Self::Unknown => "missing tenant",
            Self::Elsewhere(_) | Self::Leaving => "tenant",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Naming {
    Kept,
    Direct,
    Detour,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Drift {
    Absent,
    Revision,
    Settings,
}

impl Drift {
    fn between(assigned: &AssignedTenant, resident: &TenantEntry) -> Self {
        let is_same_revision = assigned.revision == resident.revision;
        match (assigned.agrees_with(resident), is_same_revision) {
            (false, _) => Self::Settings,
            (true, false) => Self::Revision,
            (true, true) => Self::Absent,
        }
    }
}

#[derive(Clone)]
struct Settled {
    name: Bytes,
    tenant: AssignedTenant,
}

impl Settled {
    fn destination(&self) -> TenantEntry {
        let local = self.tenant.local();
        TenantEntry {
            name: self.tenant.destination.clone().unwrap_or(local.name),
            ..local
        }
    }
}

struct Realigning<O: Territory> {
    restoring: Restoring<O>,
    roll: Rc<Roll>,
    residents: Rc<Residents>,
}

impl<O: Territory> Clone for Realigning<O> {
    fn clone(&self) -> Self {
        Self {
            restoring: self.restoring.clone(),
            roll: self.roll.clone(),
            residents: self.residents.clone(),
        }
    }
}

impl<O: Territory> Realigning<O> {
    async fn reconcile(&self) -> Result<(), Fault> {
        let tenants = self.residents.tenants.iter();
        let settled = every(tenants.map(|(_, tenant)| self.clone().settle(tenant.clone()))).await?;
        match self.restoring.plan.effect {
            Effect::Applied => self.leave_detours(settled).await,
            Effect::Rehearsed => Ok(()),
        }
    }

    fn assignment(&self, resident: &TenantEntry) -> Result<AssignedTenant, Stray> {
        let known = self.roll.tenants.get(&resident.id);
        let assigned = known.ok_or(Stray::Unknown)?;
        match assigned.state {
            _ if assigned.cluster != self.restoring.plan.name => {
                Err(Stray::Elsewhere(assigned.cluster.clone()))
            }
            TenantState::Removing => Err(Stray::Leaving),
            _ => Ok(assigned.clone()),
        }
    }

    async fn settle(self, resident: TenantEntry) -> Result<Option<Settled>, Fault> {
        match self.assignment(&resident) {
            Err(stray) => self.expel(resident, stray).await.map(|()| None),
            Ok(assigned) => {
                let (name, naming) = self.settle_name(&resident, &assigned).await?;
                self.settle_settings(&resident, &assigned, &name, naming)
                    .await?;
                Ok(Some(Settled {
                    name,
                    tenant: assigned,
                }))
            }
        }
    }

    async fn expel(&self, resident: TenantEntry, stray: Stray) -> Result<(), Fault> {
        let (id, limits) = (resident.id, self.restoring.plan.limits);
        match self.restoring.plan.effect {
            Effect::Applied => {
                self.restoring
                    .reach(Welcome::STRICT, |transaction| {
                        remove(transaction, id, ClusterKind::Data, limits)
                    })
                    .await
            }
            Effect::Rehearsed => {
                self.restoring.tell(&format!(
                    "Delete {} `{}' with ID {id} on data cluster{}",
                    stray.description(),
                    printable(&resident.name),
                    stray.reason()
                ));
                Ok(())
            }
        }
    }

    async fn settle_name(
        &self,
        resident: &TenantEntry,
        assigned: &AssignedTenant,
    ) -> Result<(Bytes, Naming), Fault> {
        let desired = match (assigned.state, &assigned.destination) {
            (TenantState::Renaming, Some(destination)) => Ok(destination),
            (TenantState::Renaming, None) => {
                Err(Fault::violated("a tenant being renamed has a destination"))
            }
            _ => Ok(&assigned.name),
        }?;
        let naming = match (
            resident.name == *desired,
            self.residents.names.contains(desired),
        ) {
            (true, _) => Naming::Kept,
            (false, true) => Naming::Detour,
            (false, false) => Naming::Direct,
        };
        let name: Bytes = match naming {
            Naming::Kept | Naming::Direct => desired.clone(),
            Naming::Detour => [DETOUR, desired].concat().into(),
        };
        match (naming, self.restoring.plan.effect) {
            (Naming::Kept, _) => Ok(()),
            (Naming::Direct | Naming::Detour, Effect::Applied) => {
                let renaming = Renaming {
                    from: resident.name.clone(),
                    to: name.clone(),
                };
                let (id, revision) = (resident.id, assigned.revision);
                self.restoring
                    .reach(Welcome::STRICT, |transaction| {
                        let restoring = self.restoring.clone();
                        rename_resident(restoring, transaction, renaming.clone(), id, revision)
                    })
                    .await
            }
            (Naming::Direct | Naming::Detour, Effect::Rehearsed) => {
                let manner = match naming {
                    Naming::Detour => " via temporary name",
                    Naming::Kept | Naming::Direct => "",
                };
                self.restoring.tell(&format!(
                    "Rename tenant `{}' with ID {} to `{}' on data cluster{manner}",
                    printable(&resident.name),
                    resident.id,
                    printable(desired)
                ));
                Ok(())
            }
        }?;
        Ok((name, naming))
    }

    async fn settle_settings(
        &self,
        resident: &TenantEntry,
        assigned: &AssignedTenant,
        name: &Bytes,
        naming: Naming,
    ) -> Result<(), Fault> {
        let drift = Drift::between(assigned, resident);
        let tell = |extent: &str| {
            self.restoring.tell(&format!(
                "Update tenant configuration for tenant `{}' with ID {} on data cluster{extent}",
                printable(&resident.name),
                resident.id,
            ));
        };
        match (drift, self.restoring.plan.effect, naming) {
            (Drift::Absent, ..) => {}
            (Drift::Settings, Effect::Rehearsed, _) => tell(""),
            (Drift::Revision, Effect::Rehearsed, Naming::Kept) => tell(" (internal metadata only)"),
            (Drift::Revision, Effect::Rehearsed, _) => {}
            (Drift::Settings | Drift::Revision, Effect::Applied, _) => {
                let updated = TenantEntry {
                    name: name.clone(),
                    ..assigned.local()
                };
                let revision = resident.revision;
                self.restoring
                    .reach(Welcome::STRICT, |transaction| {
                        update_resident(transaction, updated.clone(), revision)
                    })
                    .await?;
            }
        }
        Ok(())
    }

    async fn leave_detours(&self, settled: Vec<Option<Settled>>) -> Result<(), Fault> {
        let mut waiting = BTreeMap::new();
        for settled in settled.into_iter().flatten() {
            let destination = settled.destination();
            if settled.name.starts_with(DETOUR) && settled.name != destination.name {
                waiting.insert(settled.name, destination);
                if waiting.len() >= self.restoring.plan.batch {
                    self.rename_batch(&waiting).await?;
                }
            }
        }
        match waiting.is_empty() {
            true => Ok(()),
            false => self.rename_batch(&waiting).await,
        }
    }

    async fn rename_batch(&self, waiting: &BTreeMap<Bytes, TenantEntry>) -> Result<(), Fault> {
        self.restoring
            .reach(Welcome::STRICT, |transaction| {
                let renamed = waiting.iter().map(|(name, tenant)| {
                    let renaming = Renaming {
                        from: name.clone(),
                        to: tenant.name.clone(),
                    };
                    let restoring = self.restoring.clone();
                    let (id, revision) = (tenant.id, tenant.revision);
                    rename_resident(restoring, transaction.clone(), renaming, id, revision)
                });
                let renamed: Vec<_> = renamed.collect();
                async move { every(renamed).await.map(drop) }
            })
            .await
    }

    async fn mark_missing(&self) -> Result<(), Fault> {
        let absences = [TenantState::Registering, TenantState::Removing];
        let missing: Vec<&AssignedTenant> = self
            .roll
            .own
            .keys()
            .filter(|id| !self.residents.tenants.contains(id))
            .filter_map(|id| self.roll.tenants.get(id))
            .filter(|tenant| !absences.contains(&tenant.state))
            .collect();
        match self.restoring.plan.effect {
            Effect::Applied => self.fail(&missing).await,
            Effect::Rehearsed => {
                for tenant in missing {
                    self.restoring.tell(&format!(
                        "The tenant `{}' with ID {} is missing on the data cluster",
                        printable(&tenant.name),
                        tenant.id
                    ));
                }
                Ok(())
            }
        }
    }

    async fn fail(&self, missing: &[&AssignedTenant]) -> Result<(), Fault> {
        let unmarked: Vec<i64> = missing
            .iter()
            .filter(|tenant| tenant.state != TenantState::Failed)
            .map(|tenant| tenant.id)
            .collect();
        for batch in unmarked.chunks(self.restoring.plan.batch) {
            self.restoring
                .manage(|transaction| mark_failed(transaction, batch.to_vec()))
                .await?;
        }
        match missing.len() {
            0 => {}
            count => self.restoring.tell(&format!(
                "The metacluster has {count} tenants that are missing in the restored data cluster"
            )),
        }
        Ok(())
    }
}

async fn mark_failed<X: Deed>(transaction: X, tenants: Vec<i64>) -> Result<(), Fault> {
    let book = Book::<_, Global>::of(&transaction);
    let found = tenants.into_iter().map(|id| book.perhaps(Handle::Id(id)));
    let found = every(found).await?;
    found.into_iter().flatten().try_for_each(|tenant| {
        book.write(&AssignedTenant {
            state: TenantState::Failed,
            error: Bytes::from_static(LOST),
            ..tenant
        })
    })
}

async fn rename_resident<O: Territory>(
    restoring: Restoring<O>,
    transaction: O::Transaction,
    renaming: Renaming,
    id: i64,
    revision: i64,
) -> Result<(), Fault> {
    let book = Book::<_, Local>::of(&transaction);
    let (entry, holder) = try_join(book.perhaps(Handle::Id(id)), book.id_of(&renaming.to)).await?;
    let current = entry.map(|entry| entry.name);
    match (&current, holder) {
        (Some(current), None) if *current == renaming.from => {
            let subject = Subject::Assigned { id, revision };
            rename(transaction, renaming, subject, restoring.plan.limits).await
        }
        (Some(current), Some(holder)) if *current == renaming.to && holder == id => Ok(()),
        _ => {
            let is_present = i64::from(current.is_some());
            restoring.report(
                Event::new(Severity::Alarm, c"RestoreDataClusterRenameError")
                    .detail(c"OldName", &renaming.from)
                    .detail(c"NewName", &renaming.to)
                    .detail(c"TenantID", id)
                    .detail(c"ActualTenantName", current)
                    .detail(c"OldEntryPresent", is_present)
                    .detail(c"NewEntryPresent", i64::from(holder.is_some())),
            );
            let failure = format!(
                "Failed to rename the tenant `{}' to `{}'",
                printable(&renaming.from),
                printable(&renaming.to)
            );
            match holder {
                Some(_) => {
                    let reason = "because the new name is already in use";
                    restoring.tell(&format!("{failure} {reason}"));
                    Err(Fault::genuine(ErrorCode::TENANT_ALREADY_EXISTS))
                }
                None => {
                    let reason = "because the tenant did not have the expected ID";
                    restoring.tell(&format!("{failure} {reason} {id}"));
                    Err(Fault::genuine(ErrorCode::TENANT_NOT_FOUND))
                }
            }
        }
    }
}

async fn update_resident<X: Deed>(
    transaction: X,
    updated: TenantEntry,
    known_revision: i64,
) -> Result<(), Fault> {
    (updated.revision >= known_revision)
        .then_some(())
        .ok_or_else(|| Fault::violated("a data cluster does not run ahead of its metacluster"))?;
    let book = Book::<_, Local>::of(&transaction);
    let current = book.certain(Handle::Id(updated.id)).await?;
    let is_admitted = current.name == updated.name || current.name.starts_with(DETOUR);
    match is_admitted && current.revision <= updated.revision {
        true => {
            let updated = TenantEntry {
                name: current.name.clone(),
                ..updated
            };
            configure(transaction, current, updated).await
        }
        false => Ok(()),
    }
}
