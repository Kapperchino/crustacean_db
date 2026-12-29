use bytes::Bytes;
use crustacean_backup::database::{Privilege, Transaction, persevere};
use crustacean_core::{error::ErrorCode, tuple::printable};
use crustacean_runtime::{
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::{Host, Site},
    priority::Priority,
};
use crustacean_tenancy::{
    book::{Book, Local},
    creation::IdPrefix,
    deed::{Candour, Deed},
    kind::{REGISTRATION, registered},
    registration::ClusterKind,
};
use crustacean_wire::uid::Uid;
use futures::{
    FutureExt,
    future::{Either, select},
};

use crate::{
    cluster::{ClusterEntry, ClusterState, ClusterUsage},
    context::{Context, Reception, Welcome},
    ledger::{Ledger, Rest},
    metadata::{active_restore_id, active_restore_ids, registration_tombstone},
    office::{Membership, Side, Standing, Territory},
    search::cluster,
    tenant::Global,
};

const FORGETTING: Site = Site {
    component: "RemoveCluster",
    number: 1,
};
const REMOVABLE: [ClusterState; 3] = [
    ClusterState::Registering,
    ClusterState::Removing,
    ClusterState::Restoring,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Rigor {
    Careful,
    Forced,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Vantage {
    Management,
    Data,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Notice {
    Undelivered,
    Delivered,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Suspect {
    pub id: Uid,
    pub state: ClusterState,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Removal {
    pub name: Bytes,
    pub rigor: Rigor,
    pub patience: f64,
    pub batch: usize,
    pub suspect: Option<Suspect>,
}

impl Removal {
    fn deadline(&self) -> Option<f64> {
        (self.rigor == Rigor::Forced && self.patience > 0.0).then_some(self.patience)
    }

    fn concerns(&self, entry: &ClusterEntry) -> bool {
        self.suspect
            .is_none_or(|suspect| entry.id == suspect.id && entry.state == suspect.state as i32)
    }
}

#[derive(Clone)]
pub struct Removing<O: Territory> {
    office: O,
    context: Context<O>,
    removal: Removal,
}

fn overlooked<T>(outcome: Result<T, Fault>) -> Result<Option<T>, Fault> {
    match outcome {
        Err(fault) if fault.code == ErrorCode::CLUSTER_REMOVED => Ok(None),
        outcome => outcome.map(Some),
    }
}

impl<O: Territory> Removing<O> {
    pub fn new(office: O, removal: Removal) -> Self {
        office.keep(&Standing {
            tolerated: REMOVABLE.to_vec(),
            ..Standing::default()
        });
        Self {
            context: Context::from(office.clone()),
            office,
            removal,
        }
    }

    pub async fn run(self, vantage: Vantage) -> Result<Notice, Fault> {
        match (vantage, self.removal.rigor) {
            (Vantage::Management, _) => self.expel().await,
            (Vantage::Data, Rigor::Forced) => self.forget().await.map(|()| Notice::Delivered),
            (Vantage::Data, Rigor::Careful) => {
                Err(Fault::genuine(ErrorCode::INVALID_METACLUSTER_OPERATION))
            }
        }
    }

    async fn expel(&self) -> Result<Notice, Fault> {
        let marked = self
            .context
            .manage(async |transaction| self.mark(transaction).await)
            .await;
        let last_id = overlooked(marked)?.flatten();
        let notice = match self.tell(last_id).await {
            Err(fault) if fault.code == ErrorCode::TIMED_OUT => Ok(Notice::Undelivered),
            told => overlooked(told).map(|_| Notice::Delivered),
        }?;
        overlooked(self.purge().await)?;
        Ok(notice)
    }

    async fn mark(&self, transaction: &O::Transaction) -> Result<Option<i64>, Fault> {
        let name = &self.removal.name;
        let found = cluster(transaction.clone(), name.clone()).await?;
        self.context.choose(transaction, name.clone()).await?;
        self.removal
            .concerns(&found.entry)
            .then_some(())
            .ok_or(Fault::genuine(ErrorCode::OPERATION_FAILED))?;
        let entry = self.context.cluster()?.entry;
        let ledger = Ledger(transaction);
        match (self.removal.rigor, ClusterState::of_number(entry.state)?) {
            (Rigor::Careful, _) if entry.allocated.tenant_groups > 0 => {
                Err(Fault::genuine(ErrorCode::CLUSTER_NOT_EMPTY))
            }
            (_, ClusterState::Removing) => Ok(()),
            _ => {
                transaction.erase(&active_restore_id(name))?;
                let removing = ClusterEntry {
                    capacity: ClusterUsage { tenant_groups: 0 },
                    state: ClusterState::Removing as i32,
                    ..entry.clone()
                };
                ledger.revise(name, &entry, &removing)
            }
        }?;
        ledger.withhold(name, &entry)?;
        let last_id = match self.removal.rigor {
            Rigor::Forced => Book::<_, Global>::of(transaction).last_id().await?,
            Rigor::Careful => None,
        };
        let marked = Event::info(c"MarkedDataClusterRemoving").detail(c"Name", name);
        self.office.host().report(marked);
        Ok(last_id)
    }

    async fn tell(&self, last_id: Option<i64>) -> Result<(), Fault> {
        let removing = self.clone();
        let told = Eventual::launch(async move {
            let welcome = Welcome {
                disconnected: Reception::Accepted,
                mismatched: Reception::Refused,
            };
            let context = &removing.context;
            context
                .reach(welcome, async |transaction| {
                    let Standing {
                        registration,
                        membership,
                        ..
                    } = removing.office.standing()?;
                    let registration = registration
                        .ok_or_else(|| Fault::violated("a told data cluster was registered"))?;
                    match membership {
                        Membership::Registered => removing.sever(transaction, last_id).await,
                        Membership::Unregistered => Ok(()),
                    }?;
                    removing.bar(transaction, registration.id, membership)
                })
                .await
        });
        match self.removal.deadline() {
            Some(seconds) => {
                let host = self.office.host();
                let deadline = host.pause(seconds, Priority::DEFAULT_DELAY);
                let told = async move { told.await }.boxed_local();
                match select(told, deadline).await {
                    Either::Left((told, _)) => told,
                    Either::Right(_) => Err(Fault::genuine(ErrorCode::TIMED_OUT)),
                }
            }
            None => told.await,
        }
    }

    async fn sever(&self, transaction: &O::Transaction, last_id: Option<i64>) -> Result<(), Fault> {
        let book = Book::<_, Local>::of(transaction);
        transaction.erase(REGISTRATION)?;
        transaction.clear(&active_restore_ids())?;
        book.forget_burials()?;
        match last_id {
            Some(last) => {
                let known = book.last_id().await?;
                let is_behind = known.is_none_or(|known| {
                    IdPrefix::of_id(known) == IdPrefix::of_id(last) && known < last
                });
                match is_behind {
                    true => book.write_last_id(last),
                    false => Ok(()),
                }
            }
            None => Ok(()),
        }
    }

    fn bar(
        &self,
        transaction: &O::Transaction,
        id: Uid,
        membership: Membership,
    ) -> Result<(), Fault> {
        transaction.set(&registration_tombstone(id), b"")?;
        self.office.host().report(
            Event::info(c"RemovedMetaclusterRegistrationOnDataCluster")
                .detail(c"Name", &self.removal.name)
                .detail(
                    c"WasRegistered",
                    i64::from(membership == Membership::Registered),
                ),
        );
        Ok(())
    }

    async fn purge(&self) -> Result<(), Fault> {
        let name = &self.removal.name;
        let mut rest = Rest::Remaining;
        while rest == Rest::Remaining {
            rest = self
                .context
                .manage(async |transaction| self.clear(transaction).await)
                .await?;
        }
        self.context
            .manage(async |transaction| Ledger(transaction).strike(name))
            .await?;
        let removed = Event::info(c"RemovedDataCluster").detail(c"Name", name);
        self.office.host().report(removed);
        Ok(())
    }

    async fn clear(&self, transaction: &O::Transaction) -> Result<Rest, Fault> {
        let state = ClusterState::of_number(self.context.cluster()?.entry.state)?;
        (state == ClusterState::Removing)
            .then_some(())
            .ok_or_else(|| Fault::violated("only a leaving data cluster is cleared"))?;
        match self.clear_tenants(transaction).await? {
            Rest::Remaining => Ok(Rest::Remaining),
            Rest::Exhausted => self.clear_groups(transaction).await,
        }
    }

    async fn clear_tenants(&self, transaction: &O::Transaction) -> Result<Rest, Fault> {
        let (name, batch) = (&self.removal.name, self.removal.batch);
        let (book, ledger) = (Book::<_, Global>::of(transaction), Ledger(transaction));
        let tenants = ledger.tenancies(name, batch).await?;
        for tenant in &tenants.entries {
            tenant.id.map_or(Ok(()), |id| book.erase(id))?;
            book.forget_name(&tenant.name)?;
            book.touch()?;
        }
        match tenants.entries.last() {
            Some(last) => ledger.dismiss_through(name, &last.name),
            None => Ok(()),
        }?;
        let settled = tenants.entries.iter().filter_map(|tenant| tenant.id);
        let erased = settled.count() as i64;
        book.add_to_count(-erased)?;
        ledger.add_tenants(name, -erased)?;
        Ok(tenants.rest)
    }

    async fn clear_groups(&self, transaction: &O::Transaction) -> Result<Rest, Fault> {
        let (name, batch) = (&self.removal.name, self.removal.batch);
        let (book, ledger) = (Book::<_, Global>::of(transaction), Ledger(transaction));
        let groups = ledger.groups(name, batch).await?;
        for group in &groups.entries {
            book.forget_members(group)?;
            book.erase_group(group)?;
        }
        match groups.entries.last() {
            Some(last) => ledger.dismiss_groups_through(name, last),
            None => Ok(()),
        }?;
        Ok(groups.rest)
    }

    async fn forget(&self) -> Result<(), Fault> {
        let name = &self.removal.name;
        let host = self.office.host();
        let transaction = self.office.begin(Side::Management);
        persevere(
            &transaction,
            &[Privilege::SystemKeys],
            async |transaction| match registered(transaction).await? {
                Some(registration) if registration.kind != ClusterKind::Data => {
                    host.report(
                        Event::new(Severity::Warning, c"CannotRemoveNonDataCluster")
                            .detail(c"ClusterName", name)
                            .detail(c"MetaclusterRegistration", registration.description()),
                    );
                    Err(Fault::genuine(ErrorCode::INVALID_METACLUSTER_OPERATION))
                }
                Some(registration) if registration.name != *name => {
                    host.report(
                        Event::new(
                            Severity::Warning,
                            c"CannotRemoveDataClusterWithNameMismatch",
                        )
                        .detail(c"ExpectedName", printable(name))
                        .detail(c"MetaclusterRegistration", registration.description()),
                    );
                    Err(Fault::genuine(ErrorCode::METACLUSTER_MISMATCH))
                }
                Some(registration) => {
                    self.sever(transaction, None).await?;
                    self.bar(transaction, registration.id, Membership::Registered)?;
                    let candour = Candour::at(host, FORGETTING);
                    transaction.commit_with(candour).await
                }
                None => Ok(()),
            },
        )
        .await
    }
}
