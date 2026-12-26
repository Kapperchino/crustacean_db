use std::cell::{Cell, RefCell};

use bytes::Bytes;
use crustacean_backup::database::{Privilege, Transaction, persevere};
use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_runtime::{
    event::Event,
    eventual::Eventual,
    fault::Fault,
    host::Host,
    last_first::{LastFirst, every},
    priority::Priority,
};
use crustacean_tenancy::{
    book::{Book, Handle, Local},
    creation::{Limits, create, first_id, id_after, id_prefix},
    entry::RESERVED,
    registration::ClusterKind,
};
use futures::{
    FutureExt,
    future::{Either, select, select_ok, try_join},
};

use crate::{
    cluster::ClusterState,
    context::{Context, Welcome},
    groups::{CapacityRule, Quarters, enroll, withdraw},
    ledger::{Ledger, Occupant},
    office::{Neighbor, Territory},
    search::cluster,
    tenant::{AssignedTenant, Global, TenantState},
};

const AVAILABILITY: &[u8] = b"\xff/metacluster/availability_check";
const UNNUMBERED: i64 = -1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Placement {
    Requested,
    Automatic,
}

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct Terms {
    pub limits: Limits,
    pub candidates: i32,
    pub first_choice_delay: f64,
    pub availability_timeout: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Precedent {
    Absent,
    Adopted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Progress {
    Pending,
    Finished,
}

struct Assignment {
    cluster: Bytes,
    quarters: Quarters,
}

pub struct Creating<O: Territory> {
    context: Context<O>,
    entry: RefCell<AssignedTenant>,
    replaced: Cell<Option<i64>>,
    placement: Placement,
    terms: Terms,
}

async fn answering<N: Neighbor>(neighbor: N) -> Result<(), Fault> {
    let transaction = neighbor.begin();
    let marker = KeyRange::single(Bytes::from_static(AVAILABILITY));
    persevere(
        &transaction,
        &[Privilege::SystemKeys],
        async |transaction| {
            transaction.guard_writes(&marker)?;
            transaction.commit().await
        },
    )
    .await
}

impl<O: Territory> Creating<O> {
    pub fn new(office: O, entry: AssignedTenant, placement: Placement, terms: Terms) -> Self {
        Self {
            context: Context::from(office),
            entry: RefCell::new(entry),
            replaced: Cell::new(None),
            placement,
            terms,
        }
    }

    pub async fn run(self) -> Result<(), Fault> {
        (!self.entry.borrow().name.starts_with(RESERVED))
            .then_some(())
            .ok_or(Fault::genuine(ErrorCode::INVALID_TENANT_NAME))?;
        let mut progress = Progress::Pending;
        while progress == Progress::Pending {
            progress = self.attempt().await?;
        }
        Ok(())
    }

    async fn attempt(&self) -> Result<Progress, Fault> {
        self.context
            .manage(async |transaction| self.place(transaction).await)
            .await?;
        self.replaced.set(None);
        match self.settle().await {
            Ok(()) => Ok(Progress::Finished),
            Err(fault) if fault.code == ErrorCode::TENANT_CREATION_PERMANENTLY_FAILED => {
                self.replaced.set(Some(self.entry.borrow().id));
                self.context.leave()?;
                Ok(Progress::Pending)
            }
            Err(fault) => Err(fault),
        }
    }

    async fn settle(&self) -> Result<(), Fault> {
        self.context
            .reach(Welcome::STRICT, async |transaction| {
                self.store(transaction).await
            })
            .await?;
        self.context
            .manage(async |transaction| self.open(transaction).await)
            .await
    }

    async fn place(&self, transaction: &O::Transaction) -> Result<(), Fault> {
        match self.precedent(transaction).await? {
            Precedent::Adopted => Ok(()),
            Precedent::Absent => {
                let assignment = self.assign(transaction).await?;
                self.register(transaction, assignment).await
            }
        }
    }

    async fn precedent(&self, transaction: &O::Transaction) -> Result<Precedent, Fault> {
        let book = Book::<_, Global>::of(transaction);
        let wanted = self.entry.borrow().clone();
        let existing = book.perhaps(Handle::Name(wanted.name.clone())).await?;
        match (existing, self.replaced.get()) {
            (Some(existing), _)
                if !existing.is_configured_like(&wanted)
                    || existing.state != TenantState::Registering =>
            {
                Err(Fault::genuine(ErrorCode::TENANT_ALREADY_EXISTS))
            }
            (Some(existing), Some(replaced)) if replaced == existing.id => {
                self.replace(transaction, &existing).await?;
                Ok(Precedent::Absent)
            }
            (Some(existing), _) => {
                self.agreed(
                    &existing.cluster,
                    Event::info(c"MetaclusterCreateTenantClusterMismatch")
                        .detail(c"Preferred", &wanted.cluster)
                        .detail(c"Actual", &existing.cluster),
                )?;
                self.entry.replace(existing.clone());
                self.context.choose(transaction, existing.cluster).await?;
                Ok(Precedent::Adopted)
            }
            (None, Some(_)) => Err(Fault::genuine(ErrorCode::TENANT_REMOVED)),
            (None, None) => Ok(Precedent::Absent),
        }
    }

    fn agreed(&self, actual: &Bytes, mismatch: Event) -> Result<(), Fault> {
        match self.placement {
            Placement::Requested if *actual != self.entry.borrow().cluster => {
                self.context.host().report(mismatch);
                Err(Fault::genuine(ErrorCode::INVALID_TENANT_CONFIGURATION))
            }
            Placement::Requested | Placement::Automatic => Ok(()),
        }
    }

    async fn replace(
        &self,
        transaction: &O::Transaction,
        existing: &AssignedTenant,
    ) -> Result<(), Fault> {
        let (book, ledger) = (Book::<_, Global>::of(transaction), Ledger(transaction));
        book.erase(existing.id)?;
        book.add_to_count(-1)?;
        ledger.add_tenants(&existing.cluster, -1)?;
        let occupant = Occupant::Settled {
            name: &existing.name,
            id: existing.id,
        };
        ledger.dismiss(&existing.cluster, occupant)?;
        let previous = cluster(transaction.clone(), existing.cluster.clone()).await?;
        withdraw(transaction, existing, previous).await.map(drop)
    }

    async fn assign(&self, transaction: &O::Transaction) -> Result<Assignment, Fault> {
        let wanted = self.entry.borrow().clone();
        let group = match &wanted.group {
            Some(group) => Book::<_, Global>::of(transaction).group(group).await?,
            None => None,
        };
        match group {
            Some(group) => {
                self.agreed(
                    &group.cluster,
                    Event::info(c"MetaclusterCreateTenantGroupClusterMismatch")
                        .detail(c"TenantGroupCluster", &group.cluster)
                        .detail(c"SpecifiedCluster", &wanted.cluster),
                )?;
                Ok(Assignment {
                    cluster: group.cluster,
                    quarters: Quarters::Shared,
                })
            }
            None => {
                let candidates = self.candidates(transaction, wanted.cluster).await?;
                Ok(Assignment {
                    cluster: self.elect(transaction, candidates).await?,
                    quarters: Quarters::Fresh,
                })
            }
        }
    }

    async fn candidates(
        &self,
        transaction: &O::Transaction,
        requested: Bytes,
    ) -> Result<Vec<Bytes>, Fault> {
        match self.placement {
            Placement::Requested => {
                let found = cluster(transaction.clone(), requested.clone()).await?;
                found
                    .entry
                    .has_capacity()
                    .then(|| vec![requested])
                    .ok_or(Fault::genuine(ErrorCode::CLUSTER_NO_CAPACITY))
            }
            Placement::Automatic => {
                let candidates = Ledger(transaction)
                    .fullest_with_capacity(self.terms.candidates)
                    .await?;
                (!candidates.is_empty())
                    .then_some(candidates)
                    .ok_or(Fault::genuine(ErrorCode::METACLUSTER_NO_CAPACITY))
            }
        }
    }

    async fn elect(
        &self,
        transaction: &O::Transaction,
        candidates: Vec<Bytes>,
    ) -> Result<Bytes, Fault> {
        let visits = candidates
            .iter()
            .map(|name| self.context.visit(transaction, name.clone()));
        let neighbors: LastFirst<_> = every(visits).await?.into_iter().collect();
        let answers: LastFirst<_> = neighbors
            .iter()
            .map(|neighbor| Eventual::launch(answering(neighbor.clone())))
            .collect();
        self.first_answer(&answers).await?;
        let elected = answers
            .iter()
            .zip(candidates)
            .find_map(|(answer, name)| Some((*answer.outcome()?, name)));
        let (answer, name) = elected.ok_or(Fault::INTERNAL)?;
        answer.map(|()| name)
    }

    async fn first_answer(&self, answers: &[Eventual<()>]) -> Result<(), Fault> {
        let pause = |seconds| self.context.host().pause(seconds, Priority::DEFAULT_DELAY);
        let waiting = |answer: &Eventual<()>| {
            let answer = answer.clone();
            async move { answer.await }.boxed_local()
        };
        let favourite = answers.first().map(waiting).ok_or(Fault::INTERNAL)?;
        let others = try_join(
            pause(self.terms.first_choice_delay),
            select_ok(answers.iter().map(waiting)),
        );
        let election = select(favourite, others);
        let timeout = pause(self.terms.availability_timeout);
        match select(election, timeout).await {
            Either::Left((Either::Left((favourite, _)), _)) => favourite,
            Either::Left((Either::Right((others, _)), _)) => others.map(drop),
            Either::Right(_) => Err(Fault::genuine(ErrorCode::TRANSACTION_TOO_OLD)),
        }
    }

    async fn register(
        &self,
        transaction: &O::Transaction,
        Assignment { cluster, quarters }: Assignment,
    ) -> Result<(), Fault> {
        self.entry.borrow_mut().cluster = cluster.clone();
        let chosen = {
            let (context, transaction) = (self.context.clone(), transaction.clone());
            let cluster = cluster.clone();
            Eventual::launch(async move { context.choose(&transaction, cluster).await })
        };
        let (book, ledger) = (Book::<_, Global>::of(transaction), Ledger(transaction));
        let last = match book.last_id().await? {
            Some(last) => last,
            None => id_prefix(transaction)
                .await?
                .map(first_id)
                .ok_or_else(|| Fault::violated("a management cluster has an id prefix"))?,
        };
        let id = id_after(self.context.host(), last, 1)?;
        book.write_last_id(id)?;
        let entry = AssignedTenant {
            id,
            state: TenantState::Registering,
            ..self.entry.borrow().clone()
        };
        self.entry.replace(entry.clone());
        book.write(&entry)?;
        book.name(&entry.name, id)?;
        book.touch()?;
        book.add_to_count(1)?;
        ledger.add_tenants(&cluster, 1)?;
        (ledger.tenants_of(&cluster).await? <= self.terms.limits.tenants)
            .then_some(())
            .ok_or(Fault::genuine(ErrorCode::CLUSTER_NO_CAPACITY))?;
        let name = &entry.name[..];
        ledger.admit(&cluster, Occupant::Settled { name, id })?;
        chosen.await?;
        let home = self.context.cluster()?;
        match ClusterState::of_number(home.entry.state)? {
            ClusterState::Ready => Ok(()),
            ClusterState::Removing => Err(Fault::genuine(ErrorCode::CLUSTER_REMOVED)),
            ClusterState::Restoring => Err(Fault::genuine(ErrorCode::CLUSTER_RESTORING)),
            ClusterState::Registering => Err(Fault::violated("a chosen data cluster is ready")),
        }?;
        let home = enroll(transaction, &entry, home, quarters, CapacityRule::Binding)?;
        self.context.revise(home)
    }

    async fn store(&self, transaction: &O::Transaction) -> Result<(), Fault> {
        let entry = self.entry.borrow().local();
        let book = Book::<_, Local>::of(transaction);
        let last = book.last_id();
        let id = entry.id;
        let limits = self.terms.limits;
        let creation = create(transaction.clone(), entry, ClusterKind::Data, limits).await?;
        match last.await?.unwrap_or(UNNUMBERED) < id {
            true => book.write_last_id(id),
            false => Ok(()),
        }?;
        let stored = creation.entry().map(drop);
        stored.ok_or(Fault::genuine(ErrorCode::TENANT_REMOVED))
    }

    async fn open(&self, transaction: &O::Transaction) -> Result<(), Fault> {
        let book = Book::<_, Global>::of(transaction);
        let id = self.entry.borrow().id;
        let entry = book
            .perhaps(Handle::Id(id))
            .await?
            .ok_or(Fault::genuine(ErrorCode::TENANT_REMOVED))?;
        match entry.state {
            TenantState::Registering => {
                book.write(&entry.in_state(TenantState::Ready))?;
                book.touch()
            }
            _ => Ok(()),
        }
    }
}
