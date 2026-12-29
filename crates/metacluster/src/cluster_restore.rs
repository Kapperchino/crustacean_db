use std::{
    cell::RefCell,
    collections::{HashMap, HashSet},
    ffi::CStr,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::database::Transaction;
use crustacean_core::{
    chained::{ChainedMap, ChainedSet},
    error::ErrorCode,
    key::KeyRange,
    tuple,
};
use crustacean_runtime::{
    event::Event,
    eventual::Eventual,
    fault::Fault,
    host::{Host, Hosted},
};
use crustacean_tenancy::{
    book::{Book, Local},
    creation::Limits,
    deed::Deed,
    entry::TenantEntry,
};
use crustacean_wire::uid::Uid;

use crate::{
    cluster::{ClusterEntry, ClusterState},
    cluster_realignment::realign,
    cluster_repopulation::repopulate,
    context::{Context, Welcome},
    ledger::Ledger,
    metadata::active_restore_id,
    office::{Standing, Territory},
    tenant::{AssignedTenant, Global},
};

const CONFLICT: Fault = Fault::genuine(ErrorCode::CONFLICTING_RESTORE);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Authority {
    DataCluster,
    ManagementCluster,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Effect {
    Applied,
    Rehearsed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Joining {
    Matching,
    Forced,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum PrefixReuse {
    Refused,
    Forced,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Claim {
    Gone,
    Released,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Restoration {
    pub name: Bytes,
    pub connection: Bytes,
    pub authority: Authority,
    pub effect: Effect,
    pub joining: Joining,
    pub reuse: PrefixReuse,
    pub batch: usize,
    pub limits: Limits,
}

impl Restoration {
    pub fn rows(&self) -> usize {
        self.limits.tenants as usize
    }
}

#[derive(Default)]
pub struct Roll {
    pub tenants: HashMap<i64, AssignedTenant>,
    pub own: ChainedSet<i64>,
}

impl Roll {
    fn note(&mut self, tenant: AssignedTenant, cluster: &Bytes) {
        if tenant.cluster == *cluster && !self.own.contains(&tenant.id) {
            self.own.insert(tenant.id, ());
        }
        self.tenants.entry(tenant.id).or_insert(tenant);
    }
}

#[derive(Default)]
pub struct Residents {
    pub tenants: ChainedMap<i64, TenantEntry>,
    pub names: HashSet<Bytes>,
}

impl Residents {
    fn note(&mut self, tenant: TenantEntry) {
        self.names.insert(tenant.name.clone());
        if !self.tenants.contains(&tenant.id) {
            self.tenants.insert(tenant.id, tenant);
        }
    }
}

pub struct Restoring<O: Territory> {
    pub office: O,
    pub context: Context<O>,
    pub plan: Rc<Restoration>,
    id: Uid,
    tell: Rc<dyn Fn(&str)>,
}

impl<O: Territory> Clone for Restoring<O> {
    fn clone(&self) -> Self {
        Self {
            office: self.office.clone(),
            context: self.context.clone(),
            plan: self.plan.clone(),
            id: self.id,
            tell: self.tell.clone(),
        }
    }
}

impl<O: Territory> Hosted for Restoring<O> {
    type Host = O::Host;

    fn host(&self) -> &O::Host {
        self.office.host()
    }
}

async fn guarded<T: Clone>(work: Eventual<T>, guard: Eventual<()>) -> Result<T, Fault> {
    guard.await?;
    work.await
}

impl<O: Territory> Restoring<O> {
    pub fn new(office: O, plan: Restoration, tell: impl Fn(&str) + 'static) -> Self {
        office.keep(&Standing {
            tolerated: vec![ClusterState::Restoring],
            ..Standing::default()
        });
        Self {
            context: Context::from(office.clone()),
            id: office.unique_id(),
            office,
            plan: Rc::new(plan),
            tell: Rc::new(tell),
        }
    }

    pub async fn run(self) -> Result<(), Fault> {
        match self.plan.authority {
            Authority::ManagementCluster => realign(self).await,
            Authority::DataCluster => repopulate(self).await,
        }
    }

    pub fn tell(&self, message: &str) {
        (self.tell)(message);
    }

    async fn confirm(self, transaction: O::Transaction) -> Result<(), Fault> {
        match self.plan.effect {
            Effect::Applied => {
                let key = active_restore_id(&self.plan.name);
                let active = transaction.property(&key).await?;
                (active == Some(self.mark())).then_some(()).ok_or(CONFLICT)
            }
            Effect::Rehearsed => Ok(()),
        }
    }

    fn mark(&self) -> Bytes {
        tuple::bytes(&self.id.to_bytes())
    }

    pub async fn manage<T: Clone + 'static, W>(
        &self,
        work: impl Fn(O::Transaction) -> W,
    ) -> Result<T, Fault>
    where
        W: Future<Output = Result<T, Fault>> + 'static,
    {
        self.context
            .manage(async |transaction| {
                let work = Eventual::launch(work(transaction.clone()));
                let guard = Eventual::launch(self.clone().confirm(transaction.clone()));
                guarded(work, guard).await
            })
            .await
    }

    pub async fn reach<T: Clone + 'static, W>(
        &self,
        welcome: Welcome,
        work: impl Fn(O::Transaction) -> W,
    ) -> Result<T, Fault>
    where
        W: Future<Output = Result<T, Fault>> + 'static,
    {
        self.context
            .reach(welcome, async |transaction| {
                let work = Eventual::launch(work(transaction.clone()));
                let guard = Eventual::launch(self.clone().confirm(transaction.clone()));
                guarded(work, guard).await
            })
            .await
    }

    pub fn claim(&self, transaction: &O::Transaction) -> Result<(), Fault> {
        let key = active_restore_id(&self.plan.name);
        transaction.guard_reads(&KeyRange::single(key.clone()))?;
        transaction.set(&key, &self.mark())
    }

    pub async fn release(&self, transaction: &O::Transaction) -> Result<Claim, Fault> {
        let key = active_restore_id(&self.plan.name);
        match transaction.property(&key).await? {
            None => Ok(Claim::Gone),
            Some(active) if active == self.mark() => {
                transaction.guard_reads(&KeyRange::single(key.clone()))?;
                transaction.erase(&key)?;
                Ok(Claim::Released)
            }
            Some(_) => Err(CONFLICT),
        }
    }

    pub async fn roll(&self) -> Result<Roll, Fault> {
        let roll = Rc::new(RefCell::new(Roll::default()));
        let mut next = Some(0);
        while let Some(first) = next {
            next = self
                .manage(|transaction| {
                    let (roll, plan) = (roll.clone(), self.plan.clone());
                    async move {
                        let book = Book::<_, Global>::of(&transaction);
                        let stretch = book.stretch(first, plan.rows()).await?;
                        let mut roll = roll.borrow_mut();
                        for tenant in stretch.tenants {
                            roll.note(tenant, &plan.name);
                        }
                        Ok(stretch.next)
                    }
                })
                .await?;
        }
        Ok(roll.take())
    }

    pub async fn residents(&self, welcome: Welcome) -> Result<Residents, Fault> {
        let residents = Rc::new(RefCell::new(Residents::default()));
        self.reach(welcome, |transaction| {
            let (residents, rows) = (residents.clone(), self.plan.rows());
            async move {
                let tenants = Book::<_, Local>::of(&transaction).entries(rows).await?;
                let mut residents = residents.borrow_mut();
                tenants
                    .into_iter()
                    .for_each(|tenant| residents.note(tenant));
                Ok(())
            }
        })
        .await?;
        Ok(residents.take())
    }

    pub async fn conclude(
        &self,
        event: &'static CStr,
        farewell: impl AsyncFn(&O::Transaction) -> Result<(), Fault>,
    ) -> Result<(), Fault> {
        self.context.reach(Welcome::STRICT, farewell).await?;
        self.context
            .manage(async |transaction| self.open(transaction).await)
            .await?;
        self.report(Event::info(event).detail(c"Name", &self.plan.name));
        Ok(())
    }

    async fn open(&self, transaction: &O::Transaction) -> Result<(), Fault> {
        let entry = self.context.cluster()?.entry;
        match ClusterState::of_number(entry.state)? {
            ClusterState::Restoring => {
                let ready = ClusterEntry {
                    state: ClusterState::Ready as i32,
                    ..entry.clone()
                };
                let ledger = Ledger(transaction);
                ledger.revise(&self.plan.name, &entry, &ready)?;
                ledger.offer(&self.plan.name, &ready)?;
                self.release(transaction).await.map(drop)
            }
            _ => Ok(()),
        }
    }
}
