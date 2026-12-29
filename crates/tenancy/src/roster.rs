use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    ffi::CStr,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::database::{Attempt, Database, Dialect, Privilege, Transaction, persevere};
use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::Host,
};
use futures::try_join;

use crate::{
    entry::TenantEntry,
    stored::{integer, stored},
};

const TENANTS: &[u8] = b"\xff/tenant/map/";
const LAST_ID: &[u8] = b"\xff/tenant/lastId";
const LAST_CHANGE: &[u8] = b"\xff/tenant/lastModification";
const READER: &[Privilege] = &[Privilege::ReadSystemKeys, Privilege::ReadLockAware];
const URGENT_READER: &[Privilege] = &[
    Privilege::ReadSystemKeys,
    Privilege::ReadLockAware,
    Privilege::FirstInLine,
];
const WATCHER: &[Privilege] = &[
    Privilege::SystemKeys,
    Privilege::LockAware,
    Privilege::FirstInLine,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Disabled,
    Enabled,
}

pub trait Census: Host {
    type Database: Database;

    fn database(&self) -> &Self::Database;
    fn mode(&self) -> Mode;
    fn most_tenants(&self) -> usize;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i64)]
enum Reason {
    Opening = 1,
    Missing = 3,
    Change = 5,
}

#[derive(Default)]
struct Register {
    by_id: BTreeMap<i64, TenantEntry>,
    ids: BTreeMap<Bytes, i64>,
}

struct Replaced {
    name: Option<Bytes>,
    id: Option<i64>,
}

impl Register {
    fn put(&mut self, entry: &TenantEntry) -> Replaced {
        let id = self.ids.get(&entry.name).copied();
        let name = self.by_id.get(&entry.id).map(|known| known.name.clone());
        id.iter().for_each(|id| {
            self.by_id.remove(id);
        });
        name.iter().for_each(|name| {
            self.ids.remove(name);
        });
        self.by_id.insert(entry.id, entry.clone());
        self.ids.insert(entry.name.clone(), entry.id);
        Replaced { name, id }
    }
}

struct Record<C: Census> {
    census: C,
    register: RefCell<Register>,
    last_id: Cell<Option<i64>>,
}

type Work<C> = <<C as Census>::Database as Database>::Transaction;

fn phase(kind: &'static CStr, reason: Reason) -> Event {
    Event::new(Severity::Debug, kind).detail(c"Reason", reason as i64)
}

impl<C: Census> Record<C> {
    fn begin(&self) -> Work<C> {
        self.census.database().begin(Dialect::ReadsItsWrites)
    }

    fn put(&self, entry: &TenantEntry) {
        let replaced = self.register.borrow_mut().put(entry);
        self.census.report(
            Event::info(c"TenantEntryCachePut")
                .detail(c"TenantName", &entry.name)
                .detail(c"TenantNameExisting", replaced.name)
                .detail(c"TenantID", entry.id)
                .detail(c"TenantIDExisting", replaced.id)
                .detail(c"TenantPrefix", entry.prefix()),
        );
    }

    fn lament(&self, kind: &'static CStr, fault: Fault) {
        if fault != Fault::CANCELLED {
            let event = Event::info(kind).because(fault);
            self.census.report(event.once_per_second());
        }
    }

    async fn listed(&self, transaction: &Work<C>) -> Result<Vec<TenantEntry>, Fault> {
        let most = self.census.most_tenants();
        let everything = KeyRange::starting_with(Bytes::from_static(TENANTS));
        let rows = transaction.properties(&everything, most + 1).await?;
        let entries = rows
            .complete()?
            .iter()
            .map(|row| stored(&row.value))
            .collect::<Result<Vec<TenantEntry>, Fault>>()?;
        match entries.len() <= most {
            true => Ok(()),
            false => Err(Fault::violated(
                "a cluster holds a bounded count of tenants",
            )),
        }?;
        self.census.report(
            Event::new(Severity::Debug, c"TenantEntryCacheGetTenantList")
                .unnamed()
                .detail(c"Count", entries.len()),
        );
        Ok(entries)
    }

    async fn refresh(self: Rc<Self>, reason: Reason) -> Result<(), Fault> {
        self.census
            .report(phase(c"TenantEntryCacheRefreshStart", reason));
        let transaction = self.begin();
        persevere(&transaction, READER, async |transaction| {
            let listed = self.listed(transaction).await;
            let entries =
                listed.inspect_err(|fault| self.lament(c"TenantEntryCacheRefreshError", *fault))?;
            drop(self.register.take());
            entries.iter().for_each(|entry| self.put(entry));
            Ok(())
        })
        .await?;
        self.census
            .report(phase(c"TenantEntryCacheRefreshEnd", reason));
        Ok(())
    }

    async fn learn_last_id(self: Rc<Self>) -> Result<(), Fault> {
        let last = persevere(&self.begin(), URGENT_READER, async |transaction| {
            transaction.property(LAST_ID).await
        })
        .await?;
        let last = last.map(|last| integer(&last)).transpose()?;
        self.last_id.set(last);
        Ok(())
    }

    async fn await_change(
        &self,
        transaction: &Work<C>,
        key: &'static [u8],
        armed: impl FnOnce(),
    ) -> Result<(), Fault> {
        WATCHER
            .iter()
            .try_for_each(|privilege| transaction.claim(*privilege))?;
        let changed = Eventual::launch(transaction.watch(key));
        transaction.commit().await?;
        armed();
        changed.await
    }

    async fn follow_ids(self: Rc<Self>) -> Result<(), Fault> {
        self.census.report(Event::new(
            Severity::Debug,
            c"TenantEntryCacheLastTenantIdWatchStart",
        ));
        let transaction = self.begin();
        let mut following = Ok(());
        while following.is_ok() {
            let changed = async {
                self.await_change(&transaction, LAST_ID, || ()).await?;
                self.clone().learn_last_id().await?;
                transaction.reset()
            };
            following = match Attempt::on(&transaction).settle(changed).await {
                Ok(()) => Ok(()),
                Err(fault) => {
                    self.lament(c"TenantEntryCacheLastTenantIdWatchError", fault);
                    self.clone().learn_last_id().await?;
                    transaction.recover(fault).await
                }
            };
        }
        following
    }

    async fn follow_changes(self: Rc<Self>) -> Result<(), Fault> {
        let reason = Reason::Change;
        self.census
            .report(phase(c"TenantEntryCacheRefreshUsingWatchStart", reason));
        let transaction = self.begin();
        let mut following = Ok(());
        while following.is_ok() {
            let armed = || {
                let kind = c"TenantEntryCacheRefreshWatchSet";
                self.census.report(Event::new(Severity::Debug, kind));
            };
            let changed = async {
                self.await_change(&transaction, LAST_CHANGE, armed).await?;
                self.census
                    .report(phase(c"TenantEntryCacheRefreshUsingWatchTriggered", reason));
                self.clone().refresh(reason).await?;
                transaction.reset()
            };
            following = match Attempt::on(&transaction).settle(changed).await {
                Ok(()) => Ok(()),
                Err(fault) => {
                    self.lament(c"TenantEntryCacheRefreshUsingWatchError", fault);
                    transaction.recover(fault).await?;
                    self.clone().refresh(reason).await
                }
            };
        }
        following
    }

    async fn refresh_one(&self, id: i64) -> Result<(), Fault> {
        let reason = Reason::Missing;
        self.census
            .report(phase(c"TenantEntryCacheIDRefreshStart", reason));
        let key = [TENANTS, &id.to_be_bytes()].concat();
        let entry = persevere(&self.begin(), READER, async |transaction| {
            let entry = transaction.property(&key).await?;
            entry.map(|entry| stored(&entry)).transpose()
        })
        .await?;
        entry.iter().for_each(|entry| self.put(entry));
        self.census
            .report(phase(c"TenantEntryCacheIDRefreshEnd", reason));
        Ok(())
    }

    fn lookup(&self, id: i64) -> Option<TenantEntry> {
        self.register.borrow().by_id.get(&id).cloned()
    }

    fn may_exist(&self) -> bool {
        self.census.mode() == Mode::Enabled || self.last_id.get().is_some_and(|last| last >= 0)
    }
}

pub struct Roster<C: Census> {
    record: Rc<Record<C>>,
    _followers: Rc<[Eventual<()>; 2]>,
}

impl<C: Census> Clone for Roster<C> {
    fn clone(&self) -> Self {
        Self {
            record: self.record.clone(),
            _followers: self._followers.clone(),
        }
    }
}

impl<C: Census> Roster<C> {
    pub async fn open(census: C) -> Result<Self, Fault> {
        census.report(Event::info(c"TenantEntryCacheCreatedDefaultFunc"));
        let record = Rc::new(Record {
            census,
            register: RefCell::default(),
            last_id: Cell::new(None),
        });
        record.census.report(Event::info(c"TenantEntryCacheInit"));
        let filled = Eventual::launch(record.clone().refresh(Reason::Opening));
        let roster = Self {
            _followers: Rc::new([
                Eventual::launch(record.clone().follow_ids()),
                Eventual::launch(record.clone().follow_changes()),
            ]),
            record: record.clone(),
        };
        let learnt = Eventual::launch(record.learn_last_id());
        try_join!(filled.into_future(), learnt.into_future())?;
        Ok(roster)
    }

    pub async fn find(&self, id: i64) -> Result<Option<TenantEntry>, Fault> {
        let record = &self.record;
        match (record.lookup(id), record.may_exist()) {
            (Some(known), _) => Ok(Some(known)),
            (None, false) => Ok(None),
            (None, true) => {
                record.census.report(
                    Event::info(c"TenantEntryCacheGetByIdRefresh")
                        .unnamed()
                        .detail(c"TenantId", id),
                );
                record.refresh_one(id).await?;
                Ok(record.lookup(id))
            }
        }
    }
}
