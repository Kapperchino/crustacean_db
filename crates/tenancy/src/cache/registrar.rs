use std::{
    cell::{RefCell, RefMut},
    ffi::CStr,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::database::{Attempt, Dialect, Privilege, Row, Transaction};
use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_management::idempotency::Estimating;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
    priority::Priority,
};

use crate::{
    book::{Local, Realm},
    cache::roll::{Entrant, Novelty, Quota, Roll},
    entry::TenantEntry,
    stored::{integer, stored, text},
};

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct Rhythm {
    pub listing: i32,
    pub measuring: i32,
    pub allotting: i32,
    pub reporting: i32,
    pub most_tenants: i32,
}

pub trait Precinct: Host {
    type Transaction: Estimating;

    fn id(&self) -> [u64; 2];
    fn rhythm(&self) -> Rhythm;
    fn begin(&self, dialect: Dialect) -> Self::Transaction;
    fn begin_untraced(&self, dialect: Dialect) -> Self::Transaction {
        self.begin(dialect)
    }
    fn discard_unbound(&self, dialect: Dialect);
    fn begin_in(&self, tenant: i64) -> Self::Transaction;
    fn welcome(&self, prefix: &Bytes);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Visibility {
    Hidden,
    Shown,
}

struct Desk<D> {
    precinct: D,
    roll: RefCell<Roll>,
}

pub struct Registrar<D>(Rc<Desk<D>>);

impl<D> Clone for Registrar<D> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

fn kept_under(place: &[u8]) -> KeyRange {
    KeyRange::starting_with([Local::SPACE, place].concat().into())
}

fn quota(row: Row) -> Result<Quota, Fault> {
    let place = Local::SPACE.len() + QUOTAS.len();
    Ok(Quota {
        group: text(&row.key.slice(place..))?,
        bytes: integer(&row.value)?,
    })
}

const TENANTS: &[u8] = b"map/";
const QUOTAS: &[u8] = b"storageQuota/";
const NORMAL_END: &[u8] = b"\xff";

impl From<&TenantEntry> for Entrant {
    fn from(entry: &TenantEntry) -> Self {
        Self {
            id: entry.id,
            group: entry.group.clone(),
        }
    }
}

impl<D: Precinct> Registrar<D> {
    pub fn new(precinct: D, generation: u64) -> Self {
        Self(Rc::new(Desk {
            precinct,
            roll: RefCell::new(Roll::begun(generation)),
        }))
    }

    pub fn roll(&self) -> RefMut<'_, Roll> {
        self.0.roll.borrow_mut()
    }

    fn event(&self, severity: Severity, kind: &'static CStr) -> Event {
        Event::new(severity, kind).about(self.0.precinct.id())
    }

    fn announce(&self, kind: &'static CStr) {
        self.0.precinct.report(self.event(Severity::Info, kind));
    }

    async fn pause(&self, seconds: i32) -> Result<(), Fault> {
        let paused = self
            .0
            .precinct
            .pause(seconds.into(), Priority::DEFAULT_DELAY);
        paused.await
    }

    async fn listed(&self, transaction: &D::Transaction) -> Result<Vec<TenantEntry>, Fault> {
        transaction.claim(Privilege::ReadSystemKeys)?;
        transaction.claim(Privilege::ReadLockAware)?;
        let most = self.0.precinct.rhythm().most_tenants as usize;
        let rows = transaction.properties(&kept_under(TENANTS), most + 1);
        let rows = rows.await?.complete()?.into_iter();
        let entries: Vec<TenantEntry> = rows
            .map(|row| stored(&row.value))
            .collect::<Result<_, _>>()?;
        match entries.len() <= most {
            true => Ok(entries),
            false => Err(Fault::violated(
                "a cluster holds a bounded count of tenants",
            )),
        }
    }

    pub async fn build(self) -> Result<(), Fault> {
        let transaction = self.0.precinct.begin(Dialect::Native);
        self.announce(c"BuildingTenantCache");
        let gathered = async {
            for entry in self.listed(&transaction).await? {
                self.roll().enter(&Entrant::from(&entry))?;
                self.0.precinct.report(
                    self.event(Severity::Info, c"TenantFound")
                        .detail(c"TenantName", &entry.name)
                        .detail(c"TenantID", entry.id)
                        .detail(c"TenantPrefix", entry.prefix()),
                );
            }
            Ok(())
        };
        if let Err(fault) = Attempt::on(&transaction).settle(gathered).await {
            transaction.recover(fault).await?;
        }
        self.announce(c"BuiltTenantCache");
        Ok(())
    }

    pub async fn watch_tenants(self) -> Result<(), Fault> {
        self.0.precinct.discard_unbound(Dialect::Native);
        self.announce(c"StartingTenantCacheMonitor");
        let transaction = self.0.precinct.begin_untraced(Dialect::Native);
        let mut listed_at = self.0.precinct.now();
        loop {
            let refreshed = self.refresh(&transaction, &mut listed_at);
            if let Err(fault) = Attempt::on(&transaction).settle(refreshed).await {
                let kind = c"TenantCacheGetTenantListError";
                let event = self.event(Severity::Info, kind).once_per_second();
                self.0.precinct.report(event.because(fault));
                transaction.recover(fault).await?;
            }
        }
    }

    async fn refresh(
        &self,
        transaction: &D::Transaction,
        listed_at: &mut f64,
    ) -> Result<(), Fault> {
        let precinct = &self.0.precinct;
        if precinct.now() - *listed_at > f64::from(2 * precinct.rhythm().listing) {
            precinct.report(self.event(Severity::Warning, c"TenantListRefreshDelay"));
        }
        let entries = self.listed(transaction).await?;
        self.roll().start_sweep();
        let mut changes = 0;
        for entry in &entries {
            let met = self.roll().meet(&Entrant::from(entry))?;
            if met == Novelty::New {
                changes += 1;
                precinct.welcome(&entry.prefix());
            }
        }
        changes += self.roll().finish_sweep();
        if changes > 0 {
            let event = self.event(Severity::Info, c"TenantCache");
            precinct.report(event.detail(c"List", self.roll().description()));
        }
        *listed_at = precinct.now();
        transaction.reset()?;
        self.pause(precinct.rhythm().listing).await
    }

    pub async fn watch_usage(self) -> Result<(), Fault> {
        let precinct = &self.0.precinct;
        precinct.discard_unbound(Dialect::ReadsItsWrites);
        self.announce(c"StartingTenantCacheStorageUsageMonitor");
        let pause = precinct.rhythm().measuring;
        let mut shown_at = 0.0;
        loop {
            let started_at = precinct.now();
            let visibility = match started_at - shown_at > f64::from(precinct.rhythm().reporting) {
                true => Visibility::Shown,
                false => Visibility::Hidden,
            };
            if visibility == Visibility::Shown {
                shown_at = started_at;
            }
            let groups = self.roll().groups();
            for group in &groups {
                self.measure(group, visibility).await?;
            }
            if precinct.now() - started_at > f64::from(2 * pause) {
                let kind = c"TenantCacheGetStorageUsageRefreshSlow";
                precinct.report(self.event(Severity::Warning, kind));
            }
            self.pause(pause).await?;
        }
    }

    async fn measure(&self, group: &Bytes, visibility: Visibility) -> Result<(), Fault> {
        let tenants = self.roll().tenants_of(group);
        let mut usage = 0;
        for tenant in tenants {
            usage += self.size(group, tenant).await?;
        }
        let quota = {
            let mut roll = self.roll();
            let allowance = roll.allowance(group);
            allowance.usage = usage;
            allowance.quota
        };
        if visibility == Visibility::Shown {
            self.0.precinct.report(
                self.event(Severity::Info, c"StorageUsageUpdated")
                    .detail(c"TenantGroup", group)
                    .detail(c"Quota", quota)
                    .detail(c"Usage", usage),
            );
        }
        Ok(())
    }

    async fn size(&self, group: &Bytes, tenant: i64) -> Result<i64, Fault> {
        let precinct = &self.0.precinct;
        let transaction = precinct.begin_in(tenant);
        let everything = KeyRange::until_key(Bytes::from_static(NORMAL_END));
        let attempt = || {
            let estimated = transaction.estimated_bytes(&everything);
            Attempt::on(&transaction).settle(estimated)
        };
        let is_lasting = |fault: &&Fault| fault.code != ErrorCode::TENANT_NOT_FOUND;
        let mut latest = attempt().await;
        while let Some(fault) = latest.as_ref().err().filter(is_lasting).copied() {
            let event = self.event(Severity::Info, c"TenantCacheGetStorageUsageError");
            precinct.report(event.because(fault));
            transaction.recover(fault).await?;
            latest = attempt().await;
        }
        latest.or_else(|_| {
            self.roll().forget(group, tenant);
            Ok(0)
        })
    }

    pub async fn watch_quotas(self) -> Result<(), Fault> {
        self.announce(c"StartingTenantCacheStorageQuotaMonitor");
        let transaction = self.0.precinct.begin(Dialect::ReadsItsWrites);
        loop {
            let allotted = self.allot(&transaction);
            if let Err(fault) = Attempt::on(&transaction).settle(allotted).await {
                let kind = c"TenantCacheGetStorageQuotaError";
                let event = self.event(Severity::Info, kind);
                self.0.precinct.report(event.because(fault));
                transaction.recover(fault).await?;
            }
        }
    }

    async fn allot(&self, transaction: &D::Transaction) -> Result<(), Fault> {
        transaction.claim(Privilege::ReadSystemKeys)?;
        let rhythm = self.0.precinct.rhythm();
        let rows = transaction.properties(&kept_under(QUOTAS), rhythm.most_tenants as usize);
        let rows = rows.await?.every().into_iter();
        let quotas = rows.map(quota).collect::<Result<_, _>>()?;
        self.roll().allot(quotas);
        transaction.reset()?;
        self.pause(self.0.precinct.rhythm().allotting).await
    }
}
