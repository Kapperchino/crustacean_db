use std::cell::{Cell, RefCell};

use crustacean_backup::database::{Privilege, persevere};
use crustacean_core::{error::ErrorCode, key::KeyRange, tuple};
use crustacean_runtime::{
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
};

use crate::{
    book::{Book, Handle, Local},
    deed::{Candour, Deed},
    entry::{GroupEntry, Newcomer, Tenant, TenantEntry},
    kind::confirm_kind,
    registration::ClusterKind,
    stored::integer,
};

const NUMBERING: Site = Site {
    component: "TenantManagement",
    number: 1,
};
const CREATING: Site = Site {
    component: "TenantManagement",
    number: 2,
};
const LONGEST_LEAP: i64 = 1_000_000_000;
const ID_PREFIX: &[u8] = b"\xff/tenant/idPrefix";
const PREFIX_SHIFT: u32 = 48;
const LAST_WITHIN_PREFIX: i64 = (1 << PREFIX_SHIFT) - 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Limits {
    pub tenants: i64,
    pub tombstone_versions: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Creation {
    Created(TenantEntry),
    Existing(TenantEntry),
    Buried,
}

impl Creation {
    pub fn entry(self) -> Option<TenantEntry> {
        match self {
            Self::Created(entry) | Self::Existing(entry) => Some(entry),
            Self::Buried => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Burial {
    Found,
    Missing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Numbering {
    Fresh,
    Given(i64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Scrutiny {
    Due,
    Settled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IdPrefix(i64);

impl IdPrefix {
    const LARGEST: i64 = i16::MAX as i64;

    pub fn new(prefix: i64) -> Result<Self, Fault> {
        (0..=Self::LARGEST)
            .contains(&prefix)
            .then_some(Self(prefix))
            .ok_or_else(|| Fault::violated("a tenant id prefix has fifteen bits"))
    }

    pub fn of_id(id: i64) -> Self {
        Self(id >> PREFIX_SHIFT)
    }

    pub fn number(self) -> i64 {
        self.0
    }

    pub fn write<X: Deed>(self, transaction: &X) -> Result<(), Fault> {
        transaction.set(ID_PREFIX, &tuple::of_integer(self.0))
    }
}

pub fn first_id(prefix: i64) -> i64 {
    prefix << PREFIX_SHIFT
}

pub fn id_prefix<X: Deed>(transaction: &X) -> Operation<Option<i64>> {
    let prefix = transaction.property(ID_PREFIX);
    Box::pin(async move { prefix.await?.map(|value| integer(&value)).transpose() })
}

pub fn id_after(host: &impl Host, base: i64, leap: i64) -> Result<i64, Fault> {
    let is_within = (base & LAST_WITHIN_PREFIX) + leap <= LAST_WITHIN_PREFIX;
    is_within.then_some(base + leap).ok_or_else(|| {
        let severity = match host.setting() {
            Setting::Simulated => Severity::Alarm,
            Setting::Real => Severity::Error,
        };
        host.report(
            Event::new(severity, c"NoMoreTenantIds")
                .detail(c"LastTenantId", base)
                .detail(c"TenantIdPrefix", base >> PREFIX_SHIFT),
        );
        Fault::genuine(ErrorCode::CLUSTER_NO_CAPACITY)
    })
}

pub async fn next_id<X: Deed>(host: impl Host, transaction: X) -> Result<i64, Fault> {
    let last = match Book::<X, Local>::of(&transaction).last_id().await? {
        Some(last) => last,
        None => first_id(id_prefix(&transaction).await?.unwrap_or_default()),
    };
    let leap = match host.misbehaves(NUMBERING, Odds::Usual) {
        true => 1 + host.skewed(1..LONGEST_LEAP),
        false => 1,
    };
    id_after(&host, last, leap)
}

async fn burial<X: Deed>(book: Book<X, Local>, id: i64) -> Result<Burial, Fault> {
    let tombstone = book.tombstone(id);
    let cleanup = book.cleanup().await?;
    match cleanup.is_some_and(|cleanup| cleanup.erased_through >= id) {
        true => Err(Fault::genuine(
            ErrorCode::TENANT_CREATION_PERMANENTLY_FAILED,
        )),
        false => Ok(tombstone.await?.map_or(Burial::Missing, |_| Burial::Found)),
    }
}

pub async fn create<X: Deed>(
    transaction: X,
    entry: TenantEntry,
    kind: ClusterKind,
    limits: Limits,
) -> Result<Creation, Fault> {
    (kind != ClusterKind::Management && entry.id >= 0)
        .then_some(())
        .ok_or_else(|| Fault::violated("a numbered tenant is created beside its data"))?;
    let entry = Newcomer::try_from(entry)?.entry();
    transaction.claim(Privilege::RawAccess)?;
    let book = Book::<X, Local>::of(&transaction);
    let precedent = Eventual::launch(book.perhaps(Handle::Name(entry.name.clone())));
    let confirmed = Eventual::launch(confirm_kind(transaction, kind));
    let burial = match kind {
        ClusterKind::Standalone => Eventual::ready(Burial::Missing),
        ClusterKind::Management | ClusterKind::Data => {
            Eventual::launch(burial(book.clone(), entry.id))
        }
    };
    let group = entry.group.as_ref().map(|group| book.group(group));
    confirmed.await?;
    let precedent = precedent.await?;
    let burial = match precedent {
        Some(_) => Burial::Missing,
        None => burial.await?,
    };
    match (precedent, burial) {
        (Some(existing), _) => Ok(Creation::Existing(existing)),
        (None, Burial::Found) => Ok(Creation::Buried),
        (None, Burial::Missing) => enter(&book, &entry, group, limits)
            .await
            .map(|()| Creation::Created(entry)),
    }
}

async fn enter<X: Deed>(
    book: &Book<X, Local>,
    entry: &TenantEntry,
    known_group: Option<Operation<Option<GroupEntry>>>,
    limits: Limits,
) -> Result<(), Fault> {
    let contents = KeyRange::starting_with(entry.prefix());
    let contents = book.transaction().properties(&contents, 1).await?;
    contents
        .every()
        .is_empty()
        .then_some(())
        .ok_or(Fault::genuine(ErrorCode::TENANT_PREFIX_ALLOCATOR_CONFLICT))?;
    book.write(entry)?;
    book.name(entry.name(), entry.id)?;
    book.touch()?;
    if let Some((group, known)) = entry.group.as_ref().zip(known_group) {
        book.join(group, entry.id)?;
        match known.await? {
            Some(_) => Ok(()),
            None => book.write_group(group, &GroupEntry {}),
        }?;
    }
    book.add_to_count(1)?;
    (book.count().await? <= limits.tenants)
        .then_some(())
        .ok_or(Fault::genuine(ErrorCode::CLUSTER_NO_CAPACITY))
}

pub async fn create_tenant<X: Deed>(
    host: impl Host,
    transaction: X,
    entry: TenantEntry,
    kind: ClusterKind,
    limits: Limits,
) -> Result<Option<TenantEntry>, Fault> {
    let numbering = match entry.id {
        ..0 => Numbering::Fresh,
        id => Numbering::Given(id),
    };
    (kind == ClusterKind::Standalone || numbering != Numbering::Fresh)
        .then_some(())
        .ok_or_else(|| Fault::violated("a metacluster numbers its tenants"))?;
    let scrutiny = Cell::new(match kind {
        ClusterKind::Data => Scrutiny::Settled,
        ClusterKind::Standalone | ClusterKind::Management => Scrutiny::Due,
    });
    let latest_id = RefCell::new(None);
    let privileges = [Privilege::SystemKeys, Privilege::LockAware];
    persevere(&transaction, &privileges, async |transaction| {
        latest_id.take();
        let book = Book::<X, Local>::of(transaction);
        let id = match numbering {
            Numbering::Fresh => Eventual::launch(next_id(host.clone(), transaction.clone())),
            Numbering::Given(id) => Eventual::ready(id),
        };
        latest_id.replace(Some(id.clone()));
        let namesake = match scrutiny.get() {
            Scrutiny::Due => book.id_of(&entry.name).await?,
            Scrutiny::Settled => None,
        };
        namesake.map_or(Ok(()), |_| {
            Err(Fault::genuine(ErrorCode::TENANT_ALREADY_EXISTS))
        })?;
        scrutiny.set(Scrutiny::Settled);
        let id = id.await?;
        match numbering {
            Numbering::Fresh => book.write_last_id(id),
            Numbering::Given(_) => Ok(()),
        }?;
        let entry = TenantEntry {
            id,
            ..entry.clone()
        };
        let creation = create(transaction.clone(), entry, kind, limits).await?;
        if let Creation::Created(entry) = &creation {
            transaction
                .commit_with(Candour::at(&host, CREATING))
                .await?;
            host.report(
                Event::info(c"CreatedTenant")
                    .detail(c"Tenant", &entry.name)
                    .detail(c"TenantId", entry.id)
                    .detail(c"Prefix", entry.prefix())
                    .detail(c"TenantGroup", entry.group.clone())
                    .detail(c"Version", transaction.committed_version().0),
            );
        }
        Ok(creation.entry())
    })
    .await
}
