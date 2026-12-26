use std::cell::Cell;

use bytes::Bytes;
use crustacean_backup::database::{Privilege, persevere};
use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Site},
};

use crate::{
    book::{Book, Handle, Local},
    creation::Limits,
    deed::{Candour, Deed},
    entry::{Cleanup, TenantEntry},
    kind::confirm_kind,
    registration::ClusterKind,
};

const REMOVING: Site = Site {
    component: "TenantManagement",
    number: 3,
};
const NEVER_ERASED: i64 = -1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Target {
    Unconfirmed(Option<i64>),
    Confirmed(i64),
}

pub async fn bury<X: Deed>(book: &Book<X, Local>, id: i64, limits: Limits) -> Result<(), Fault> {
    let latest = book.latest_tombstone();
    let cleanup = book.cleanup().await?;
    let version = book.transaction().read_version().await?.0;
    let is_due = cleanup
        .as_ref()
        .is_none_or(|cleanup| cleanup.next_version <= version);
    let erased_through = match (is_due, cleanup) {
        (false, Some(cleanup)) => cleanup.erased_through,
        (_, cleanup) => {
            let erased_through = cleanup.map_or(NEVER_ERASED, |cleanup| cleanup.next_id);
            match erased_through {
                ..0 => Ok(()),
                id => book.clear_tombstones_through(id),
            }?;
            let latest = latest.await?;
            let next_id = latest.into_iter().fold(erased_through.max(id), i64::max);
            book.write_cleanup(&Cleanup {
                erased_through,
                next_version: version + limits.tombstone_versions,
                next_id,
            })?;
            erased_through
        }
    };
    match id > erased_through {
        true => book.bury(id),
        false => Ok(()),
    }
}

async fn withdraw<X: Deed>(book: &Book<X, Local>, entry: &TenantEntry) -> Result<(), Fault> {
    let contents = KeyRange::starting_with(entry.prefix());
    let contents = book.transaction().properties(&contents, 1).await?;
    contents
        .every()
        .is_empty()
        .then_some(())
        .ok_or(Fault::genuine(ErrorCode::TENANT_NOT_EMPTY))?;
    book.erase(entry.id)?;
    book.forget_name(&entry.name)?;
    book.add_to_count(-1)?;
    book.touch()?;
    match &entry.group {
        Some(group) => leave_group(book, group, entry.id).await,
        None => Ok(()),
    }
}

pub async fn leave_group<X: Deed>(
    book: &Book<X, Local>,
    group: &Bytes,
    id: i64,
) -> Result<(), Fault> {
    book.part(group, id)?;
    let members = book.members(group, 2).await?;
    match members.iter().all(|member| *member == id) {
        true => book.erase_group(group),
        false => Ok(()),
    }
}

pub async fn remove<X: Deed>(
    transaction: X,
    id: i64,
    kind: ClusterKind,
    limits: Limits,
) -> Result<(), Fault> {
    (kind != ClusterKind::Management && id != -1)
        .then_some(())
        .ok_or_else(|| Fault::violated("a known tenant is removed beside its data"))?;
    transaction.claim(Privilege::RawAccess)?;
    let book = Book::<X, Local>::of(&transaction);
    let entry = book.perhaps(Handle::Id(id));
    confirm_kind(transaction, kind).await?;
    if let Some(entry) = entry.await? {
        withdraw(&book, &entry).await?;
    }
    match kind {
        ClusterKind::Data => bury(&book, id, limits).await,
        ClusterKind::Standalone | ClusterKind::Management => Ok(()),
    }
}

pub async fn remove_tenant<X: Deed>(
    host: impl Host,
    transaction: X,
    name: Bytes,
    id: Option<i64>,
    kind: ClusterKind,
    limits: Limits,
) -> Result<(), Fault> {
    let target = match (kind, id) {
        (ClusterKind::Standalone, id) => Ok(Target::Unconfirmed(id)),
        (_, Some(id)) => Ok(Target::Confirmed(id)),
        (_, None) => Err(Fault::violated("a metacluster names a tenant by its id")),
    }?;
    let target = Cell::new(target);
    let privileges = [Privilege::SystemKeys, Privilege::LockAware];
    persevere(&transaction, &privileges, async |transaction| {
        let id = match target.get() {
            Target::Confirmed(id) => id,
            Target::Unconfirmed(expected) => Book::<X, Local>::of(transaction)
                .id_of(&name)
                .await?
                .filter(|actual| expected.is_none_or(|expected| expected == *actual))
                .ok_or(Fault::genuine(ErrorCode::TENANT_NOT_FOUND))?,
        };
        target.set(Target::Confirmed(id));
        remove(transaction.clone(), id, kind, limits).await?;
        transaction
            .commit_with(Candour::at(&host, REMOVING))
            .await?;
        host.report(
            Event::info(c"DeletedTenant")
                .detail(c"Tenant", &name)
                .detail(c"TenantId", id)
                .detail(c"Version", transaction.committed_version().0),
        );
        Ok(())
    })
    .await
}
