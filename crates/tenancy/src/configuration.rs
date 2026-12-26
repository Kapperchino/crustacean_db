use bytes::Bytes;
use crustacean_backup::database::Privilege;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{eventual::Eventual, fault::Fault};

use crate::{
    book::{Book, Handle, Local},
    deed::Deed,
    entry::{GroupEntry, Latch, LockWish, RESERVED, Standing, TenantEntry},
    kind::confirm_kind,
    registration::ClusterKind,
    removal::leave_group,
};

pub async fn configure<X: Deed>(
    transaction: X,
    original: TenantEntry,
    updated: TenantEntry,
) -> Result<(), Fault> {
    (updated.id == original.id)
        .then_some(())
        .ok_or_else(|| Fault::violated("a tenant keeps its id"))?;
    transaction.claim(Privilege::RawAccess)?;
    let book = Book::<X, Local>::of(&transaction);
    book.write(&updated)?;
    book.touch()?;
    match original.group == updated.group {
        true => Ok(()),
        false => regroup(&book, original.group, updated.group, updated.id).await,
    }?;
    (updated.holder.is_some() == (updated.latch != Latch::Unlocked))
        .then_some(())
        .ok_or_else(|| Fault::violated("a locked tenant has a lock id"))
}

async fn regroup<X: Deed>(
    book: &Book<X, Local>,
    original: Option<Bytes>,
    updated: Option<Bytes>,
    id: i64,
) -> Result<(), Fault> {
    let updated = updated
        .map(|group| match group.starts_with(RESERVED) {
            true => Err(Fault::genuine(ErrorCode::INVALID_TENANT_GROUP_NAME)),
            false => Ok(group),
        })
        .transpose()?;
    if let Some(group) = original {
        leave_group(book, &group, id).await?;
    }
    match updated {
        Some(group) => {
            match book.group(&group).await? {
                Some(_) => Ok(()),
                None => book.write_group(&group, &GroupEntry {}),
            }?;
            book.join(&group, id)
        }
        None => Ok(()),
    }
}

pub async fn change_lock<X: Deed>(transaction: X, id: i64, wish: LockWish) -> Result<(), Fault> {
    let confirmed = Eventual::launch(confirm_kind(transaction.clone(), ClusterKind::Standalone));
    let book = Book::<X, Local>::of(&transaction);
    let entry = book.certain(Handle::Id(id)).await?;
    confirmed.await?;
    match wish.against(entry.latch, entry.holder)? {
        Standing::Granted => Ok(()),
        Standing::Outstanding => {
            let updated = TenantEntry {
                latch: wish.latch,
                holder: wish.holder(),
                ..entry.clone()
            };
            configure(transaction, entry, updated).await
        }
    }
}
