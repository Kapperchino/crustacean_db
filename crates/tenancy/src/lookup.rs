use crustacean_backup::database::{Privilege, persevere};
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{
    book::{Book, Handle, Listed, Local, Named, Realm, Span},
    deed::Deed,
    entry::{GroupEntry, TenantEntry},
};

const PATIENT: [Privilege; 2] = [Privilege::ReadSystemKeys, Privilege::ReadLockAware];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Manner {
    Within,
    Persistent,
}

pub async fn look_up<X: Deed, R: Realm, T>(
    transaction: X,
    read: impl Fn(&Book<X, R>) -> Operation<T>,
) -> Result<T, Fault> {
    persevere(&transaction, &PATIENT, async |transaction| {
        read(&Book::of(transaction)).await
    })
    .await
}

pub async fn find_tenant<X: Deed, R: Realm>(
    transaction: X,
    handle: Handle,
) -> Result<Option<R::Tenant>, Fault> {
    look_up(transaction, |book: &Book<X, R>| {
        book.perhaps(handle.clone())
    })
    .await
}

pub async fn find_group<X: Deed, R: Realm>(
    transaction: X,
    name: &[u8],
) -> Result<Option<R::Group>, Fault> {
    look_up(transaction, |book: &Book<X, R>| book.known_group(name)).await
}

pub async fn list_groups<X: Deed>(
    transaction: X,
    span: Span,
) -> Result<Vec<Named<GroupEntry>>, Fault> {
    look_up(transaction, |book: &Book<X, Local>| book.groups(&span)).await
}

pub async fn list_names<X: Deed>(transaction: X, span: Span) -> Result<Vec<Listed>, Fault> {
    let privileges = [Privilege::ReadSystemKeys, Privilege::LockAware];
    persevere(&transaction, &privileges, async |transaction| {
        let listed = Book::<X, Local>::of(transaction).names(&span).await?;
        transaction.commit().await?;
        Ok(listed)
    })
    .await
}

pub async fn list_tenants<X: Deed>(transaction: X, span: Span) -> Result<Vec<TenantEntry>, Fault> {
    let privileges = [Privilege::LockAware, Privilege::ReadSystemKeys];
    persevere(&transaction, &privileges, async |transaction| {
        let book = Book::<X, Local>::of(transaction);
        let listed = book.tenants(span.clone()).await?;
        transaction.commit().await?;
        Ok(listed)
    })
    .await
}
