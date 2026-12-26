use std::cell::{Cell, RefCell};

use bytes::Bytes;
use crustacean_backup::database::{Privilege, persevere};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::Event,
    eventual::Eventual,
    fault::Fault,
    host::{Host, Site},
};

use crate::{
    book::{Book, Handle, Local},
    creation::Limits,
    deed::{Candour, Deed},
    entry::TenantEntry,
    kind::confirm_kind,
    registration::ClusterKind,
    removal::bury,
};

const RENAMING: Site = Site {
    component: "TenantManagement",
    number: 4,
};
const MISSING: Fault = Fault::genuine(ErrorCode::TENANT_NOT_FOUND);
const TAKEN: Fault = Fault::genuine(ErrorCode::TENANT_ALREADY_EXISTS);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Renaming {
    pub from: Bytes,
    pub to: Bytes,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Subject {
    Standalone(Option<i64>),
    Assigned { id: i64, revision: i64 },
}

impl Subject {
    fn id(self) -> Option<i64> {
        match self {
            Self::Standalone(id) => id,
            Self::Assigned { id, .. } => Some(id),
        }
    }

    fn kind(self) -> ClusterKind {
        match self {
            Self::Standalone(_) => ClusterKind::Standalone,
            Self::Assigned { .. } => ClusterKind::Data,
        }
    }

    fn revision(self) -> Option<i64> {
        match self {
            Self::Standalone(_) => None,
            Self::Assigned { revision, .. } => Some(revision),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Attempt {
    First,
    Later,
}

pub async fn rename<X: Deed>(
    transaction: X,
    renaming: Renaming,
    subject: Subject,
    limits: Limits,
) -> Result<(), Fault> {
    transaction.claim(Privilege::RawAccess)?;
    let book = Book::<X, Local>::of(&transaction);
    let confirmed = Eventual::launch(confirm_kind(transaction, subject.kind()));
    let holder = match subject.id() {
        Some(id) => Eventual::ready(Some(id)),
        None => Eventual::launch(book.id_of(&renaming.from)),
    };
    let taken = book.id_of(&renaming.to);
    confirmed.await?;
    let id = holder.await?.ok_or(MISSING)?;
    let entry = book.certain(Handle::Id(id)).await?;
    let taken = taken.await?;
    (entry.name == renaming.from).then_some(()).ok_or(MISSING)?;
    taken.map_or(Ok(()), |_| Err(TAKEN))?;
    let revision = subject.revision().unwrap_or(entry.revision);
    match entry.revision > revision {
        true => Ok(()),
        false => {
            let entry = TenantEntry {
                name: renaming.to.clone(),
                revision,
                ..entry
            };
            book.write(&entry)?;
            book.name(&renaming.to, id)?;
            book.forget_name(&renaming.from)?;
            book.touch()?;
            match subject {
                Subject::Assigned { .. } => bury(&book, id, limits).await,
                Subject::Standalone(_) => Ok(()),
            }
        }
    }
}

pub async fn rename_tenant<X: Deed>(
    host: impl Host,
    transaction: X,
    renaming: Renaming,
    id: Option<i64>,
    limits: Limits,
) -> Result<(), Fault> {
    let Renaming { from, to } = renaming.clone();
    let (known, attempt) = (Cell::new(id), Cell::new(Attempt::First));
    let latest_namesake = RefCell::new(None);
    persevere(
        &transaction,
        &[Privilege::SystemKeys],
        async |transaction| {
            let book = Book::<X, Local>::of(transaction);
            known.set(match known.get() {
                Some(id) => Some(id),
                None => book.id_of(&from).await?,
            });
            let id = known.get().ok_or(MISSING)?;
            let namesake = Eventual::launch(book.id_of(&to));
            latest_namesake.replace(Some(namesake.clone()));
            let entry = book.certain(Handle::Id(id)).await?;
            let namesake = namesake.await?;
            match (attempt.get(), entry.name == to, entry.name == from) {
                (Attempt::Later, true, _) => Ok(()),
                (_, _, false) => Err(MISSING),
                _ if namesake.is_some_and(|namesake| namesake != id) => Err(TAKEN),
                _ => {
                    attempt.set(Attempt::Later);
                    let subject = Subject::Standalone(Some(id));
                    rename(transaction.clone(), renaming.clone(), subject, limits).await?;
                    transaction
                        .commit_with(Candour::at(&host, RENAMING))
                        .await?;
                    host.report(
                        Event::info(c"TenantRenamed")
                            .detail(c"OldName", &from)
                            .detail(c"NewName", &to)
                            .detail(c"TenantId", id),
                    );
                    Ok(())
                }
            }
        },
    )
    .await
}
