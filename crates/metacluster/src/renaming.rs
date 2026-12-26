use std::cell::Cell;

use crustacean_core::error::ErrorCode;
use crustacean_runtime::fault::Fault;
use crustacean_tenancy::{
    book::{Book, Handle},
    creation::Limits,
    deed::Deed,
    renaming::{Renaming, Subject, rename as rename_locally},
};
use futures::future::try_join;

use crate::{
    context::{Context, Welcome},
    ledger::{Ledger, Occupant},
    office::Office,
    tenant::{AssignedTenant, Global, TenantState},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Marked {
    id: i64,
    revision: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Underway,
    Due,
}

pub async fn rename<O: Office>(office: O, renaming: Renaming, limits: Limits) -> Result<(), Fault> {
    let context = Context::from(office);
    let known = Cell::new(None);
    let marked = context
        .manage(async |transaction| mark(&context, transaction, &renaming, &known, limits).await)
        .await?;
    let renamed = context
        .reach(Welcome::STRICT, async |transaction| {
            let subject = Subject::Assigned {
                id: marked.id,
                revision: marked.revision,
            };
            rename_locally(transaction.clone(), renaming.clone(), subject, limits).await
        })
        .await;
    match renamed {
        Err(fault)
            if ![
                ErrorCode::TENANT_NOT_FOUND,
                ErrorCode::TENANT_ALREADY_EXISTS,
            ]
            .contains(&fault.code) =>
        {
            Err(fault)
        }
        _ => Ok(()),
    }?;
    context
        .manage(async |transaction| finish(transaction, &renaming, marked).await)
        .await
}

fn phase(tenant: &AssignedTenant, renaming: &Renaming) -> Result<Phase, Fault> {
    let is_ours = tenant.destination.as_ref() == Some(&renaming.to);
    let refusal = match (tenant.state, tenant.name == renaming.from) {
        (TenantState::Renaming, false) => Err(ErrorCode::TENANT_NOT_FOUND),
        (TenantState::Renaming, true) if is_ours => Ok(Phase::Underway),
        (TenantState::Renaming, true) => Err(ErrorCode::TENANT_ALREADY_EXISTS),
        (TenantState::Ready, _) => Ok(Phase::Due),
        _ => Err(ErrorCode::INVALID_TENANT_STATE),
    };
    refusal.map_err(Fault::genuine)
}

async fn mark<O: Office>(
    context: &Context<O>,
    transaction: &O::Transaction,
    renaming: &Renaming,
    known: &Cell<Option<i64>>,
    limits: Limits,
) -> Result<Marked, Fault> {
    let book = Book::<_, Global>::of(transaction);
    let tenant = book.certain(Handle::Name(renaming.from.clone()));
    let (tenant, namesake) = try_join(tenant, book.id_of(&renaming.to)).await?;
    let removed = Fault::genuine(ErrorCode::TENANT_REMOVED);
    known
        .get()
        .is_none_or(|known| known == tenant.id)
        .then_some(())
        .ok_or(removed)?;
    known.set(Some(tenant.id));
    (tenant.state != TenantState::Removing)
        .then_some(())
        .ok_or(removed)?;
    let is_taken = |id| id != tenant.id || renaming.from == renaming.to;
    (!namesake.is_some_and(is_taken))
        .then_some(())
        .ok_or(Fault::genuine(ErrorCode::TENANT_ALREADY_EXISTS))?;
    context.choose(transaction, tenant.cluster.clone()).await?;
    let revision = match phase(&tenant, renaming)? {
        Phase::Underway => tenant.revision,
        Phase::Due => announce(transaction, &tenant, renaming, limits).await?,
    };
    Ok(Marked {
        id: tenant.id,
        revision,
    })
}

async fn announce<X: Deed>(
    transaction: &X,
    tenant: &AssignedTenant,
    renaming: &Renaming,
    limits: Limits,
) -> Result<i64, Fault> {
    let (book, ledger) = (Book::<_, Global>::of(transaction), Ledger(transaction));
    (ledger.tenants_of(&tenant.cluster).await? < limits.tenants)
        .then_some(())
        .ok_or(Fault::genuine(ErrorCode::CLUSTER_NO_CAPACITY))?;
    let updated = AssignedTenant {
        state: TenantState::Renaming,
        destination: Some(renaming.to.clone()),
        revision: tenant.revision + 1,
        ..tenant.clone()
    };
    book.write(&updated)?;
    book.name(&renaming.to, tenant.id)?;
    book.touch()?;
    let occupant = Occupant::Awaited { name: &renaming.to };
    ledger.admit(&tenant.cluster, occupant)?;
    Ok(updated.revision)
}

async fn finish<X: Deed>(
    transaction: &X,
    renaming: &Renaming,
    marked: Marked,
) -> Result<(), Fault> {
    let (book, ledger) = (Book::<_, Global>::of(transaction), Ledger(transaction));
    let tenant = book.perhaps(Handle::Id(marked.id)).await?;
    let unfinished =
        tenant.filter(|tenant| tenant.name == renaming.from && tenant.revision <= marked.revision);
    match unfinished {
        Some(tenant) if tenant.state == TenantState::Removing => {
            Err(Fault::genuine(ErrorCode::TENANT_REMOVED))
        }
        Some(tenant) if tenant.state == TenantState::Renaming => {
            let renamed = AssignedTenant {
                name: renaming.to.clone(),
                state: TenantState::Ready,
                destination: None,
                ..tenant
            };
            book.write(&renamed)?;
            book.touch()?;
            book.forget_name(&renaming.from)?;
            let settled = |name| Occupant::Settled {
                name,
                id: marked.id,
            };
            let awaited = Occupant::Awaited { name: &renaming.to };
            ledger.dismiss(&renamed.cluster, settled(&renaming.from))?;
            ledger.dismiss(&renamed.cluster, awaited)?;
            ledger.admit(&renamed.cluster, settled(&renaming.to))
        }
        _ => Ok(()),
    }
}
