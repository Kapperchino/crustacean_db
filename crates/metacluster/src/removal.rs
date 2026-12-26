use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_runtime::fault::Fault;
use crustacean_tenancy::{
    book::{Book, Handle, Local},
    creation::Limits,
    deed::Deed,
    registration::ClusterKind,
    removal::remove as remove_locally,
};

use crate::{
    context::{Context, Welcome},
    groups::withdraw,
    ledger::{Ledger, Occupant},
    office::Office,
    tenant::{Global, TenantState},
};

const UNKNOWN: i64 = -1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Removal {
    Due,
    Underway,
}

struct Located {
    id: i64,
    removal: Removal,
}

pub async fn remove<O: Office>(office: O, target: Handle, limits: Limits) -> Result<(), Fault> {
    let context = Context::from(office);
    let Located { id, removal } = context
        .manage(async |transaction| locate(&context, transaction, &target).await)
        .await?;
    match removal {
        Removal::Due => {
            context
                .reach(Welcome::STRICT, async |transaction| {
                    confirm_empty(transaction, id).await
                })
                .await?;
            context
                .manage(async |transaction| condemn(transaction, id).await)
                .await
        }
        Removal::Underway => Ok(()),
    }?;
    context
        .reach(Welcome::STRICT, async |transaction| {
            remove_locally(transaction.clone(), id, ClusterKind::Data, limits).await
        })
        .await?;
    context
        .manage(async |transaction| finish(&context, transaction, id).await)
        .await
}

async fn locate<O: Office>(
    context: &Context<O>,
    transaction: &O::Transaction,
    target: &Handle,
) -> Result<Located, Fault> {
    let book = Book::<_, Global>::of(transaction);
    let id = match target {
        Handle::Id(id) => *id,
        Handle::Name(name) => book.id_of(name).await?.unwrap_or(UNKNOWN),
    };
    let tenant = book.certain(Handle::Id(id)).await?;
    let removal = match tenant.state {
        TenantState::Removing => Removal::Underway,
        _ => Removal::Due,
    };
    match target {
        Handle::Name(name) if *name != tenant.name => Err(
            match [TenantState::Renaming, TenantState::Removing].contains(&tenant.state) {
                true => Fault::genuine(ErrorCode::TENANT_NOT_FOUND),
                false => Fault::violated("only a renamed tenant has two names"),
            },
        ),
        Handle::Name(_) | Handle::Id(_) => Ok(()),
    }?;
    context.choose(transaction, tenant.cluster).await?;
    Ok(Located { id, removal })
}

async fn confirm_empty<X: Deed>(transaction: &X, id: i64) -> Result<(), Fault> {
    let tenant = Book::<_, Local>::of(transaction)
        .perhaps(Handle::Id(id))
        .await?;
    let contents = match tenant {
        Some(tenant) => {
            let contents = KeyRange::starting_with(tenant.prefix());
            transaction.properties(&contents, 1).await?.every()
        }
        None => Vec::new(),
    };
    contents
        .is_empty()
        .then_some(())
        .ok_or(Fault::genuine(ErrorCode::TENANT_NOT_EMPTY))
}

async fn condemn<X: Deed>(transaction: &X, id: i64) -> Result<(), Fault> {
    let book = Book::<_, Global>::of(transaction);
    let tenant = book.certain(Handle::Id(id)).await?;
    match tenant.state {
        TenantState::Removing => Ok(()),
        _ => {
            book.write(&tenant.in_state(TenantState::Removing))?;
            book.touch()
        }
    }
}

async fn finish<O: Office>(
    context: &Context<O>,
    transaction: &O::Transaction,
    id: i64,
) -> Result<(), Fault> {
    let (book, ledger) = (Book::<_, Global>::of(transaction), Ledger(transaction));
    if let Some(tenant) = book.perhaps(Handle::Id(id)).await? {
        (tenant.state == TenantState::Removing)
            .then_some(())
            .ok_or_else(|| Fault::violated("a removed tenant is condemned first"))?;
        book.erase(id)?;
        book.forget_name(&tenant.name)?;
        book.touch()?;
        book.add_to_count(-1)?;
        ledger.add_tenants(&tenant.cluster, -1)?;
        let name = &tenant.name[..];
        ledger.dismiss(&tenant.cluster, Occupant::Settled { name, id })?;
        if let Some(name) = &tenant.destination {
            book.forget_name(name)?;
            ledger.dismiss(&tenant.cluster, Occupant::Awaited { name })?;
        }
        context.revise(withdraw(transaction, &tenant, context.cluster()?).await?)?;
    }
    Ok(())
}
