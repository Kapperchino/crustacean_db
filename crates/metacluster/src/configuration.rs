use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
};
use crustacean_tenancy::{
    book::{Book, Handle, Local},
    configuration::configure as configure_locally,
    deed::Deed,
    entry::{Latch, LockWish},
};

use crate::{
    context::{Context, Welcome},
    groups::{CapacityRule, Quarters, enroll, withdraw},
    office::Office,
    tenant::{AssignedTenant, Global, Setting, TenantState},
};

const REFUSED: Fault = Fault::genuine(ErrorCode::INVALID_TENANT_CONFIGURATION);

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Change {
    Settings {
        settings: Vec<Setting>,
        rule: CapacityRule,
    },
    Lock(LockWish),
}

pub async fn configure<O: Office>(office: O, name: Bytes, change: Change) -> Result<(), Fault> {
    let context = Context::from(office);
    let updated = context
        .manage(async |transaction| plan(&context, transaction, &name, &change).await)
        .await?;
    match updated {
        Some(updated) => {
            context
                .reach(Welcome::STRICT, async |transaction| {
                    apply(transaction, &updated).await
                })
                .await?;
            context
                .manage(async |transaction| finish(transaction, &updated).await)
                .await
        }
        None => Ok(()),
    }
}

async fn plan<O: Office>(
    context: &Context<O>,
    transaction: &O::Transaction,
    name: &Bytes,
    change: &Change,
) -> Result<Option<AssignedTenant>, Fault> {
    let book = Book::<_, Global>::of(transaction);
    let current = book.certain(Handle::Name(name.clone())).await?;
    let is_open = [TenantState::Ready, TenantState::UpdatingConfiguration].contains(&current.state);
    is_open
        .then_some(())
        .ok_or(Fault::genuine(ErrorCode::INVALID_TENANT_STATE))?;
    context.choose(transaction, current.cluster.clone()).await?;
    let updating = current.clone().in_state(TenantState::UpdatingConfiguration);
    let updated = match change {
        Change::Settings { settings, .. } if settings.is_empty() => {
            Err(Fault::violated("a configuration changes something"))
        }
        Change::Settings { settings, rule } => {
            let mut updated = updating;
            for setting in settings {
                admit(context, transaction, &current, &updated, setting, *rule).await?;
                updated = updated.configured(context.host(), setting.clone())?;
            }
            Ok(updated)
        }
        Change::Lock(wish) => {
            wish.against(current.latch, current.holder)?;
            Ok(updating.latched(*wish))
        }
    }?;
    match updated.is_configured_like(&current) && current.state == TenantState::Ready {
        true => Ok(None),
        false => {
            (updated.holder.is_some() == (updated.latch != Latch::Unlocked))
                .then_some(())
                .ok_or_else(|| Fault::violated("a locked tenant has a lock id"))?;
            let updated = AssignedTenant {
                revision: updated.revision + 1,
                ..updated
            };
            book.write(&updated)?;
            book.touch()?;
            Ok(Some(updated))
        }
    }
}

async fn admit<O: Office>(
    context: &Context<O>,
    transaction: &O::Transaction,
    current: &AssignedTenant,
    updated: &AssignedTenant,
    setting: &Setting,
    rule: CapacityRule,
) -> Result<(), Fault> {
    match &setting.name[..] {
        b"tenant_group" if updated.group != setting.value => {
            regroup(context, transaction, updated, setting.value.clone(), rule).await
        }
        b"assigned_cluster" if setting.value.as_ref() != Some(&current.cluster) => {
            context.host().report(
                Event::new(Severity::Warning, c"CannotChangeAssignedCluster")
                    .detail(c"TenantName", &current.name)
                    .detail(c"OriginalAssignedCluster", &current.cluster)
                    .detail(c"NewAssignedCluster", setting.value.clone()),
            );
            Err(REFUSED)
        }
        _ => Ok(()),
    }
}

async fn regroup<O: Office>(
    context: &Context<O>,
    transaction: &O::Transaction,
    tenant: &AssignedTenant,
    desired: Option<Bytes>,
    rule: CapacityRule,
) -> Result<(), Fault> {
    let known = match &desired {
        Some(group) => Book::<_, Global>::of(transaction).group(group).await?,
        None => None,
    };
    let quarters = match known {
        None if rule.allows(&context.cluster()?) => Ok(Quarters::Fresh),
        None => Err(Fault::genuine(ErrorCode::CLUSTER_NO_CAPACITY)),
        Some(known) if known.cluster == tenant.cluster => Ok(Quarters::Shared),
        Some(known) => {
            context.host().report(
                Event::info(c"TenantGroupChangeToDifferentCluster")
                    .detail(c"Tenant", &tenant.name)
                    .detail(c"OriginalGroup", tenant.group.clone())
                    .detail(c"DesiredGroup", desired.clone())
                    .detail(c"TenantAssignedCluster", &tenant.cluster)
                    .detail(c"DesiredGroupAssignedCluster", &known.cluster),
            );
            Err(REFUSED)
        }
    }?;
    let left = withdraw(transaction, tenant, context.cluster()?).await?;
    context.revise(left.clone())?;
    let moved = AssignedTenant {
        group: desired,
        ..tenant.clone()
    };
    context.revise(enroll(transaction, &moved, left, quarters, rule)?)
}

async fn apply<X: Deed>(transaction: &X, updated: &AssignedTenant) -> Result<(), Fault> {
    let current = Book::<_, Local>::of(transaction)
        .perhaps(Handle::Id(updated.id))
        .await?
        .filter(|current| current.revision < updated.revision);
    match current {
        Some(current) => configure_locally(transaction.clone(), current, updated.local()).await,
        None => Ok(()),
    }
}

async fn finish<X: Deed>(transaction: &X, updated: &AssignedTenant) -> Result<(), Fault> {
    let book = Book::<_, Global>::of(transaction);
    let current = book.perhaps(Handle::Id(updated.id)).await?;
    let unfinished = current.filter(|current| {
        current.state == TenantState::UpdatingConfiguration && current.revision <= updated.revision
    });
    match unfinished {
        Some(current) => {
            book.write(&current.in_state(TenantState::Ready))?;
            book.touch()
        }
        None => Ok(()),
    }
}
