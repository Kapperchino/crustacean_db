use crustacean_core::error::ErrorCode;
use crustacean_runtime::fault::Fault;
use crustacean_tenancy::{book::Book, deed::Deed, entry::RESERVED};

use crate::{
    cluster::{ClusterEntry, ClusterUsage, DataCluster},
    ledger::Ledger,
    tenant::{AssignedGroup, AssignedTenant, Global},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Quarters {
    Fresh,
    Shared,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum CapacityRule {
    Binding,
    Waived,
}

impl CapacityRule {
    pub fn allows(self, cluster: &DataCluster) -> bool {
        match self {
            Self::Binding => cluster.entry.has_capacity(),
            Self::Waived => true,
        }
    }
}

fn reallocated<X: Deed>(
    transaction: &X,
    name: &[u8],
    cluster: DataCluster,
    change: i32,
) -> Result<DataCluster, Fault> {
    let entry = ClusterEntry {
        allocated: ClusterUsage {
            tenant_groups: cluster.entry.allocated.tenant_groups + change,
        },
        ..cluster.entry.clone()
    };
    Ledger(transaction).revise(name, &cluster.entry, &entry)?;
    Ok(DataCluster { entry, ..cluster })
}

pub fn seat<X: Deed>(
    transaction: &X,
    tenant: &AssignedTenant,
    quarters: Quarters,
) -> Result<(), Fault> {
    match &tenant.group {
        Some(group) if group.starts_with(RESERVED) => {
            Err(Fault::genuine(ErrorCode::INVALID_TENANT_GROUP_NAME))
        }
        Some(group) => {
            let book = Book::<X, Global>::of(transaction);
            match quarters {
                Quarters::Fresh => {
                    let home = AssignedGroup {
                        cluster: tenant.cluster.clone(),
                    };
                    book.write_group(group, &home)?;
                    Ledger(transaction).admit_group(&tenant.cluster, group)
                }
                Quarters::Shared => Ok(()),
            }?;
            book.join(group, tenant.id)
        }
        None => Ok(()),
    }
}

pub fn enroll<X: Deed>(
    transaction: &X,
    tenant: &AssignedTenant,
    cluster: DataCluster,
    quarters: Quarters,
    rule: CapacityRule,
) -> Result<DataCluster, Fault> {
    seat(transaction, tenant, quarters)?;
    match (quarters, rule.allows(&cluster)) {
        (Quarters::Shared, _) => Ok(cluster),
        (Quarters::Fresh, true) => reallocated(transaction, &tenant.cluster, cluster, 1),
        (Quarters::Fresh, false) => Err(Fault::violated("a data cluster has room for a group")),
    }
}

pub async fn withdraw<X: Deed>(
    transaction: &X,
    tenant: &AssignedTenant,
    cluster: DataCluster,
) -> Result<DataCluster, Fault> {
    let quarters = match &tenant.group {
        None => Quarters::Fresh,
        Some(group) => {
            let book = Book::<X, Global>::of(transaction);
            book.part(group, tenant.id)?;
            match book.members(group, 1).await?.is_empty() {
                true => {
                    Ledger(transaction).dismiss_group(&tenant.cluster, group)?;
                    book.erase_group(group)?;
                    Quarters::Fresh
                }
                false => Quarters::Shared,
            }
        }
    };
    match quarters {
        Quarters::Fresh => reallocated(transaction, &tenant.cluster, cluster, -1),
        Quarters::Shared => Ok(cluster),
    }
}
