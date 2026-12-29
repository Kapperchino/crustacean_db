use bytes::Bytes;
use crustacean_backup::database::{Database, Dialect, Privilege, persevere};
use crustacean_core::key::successor;
use crustacean_runtime::{
    crew::Crew, event::Event, eventual::Eventual, fault::Fault, host::Host, last_first::every,
};
use crustacean_tenancy::{
    book::{Book, Handle, Listed, Named, Span},
    deed::Deed,
    kind::confirm_kind,
    registration::ClusterKind,
    stored::stored,
};
use futures::future::try_join;

use crate::{
    cluster::DataCluster,
    metadata::{CONNECTIONS, ENTRIES},
    tenant::{AssignedTenant, Global, TenantState},
};

const PATIENT: [Privilege; 2] = [Privilege::ReadSystemKeys, Privilege::ReadLockAware];
const LEAST_BATCH: usize = 1000;

pub async fn clusters<X: Deed>(
    transaction: X,
    span: Span,
) -> Result<Vec<Named<DataCluster>>, Fault> {
    transaction.claim(Privilege::RawAccess)?;
    let crew = Crew::default();
    let confirmed = crew.launch(confirm_kind(transaction.clone(), ClusterKind::Management));
    let entries = transaction.properties(
        &ENTRIES.between(&transaction, &span.begin, &span.end)?,
        span.rows,
    );
    let connections = CONNECTIONS.between(&transaction, &span.begin, &span.end)?;
    let connections = transaction.properties(&connections, span.rows);
    confirmed.await?;
    let (entries, connections) = (entries.await?.every(), connections.await?.every());
    (entries.len() == connections.len())
        .then_some(())
        .ok_or_else(|| Fault::violated("every data cluster has a connection string"))?;
    entries
        .into_iter()
        .zip(connections)
        .map(|(entry, connection)| {
            let name = ENTRIES.name_in(&entry.key)?;
            (name == CONNECTIONS.name_in(&connection.key)?)
                .then_some(())
                .ok_or_else(|| Fault::violated("a connection string belongs to its cluster"))?;
            Ok(Named {
                name,
                entry: DataCluster {
                    entry: stored(&entry.value)?,
                    connection: connection.value,
                },
            })
        })
        .collect()
}

pub async fn list_clusters<X: Deed>(
    transaction: X,
    span: Span,
) -> Result<Vec<Named<DataCluster>>, Fault> {
    persevere(
        &transaction,
        &[Privilege::ReadSystemKeys],
        async |transaction| clusters(transaction.clone(), span.clone()).await,
    )
    .await
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Capacity {
    pub clusters: i32,
    pub groups: i32,
    pub allocated: i32,
}

impl FromIterator<Named<DataCluster>> for Capacity {
    fn from_iter<I: IntoIterator<Item = Named<DataCluster>>>(clusters: I) -> Self {
        clusters
            .into_iter()
            .fold(Self::default(), |known, cluster| {
                let entry = cluster.entry.entry;
                let allocated = entry.allocated.tenant_groups;
                Self {
                    clusters: known.clusters + 1,
                    groups: known.groups + entry.capacity.tenant_groups.max(allocated),
                    allocated: known.allocated + allocated,
                }
            })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Size {
    pub tenants: i64,
    pub capacity: Capacity,
}

pub async fn measure<D: Database<Transaction: Deed>>(
    host: impl Host,
    database: D,
    span: Span,
) -> Result<Size, Fault> {
    let transaction = database.begin(Dialect::ReadsItsWrites);
    persevere(
        &transaction,
        &[Privilege::ReadSystemKeys],
        async |transaction| {
            let clusters = Eventual::launch(clusters(transaction.clone(), span.clone()));
            let tenants = Book::<_, Global>::of(transaction).count();
            let measured = try_join(async move { clusters.await }, tenants);
            let (clusters, tenants) = measured.await.inspect_err(|fault| {
                host.report(Event::info(c"MetaclusterUpdaterError").because(*fault));
            })?;
            let capacity: Capacity = clusters.into_iter().collect();
            host.report(
                Event::info(c"MetaclusterCapacity")
                    .detail(c"TotalTenants", tenants)
                    .detail(c"DataClusters", i64::from(capacity.clusters))
                    .detail(c"TenantGroupCapacity", i64::from(capacity.groups))
                    .detail(c"TenantGroupsAllocated", i64::from(capacity.allocated)),
            );
            Ok(Size { tenants, capacity })
        },
    )
    .await
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Extract {
    pub begin: Bytes,
    pub end: Bytes,
    pub rows: usize,
    pub skipped: usize,
}

impl Extract {
    fn reach(&self) -> usize {
        self.rows + self.skipped
    }

    fn span(&self) -> Span {
        Span {
            begin: self.begin.clone(),
            end: self.end.clone(),
            rows: self.reach(),
        }
    }
}

async fn names<X: Deed>(transaction: X, extract: &Extract) -> Result<Vec<Listed>, Fault> {
    let mut listed = Book::<X, Global>::of(&transaction)
        .names(&extract.span())
        .await?;
    listed.drain(..extract.skipped.min(listed.len()));
    Ok(listed)
}

pub async fn list_names<X: Deed>(transaction: X, extract: Extract) -> Result<Vec<Listed>, Fault> {
    let privileges = [Privilege::LockAware, Privilege::ReadSystemKeys];
    persevere(&transaction, &privileges, async |transaction| {
        let listed = names(transaction.clone(), &extract).await?;
        transaction.commit().await?;
        Ok(listed)
    })
    .await
}

async fn entries<X: Deed>(
    transaction: &X,
    listed: Vec<Listed>,
) -> Result<Vec<AssignedTenant>, Fault> {
    let book = Book::<_, Global>::of(transaction);
    let found = listed
        .iter()
        .map(|tenant| book.perhaps(Handle::Id(tenant.id)));
    let found = every(found).await?;
    let tenants = found.into_iter().zip(listed).map(|(found, listed)| {
        let tenant = found.ok_or_else(|| Fault::violated("a listed tenant has an entry"))?;
        Ok(Some(tenant).filter(|tenant| tenant.name == listed.name))
    });
    tenants.filter_map(Result::transpose).collect()
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Sieve {
    Open,
    Stages(Vec<TenantState>),
}

pub async fn list_tenants<X: Deed>(
    transaction: X,
    extract: Extract,
    sieve: Sieve,
) -> Result<Vec<AssignedTenant>, Fault> {
    persevere(&transaction, &PATIENT, async |transaction| match &sieve {
        Sieve::Open => {
            let listed = names(transaction.clone(), &extract).await?;
            entries(transaction, listed).await
        }
        Sieve::Stages(stages) => sifted(transaction, &extract, stages).await,
    })
    .await
}

async fn sifted<X: Deed>(
    transaction: &X,
    extract: &Extract,
    stages: &[TenantState],
) -> Result<Vec<AssignedTenant>, Fault> {
    let mut found = Vec::new();
    let mut next = Some(extract.begin.clone());
    while let Some(begin) = next {
        let span = Span {
            begin,
            end: extract.end.clone(),
            rows: extract.reach().max(LEAST_BATCH),
        };
        let listed = Book::<_, Global>::of(transaction).names(&span).await?;
        let batch = entries(transaction, listed).await?;
        next = batch.last().map(|last| successor(&last.name));
        found.extend(
            batch
                .into_iter()
                .filter(|tenant| stages.contains(&tenant.state)),
        );
        next = next.filter(|_| found.len() < extract.reach());
    }
    let wanted = found.into_iter().skip(extract.skipped);
    Ok(wanted.take(extract.rows).collect())
}
