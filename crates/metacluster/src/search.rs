use bytes::Bytes;
use crustacean_backup::database::{Privilege, persevere};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{crew::Crew, fault::Fault};
use crustacean_tenancy::{
    deed::Deed, kind::confirm_kind, registration::ClusterKind, stored::stored,
};

use crate::{
    cluster::DataCluster,
    metadata::{cluster_connection, cluster_entry},
};

pub async fn perhaps_cluster<X: Deed>(
    transaction: X,
    name: Bytes,
) -> Result<Option<DataCluster>, Fault> {
    transaction.claim(Privilege::RawAccess)?;
    let crew = Crew::default();
    let confirmed = crew.launch(confirm_kind(transaction.clone(), ClusterKind::Management));
    let entry = transaction.property(&cluster_entry(&name));
    let connection = transaction.property(&cluster_connection(&name));
    confirmed.await?;
    let entry = entry.await?.map(|entry| stored(&entry)).transpose()?;
    let connection = connection.await?;
    match (entry, connection) {
        (Some(entry), Some(connection)) => Ok(Some(DataCluster { entry, connection })),
        (Some(_), None) => Err(Fault::violated("a data cluster has a connection string")),
        (None, _) => Ok(None),
    }
}

pub async fn cluster<X: Deed>(transaction: X, name: Bytes) -> Result<DataCluster, Fault> {
    perhaps_cluster(transaction, name)
        .await?
        .ok_or(Fault::genuine(ErrorCode::CLUSTER_NOT_FOUND))
}

pub async fn find_cluster<X: Deed>(
    transaction: X,
    name: Bytes,
) -> Result<Option<DataCluster>, Fault> {
    persevere(
        &transaction,
        &[Privilege::ReadSystemKeys],
        async |transaction| perhaps_cluster(transaction.clone(), name.clone()).await,
    )
    .await
}
