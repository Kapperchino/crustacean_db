use bytes::Bytes;
use crustacean_backup::database::Privilege;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{crew::Crew, fault::Fault};

use crate::{
    cluster::DataCluster,
    metadata::{REGISTRATION, TENANT_MODE, cluster_connection, cluster_entry, stored},
    office::Deed,
    registration::{ClusterKind, Registration, RegistrationEntry},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Tenancy {
    Disabled,
    Enabled,
}

impl Tenancy {
    const MODES: i32 = 3;

    fn stored(value: Option<&Bytes>) -> Self {
        let number = value
            .and_then(|value| std::str::from_utf8(value).ok())
            .and_then(|text| text.trim_ascii_start().parse::<i32>().ok());
        match number {
            Some(mode) if (1..Self::MODES).contains(&mode) => Self::Enabled,
            _ => Self::Disabled,
        }
    }
}

pub async fn registered<X: Deed>(transaction: &X) -> Result<Option<Registration>, Fault> {
    transaction
        .property(REGISTRATION)
        .await?
        .map(|value| stored::<RegistrationEntry>(&value)?.try_into())
        .transpose()
}

pub async fn confirm_kind<X: Deed>(transaction: X, expected: ClusterKind) -> Result<(), Fault> {
    let mode = transaction.defer(TENANT_MODE);
    let registration = registered(&transaction).await?;
    let kind = registration.map_or(ClusterKind::Standalone, |registration| registration.kind);
    let tenancy = Tenancy::stored(mode().await?.as_ref());
    match (kind == expected, kind, tenancy) {
        (false, ..) => Err(ErrorCode::INVALID_METACLUSTER_OPERATION),
        (true, ClusterKind::Standalone, Tenancy::Disabled) => Err(ErrorCode::TENANTS_DISABLED),
        (true, ..) => Ok(()),
    }
    .map_err(Fault::genuine)
}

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
