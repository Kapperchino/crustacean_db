use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::fault::Fault;

use crate::{
    deed::Deed,
    registration::{ClusterKind, Registration, RegistrationEntry},
    stored::stored,
};

pub const REGISTRATION: &[u8] = b"\xff/metacluster/clusterRegistration";
const TENANT_MODE: &[u8] = b"\xff/conf/tenant_mode";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TenantMode {
    Disabled,
    Optional,
    Required,
}

impl TenantMode {
    pub fn name(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Optional => "optional_experimental",
            Self::Required => "required_experimental",
        }
    }

    pub async fn configured<X: Deed>(transaction: X) -> Result<Self, Fault> {
        let mode = transaction.property(TENANT_MODE).await?;
        Ok(Self::stored(mode.as_ref()))
    }

    fn stored(value: Option<&Bytes>) -> Self {
        let number = value
            .and_then(|value| std::str::from_utf8(value).ok())
            .and_then(|text| text.trim_ascii_start().parse::<i32>().ok());
        match number {
            Some(1) => Self::Optional,
            Some(2) => Self::Required,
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

pub async fn kind_of<X: Deed>(transaction: &X) -> Result<ClusterKind, Fault> {
    let registration = registered(transaction).await?;
    Ok(registration.map_or(ClusterKind::Standalone, |registration| registration.kind))
}

pub async fn confirm_kind<X: Deed>(transaction: X, expected: ClusterKind) -> Result<(), Fault> {
    let mode = transaction.defer(TENANT_MODE);
    let kind = kind_of(&transaction).await?;
    let mode = TenantMode::stored(mode().await?.as_ref());
    match (kind == expected, kind, mode) {
        (false, ..) => Err(ErrorCode::INVALID_METACLUSTER_OPERATION),
        (true, ClusterKind::Standalone, TenantMode::Disabled) => Err(ErrorCode::TENANTS_DISABLED),
        (true, ..) => Ok(()),
    }
    .map_err(Fault::genuine)
}
