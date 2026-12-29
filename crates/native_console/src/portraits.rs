use bytes::Bytes;
use crustacean_encryption::json::Json;
use crustacean_metacluster::{
    cluster::{ClusterState, ClusterUsage, DataCluster},
    tenant::{AssignedGroup, AssignedTenant, TenantState},
};
use crustacean_runtime::fault::Fault;
use crustacean_special_keys::tenants::{binary, portrait};
use crustacean_tenancy::entry::TenantEntry;

fn text(text: &str) -> Json {
    Json::Text(text.as_bytes().to_vec())
}

fn stage(state: TenantState) -> &'static str {
    match state {
        TenantState::Registering => "registering",
        TenantState::Ready => "ready",
        TenantState::Removing => "removing",
        TenantState::UpdatingConfiguration => "updating configuration",
        TenantState::Renaming => "renaming",
        TenantState::Failed => "error",
    }
}

fn condition(state: ClusterState) -> &'static str {
    match state {
        ClusterState::Registering => "registering",
        ClusterState::Ready => "ready",
        ClusterState::Removing => "removing",
        ClusterState::Restoring => "restoring",
    }
}

fn usage(usage: &ClusterUsage) -> Json {
    let groups = Json::Integer(usage.tenant_groups.into());
    Json::object([("num_tenant_groups", groups)])
}

pub fn tenant(tenant: &TenantEntry) -> Bytes {
    portrait(tenant).to_bytes().into()
}

pub fn assigned(tenant: &AssignedTenant) -> Bytes {
    let (destination, error) = match tenant.state {
        TenantState::Renaming => (tenant.destination.as_deref().map(binary), None),
        TenantState::Failed => (None, Some(Json::Text(tenant.error.to_vec()))),
        _ => (None, None),
    };
    portrait(&tenant.local())
        .with("assigned_cluster", Some(binary(&tenant.cluster)))
        .with("error", error)
        .with("rename_destination", destination)
        .with("tenant_state", Some(text(stage(tenant.state))))
        .sorted()
        .to_bytes()
        .into()
}

pub fn group() -> Bytes {
    Json::object([]).to_bytes().into()
}

pub fn assigned_group(group: &AssignedGroup) -> Bytes {
    let cluster = binary(&group.cluster);
    Json::object([("assigned_cluster", cluster)])
        .to_bytes()
        .into()
}

pub fn cluster(cluster: &DataCluster) -> Result<Bytes, Fault> {
    let entry = &cluster.entry;
    let state = ClusterState::of_number(entry.state)?;
    let document = Json::object([
        ("allocated", usage(&entry.allocated)),
        ("capacity", usage(&entry.capacity)),
        ("cluster_state", text(condition(state))),
        ("connection_string", Json::Text(cluster.connection.to_vec())),
        ("id", text(&entry.id.to_string())),
    ]);
    Ok(document.to_bytes().into())
}
