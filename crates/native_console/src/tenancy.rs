use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_backup::uid::Uid;
use crustacean_console::{
    commands::{
        metaclusters::{self, Force, Rehearsal},
        tenancy::{self, Access, Listing, Settings, Stage, Subject},
    },
    desk::{Capacity, ClusterKind, ClusterSettings, Reach, Registration, Restored, TenantOrder},
};
use crustacean_core::error::ErrorCode;
use crustacean_metacluster::{
    cluster::{ClusterEntry, ClusterUsage},
    cluster_registration::{Application, ClusterName, Registering},
    cluster_removal::{Notice, Removal, Removing, Rigor, Vantage},
    cluster_restore::{Authority, Effect, Joining, PrefixReuse, Restoration, Restoring},
    configuration::{Change, configure},
    creation::{Creating, Placement, Terms},
    directory::{
        Capacity as Room, Extract, Sieve, clusters, list_clusters, list_names, list_tenants,
    },
    foundation::{Charter, ModeCheck, Verdict, dissolve, found},
    groups::CapacityRule,
    ledger::Ledger,
    removal::remove,
    renaming::rename,
    search::{cluster, find_cluster},
    tenant::{AssignedTenant, Global, Setting, TenantState},
};
use crustacean_native_database::transaction::NativeTransaction;
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use crustacean_tenancy::{
    book::{Book, Handle, Local, Span},
    configuration::change_lock,
    creation::IdPrefix,
    entry::{Latch, LockWish, TenantEntry},
    lookup::find_tenant,
    registration::{ClusterKind as Kind, Registration as Known, RegistrationEntry},
    renaming::Renaming,
    stored::stored,
};
use crustacean_wire::uid::Uid as WireId;
use futures::FutureExt;

use crate::{estate::Estate, portraits};

const REMOVAL_BATCH: usize = 10_000;
const REMOVAL_PATIENCE: f64 = 15.0;
const UNASSIGNED: i64 = -1;
const CLUSTER: &[u8] = b"assigned_cluster";
const LAST_NAME: &[u8] = b"\xff";

const FULL: &str = "a listing asks for a countable number of rows";

fn text(text: &[u8]) -> Bytes {
    Bytes::copy_from_slice(text)
}

fn wire_id(Uid([first, second]): Uid) -> WireId {
    WireId { first, second }
}

fn count(number: i32) -> Result<usize, Fault> {
    usize::try_from(number).map_err(|_| Fault::violated(FULL))
}

fn latch(access: Access) -> Latch {
    match access {
        Access::Open => Latch::Unlocked,
        Access::Reading => Latch::ReadOnly,
        Access::Closed => Latch::Locked,
    }
}

fn state(stage: Stage) -> TenantState {
    match stage {
        Stage::Registering => TenantState::Registering,
        Stage::Ready => TenantState::Ready,
        Stage::Removing => TenantState::Removing,
        Stage::Updating => TenantState::UpdatingConfiguration,
        Stage::Renaming => TenantState::Renaming,
        Stage::Error => TenantState::Failed,
    }
}

fn settings(settings: &Settings) -> Vec<Setting> {
    let settings = settings.iter().map(|(name, value)| Setting {
        name: name.clone(),
        value: value.clone(),
    });
    settings.collect()
}

fn newcomer(name: &[u8]) -> AssignedTenant {
    AssignedTenant {
        id: UNASSIGNED,
        name: text(name),
        state: TenantState::Registering,
        latch: Latch::Unlocked,
        holder: None,
        group: None,
        cluster: Bytes::new(),
        revision: 0,
        destination: None,
        error: Bytes::new(),
    }
}

fn creating(estate: Estate, name: &[u8], wanted: &Settings) -> Result<Creating<Estate>, Fault> {
    let placement = match wanted.contains_key(CLUSTER) {
        true => Placement::Requested,
        false => Placement::Automatic,
    };
    let host = estate.host().clone();
    let entry = settings(wanted)
        .into_iter()
        .try_fold(newcomer(name), |entry, setting| {
            entry.configured(&host, setting)
        })?;
    let tuning = estate.tuning();
    let terms = Terms {
        limits: tuning.tenant_limits(),
        candidates: tuning.clusters.candidates,
        first_choice_delay: tuning.clusters.first_choice_delay,
        availability_timeout: tuning.clusters.availability_timeout,
    };
    Ok(Creating::new(estate, entry, placement, terms))
}

pub fn order(estate: Estate, order: &TenantOrder<'_>) -> Operation<()> {
    let limits = estate.tuning().tenant_limits();
    match *order {
        TenantOrder::Create { name, settings } => {
            let creating = creating(estate, name, settings);
            async move { creating?.run().await }.boxed_local()
        }
        TenantOrder::Delete { name } => {
            remove(estate, Handle::Name(text(name)), limits).boxed_local()
        }
        TenantOrder::DeleteId(id) => remove(estate, Handle::Id(id), limits).boxed_local(),
        TenantOrder::Configure {
            name,
            settings: wanted,
            room,
        } => {
            let change = Change::Settings {
                settings: settings(wanted),
                rule: match room {
                    tenancy::Room::Respected => CapacityRule::Binding,
                    tenancy::Room::Ignored => CapacityRule::Waived,
                },
            };
            configure(estate, text(name), change).boxed_local()
        }
        TenantOrder::Rename { name, new } => {
            let renaming = Renaming {
                from: text(name),
                to: text(new),
            };
            rename(estate, renaming, limits).boxed_local()
        }
        TenantOrder::Lock { name, access, id } => {
            let wish = LockWish {
                latch: latch(access),
                id: wire_id(id),
            };
            configure(estate, text(name), Change::Lock(wish)).boxed_local()
        }
    }
}

pub async fn list(transaction: NativeTransaction, wanted: Listing) -> Result<Vec<Bytes>, Fault> {
    let extract = Extract {
        begin: wanted.begin,
        end: wanted.end,
        rows: count(wanted.count)?,
        skipped: count(wanted.skipped)?,
    };
    match wanted.stages.is_empty() {
        true => {
            let listed = list_names(transaction, extract).await?;
            Ok(listed.into_iter().map(|tenant| tenant.name).collect())
        }
        false => {
            let sieve = Sieve::Stages(wanted.stages.into_iter().map(state).collect());
            let listed = list_tenants(transaction, extract, sieve).await?;
            Ok(listed.into_iter().map(|tenant| tenant.name).collect())
        }
    }
}

pub fn handle(subject: Subject<'_>) -> Handle {
    match subject {
        Subject::Name(name) => Handle::Name(text(name)),
        Subject::Id(id) => Handle::Id(id),
    }
}

pub async fn describe(
    transaction: NativeTransaction,
    kind: ClusterKind,
    handle: Handle,
) -> Result<Bytes, Fault> {
    match kind {
        ClusterKind::Management => {
            let tenant = Book::<_, Global>::of(&transaction).certain(handle).await?;
            Ok(portraits::assigned(&tenant))
        }
        ClusterKind::Standalone | ClusterKind::Data => {
            let tenant = Book::<_, Local>::of(&transaction).certain(handle).await?;
            Ok(portraits::tenant(&tenant))
        }
    }
}

pub async fn lock(
    transaction: NativeTransaction,
    tenant: i64,
    access: Access,
    id: Uid,
) -> Result<(), Fault> {
    let wish = LockWish {
        latch: latch(access),
        id: wire_id(id),
    };
    change_lock(transaction, tenant, wish).await
}

pub async fn groups(
    transaction: NativeTransaction,
    kind: ClusterKind,
    wanted: Listing,
) -> Result<Vec<Bytes>, Fault> {
    let span = Span {
        begin: wanted.begin,
        end: wanted.end,
        rows: count(wanted.count)?,
    };
    match kind {
        ClusterKind::Management => {
            let groups = Book::<_, Global>::of(&transaction).groups(&span).await?;
            Ok(groups.into_iter().map(|group| group.name).collect())
        }
        ClusterKind::Standalone | ClusterKind::Data => {
            let groups = Book::<_, Local>::of(&transaction).groups(&span).await?;
            Ok(groups.into_iter().map(|group| group.name).collect())
        }
    }
}

pub async fn group(
    transaction: NativeTransaction,
    kind: ClusterKind,
    name: Bytes,
) -> Result<Option<Bytes>, Fault> {
    match kind {
        ClusterKind::Management => {
            let book = Book::<_, Global>::of(&transaction);
            let group = book.known_group(&name).await?;
            Ok(group.as_ref().map(portraits::assigned_group))
        }
        ClusterKind::Standalone | ClusterKind::Data => {
            let book = Book::<_, Local>::of(&transaction);
            let group = book.known_group(&name).await?;
            Ok(group.map(|_| portraits::group()))
        }
    }
}

pub async fn find(
    transaction: NativeTransaction,
    name: Bytes,
) -> Result<Option<TenantEntry>, Fault> {
    find_tenant::<_, Local>(transaction, Handle::Name(name)).await
}

pub fn registration(written: &[u8]) -> Result<Registration, Fault> {
    let entry: RegistrationEntry = stored(&text(written))?;
    let known = Known::try_from(entry)?;
    Ok(Registration {
        kind: match known.kind {
            Kind::Standalone => ClusterKind::Standalone,
            Kind::Management => ClusterKind::Management,
            Kind::Data => ClusterKind::Data,
        },
        metacluster: known.metacluster_name,
        cluster: known.name,
    })
}

pub async fn create_metacluster(
    estate: Estate,
    name: Bytes,
    prefix: i64,
) -> Result<Option<Bytes>, Fault> {
    let charter = Charter {
        prefix: IdPrefix::new(prefix)?,
        name: ClusterName::new(name)?,
        mode_check: ModeCheck::Required,
    };
    Ok(match found(estate, charter).await? {
        Verdict::Founded => None,
        Verdict::Refused(complaint) => Some(complaint.into()),
    })
}

pub async fn decommission(estate: Estate) -> Result<(), Fault> {
    dissolve(estate).await
}

pub fn register(estate: Estate, name: &[u8], settings: &ClusterSettings<'_>) -> Operation<()> {
    let connection = settings.connection.unwrap_or_default();
    let (name, connection) = (text(name), text(connection));
    let capacity = ClusterUsage {
        tenant_groups: settings.groups.unwrap_or_default(),
    };
    async move {
        let application = Application {
            name: ClusterName::new(name)?,
            connection,
            capacity,
        };
        let registering = Registering::new(estate, application, REMOVAL_BATCH);
        registering.run().await
    }
    .boxed_local()
}

pub async fn remove_cluster(
    estate: Estate,
    name: Bytes,
    kind: ClusterKind,
    force: Force,
) -> Result<Reach, Fault> {
    let removal = Removal {
        name,
        rigor: match force {
            Force::Never => Rigor::Careful,
            Force::Always => Rigor::Forced,
        },
        patience: REMOVAL_PATIENCE,
        batch: REMOVAL_BATCH,
        suspect: None,
    };
    let vantage = match kind {
        ClusterKind::Data => Vantage::Data,
        ClusterKind::Standalone | ClusterKind::Management => Vantage::Management,
    };
    let notice = Removing::new(estate, removal).run(vantage).await?;
    Ok(match notice {
        Notice::Delivered => Reach::Everywhere,
        Notice::Undelivered => Reach::ManagementOnly,
    })
}

pub fn restore(estate: Estate, wanted: &metaclusters::Restoration<'_>) -> Operation<Restored> {
    let messages: Rc<RefCell<Vec<Bytes>>> = Rc::default();
    let restoration = Restoration {
        name: text(wanted.name),
        connection: text(wanted.connection),
        authority: match wanted.authority {
            metaclusters::Authority::DataCluster => Authority::DataCluster,
            metaclusters::Authority::ManagementCluster => Authority::ManagementCluster,
        },
        effect: match wanted.rehearsal {
            Rehearsal::Real => Effect::Applied,
            Rehearsal::Dry => Effect::Rehearsed,
        },
        joining: match wanted.joining {
            Force::Never => Joining::Matching,
            Force::Always => Joining::Forced,
        },
        reuse: match wanted.reuse {
            Force::Never => PrefixReuse::Refused,
            Force::Always => PrefixReuse::Forced,
        },
        batch: estate.tuning().clusters.restored_at_once,
        limits: estate.tuning().tenant_limits(),
    };
    let told = messages.clone();
    let tell = move |message: &str| told.borrow_mut().push(text(message.as_bytes()));
    async move {
        let outcome = Restoring::new(estate, restoration, tell).run().await;
        Ok(Restored {
            outcome,
            messages: messages.take(),
        })
    }
    .boxed_local()
}

pub fn configure_cluster(
    transaction: NativeTransaction,
    name: &[u8],
    settings: &ClusterSettings<'_>,
) -> Operation<()> {
    let (name, connection) = (text(name), settings.connection.map(text));
    let groups = settings.groups;
    async move {
        let known = cluster(transaction.clone(), name.clone()).await?;
        let ledger = Ledger(&transaction);
        if let Some(tenant_groups) = groups {
            let updated = ClusterEntry {
                capacity: ClusterUsage { tenant_groups },
                ..known.entry.clone()
            };
            ledger.revise(&name, &known.entry, &updated)?;
        }
        connection.map_or(Ok(()), |connection| ledger.connect(&name, &connection))
    }
    .boxed_local()
}

pub async fn cluster_names(
    transaction: NativeTransaction,
    begin: Bytes,
    end: Bytes,
    rows: i32,
) -> Result<Vec<Bytes>, Fault> {
    let rows = count(rows)?;
    let listed = list_clusters(transaction, Span { begin, end, rows }).await?;
    Ok(listed.into_iter().map(|cluster| cluster.name).collect())
}

pub async fn describe_cluster(transaction: NativeTransaction, name: Bytes) -> Result<Bytes, Fault> {
    let found = find_cluster(transaction, name).await?;
    let known = found.ok_or(Fault::genuine(ErrorCode::CLUSTER_NOT_FOUND))?;
    portraits::cluster(&known)
}

pub async fn capacity(transaction: NativeTransaction) -> Result<Capacity, Fault> {
    let span = Span {
        begin: Bytes::new(),
        end: Bytes::from_static(LAST_NAME),
        rows: transaction.database().tuning().clusters.most,
    };
    let known: Room = clusters(transaction, span).await?.into_iter().collect();
    Ok(Capacity {
        clusters: known.clusters,
        groups: known.groups,
        allocated: known.allocated,
    })
}
