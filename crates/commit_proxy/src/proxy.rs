use crustacean_core::version::Version;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
};

use crate::{books::Books, catalog::Catalog, world::World};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum Meter {
    TenantsAsked,
    TenantsAnswered,
    TenantsRefused,
    LocationsAsked,
    LocationsAnswered,
    LocationsRefused,
    GranulesAsked,
    GranulesAnswered,
    GranulesRefused,
    BatchesReceived,
    TransactionsReceived,
    Mutations,
    MutationBytes,
    TransactionsRefused,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Pace {
    Hurried,
    Unhurried,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Burstiness {
    Ignored,
    Logged,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(transparent)]
pub struct Recovery(pub i32);

impl Recovery {
    pub const RECOVERY_TRANSACTION: Self = Self(4);
    pub const ACCEPTING_COMMITS: Self = Self(6);
    pub const ALL_LOGS_RECRUITED: Self = Self(7);
    pub const FULLY_RECOVERED: Self = Self(9);
}

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct Tuning {
    pub tenants_waiting: i64,
    pub locations_waiting: i64,
    pub granules_waiting: i64,
    pub longest_wait: f64,
    pub remote_log_interval: f64,
    pub cost_report_interval: f64,
    pub quota_interval: f64,
    pub idempotency_lifetime: f64,
    pub burstiness_interval: f64,
    pub snapshot_backoff: f64,
    pub distribution_limit: i32,
    pub granule_limit: i32,
    pub snapshot_retries: i32,
    pub restored_rows: i32,
    pub restored_bytes: i32,
    pub burstiness: Burstiness,
}

pub trait Proxy: Clone + 'static {
    type Host: Host;
    type World: World;

    fn host(&self) -> &Self::Host;
    fn tuning(&self) -> Tuning;
    fn pace(&self) -> Pace;
    fn books(&self) -> &Books;
    fn recovery(&self) -> Recovery;
    fn changed(&self) -> Operation<()>;
    fn store(&self) -> Self::World;
    fn consult<T>(&self, read: impl FnOnce(&Catalog<Self::World>) -> T) -> T;
    fn ready(&self) -> Operation<()>;
    fn last_assigned(&self) -> Version;
    fn version(&self) -> Version;
    fn reached(&self, version: Version) -> Operation<()>;
    fn request_commit(&self);
    fn count(&self, meter: Meter);
    fn total(&self, meter: Meter) -> i64;
    fn adopt(&self, work: Operation<()>);
}

pub fn since<P: Proxy>(proxy: &P, asked: Option<Version>) -> Version {
    asked.unwrap_or_else(|| proxy.last_assigned().next())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Membership {
    Member,
    Stranger,
}

enum Standing {
    Known(Membership),
    Undecided(Version),
}

pub struct Guest {
    pub tenant: Option<i64>,
    pub since: Version,
    pub purpose: &'static str,
}

impl Guest {
    pub async fn admitted<P: Proxy>(&self, proxy: &P) -> Result<Membership, Fault> {
        let mut standing = self.standing(proxy);
        while let Standing::Undecided(version) = standing {
            proxy.reached(version.next()).await?;
            standing = self.standing(proxy);
        }
        match standing {
            Standing::Known(membership) => Ok(membership),
            Standing::Undecided(_) => Err(Fault::violated("the tenant is known or not")),
        }
    }

    fn standing<P: Proxy>(&self, proxy: &P) -> Standing {
        let version = proxy.version();
        let missing = self
            .tenant
            .filter(|id| !proxy.consult(|catalog| catalog.tenants.contains(*id)));
        match missing {
            None => Standing::Known(Membership::Member),
            Some(_) if version < self.since => Standing::Undecided(version),
            Some(id) => {
                proxy.host().report(
                    Event::new(Severity::Warning, c"CommitProxyTenantNotFound")
                        .detail(c"Tenant", id)
                        .detail(c"Context", self.purpose),
                );
                Standing::Known(Membership::Stranger)
            }
        }
    }
}
