use std::ffi::CStr;

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::{Event, Repetition, Reporter, Severity},
    fault::Fault,
    host::Host,
};

use crate::{
    batcher::Position,
    batching::BatchDesk,
    proxy::Meter,
    queries::Question,
    scope::{Breach, Scope},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Quotas {
    Ignored,
    Enforced,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Bound,
    Exempt,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Occupant<'a> {
    pub tenant: i64,
    pub prefix: &'a [u8],
}

pub trait CommitQuery: Question {
    fn bytes(&self) -> i64;
    fn position(&self) -> Position;
    fn standing(&self) -> Standing;
    fn client(&self) -> Bytes;
    fn occupant(&self) -> Option<Occupant<'_>>;
    fn breach(&self, scope: Scope<'_>) -> Option<Breach<'_>>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Admission {
    pub memory: i64,
    pub warning: i64,
    pub quotas: Quotas,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Refusal {
    MemoryExhausted,
    TenantLeft,
    QuotaExceeded,
}

impl Refusal {
    fn code(self) -> ErrorCode {
        match self {
            Self::MemoryExhausted => ErrorCode::COMMIT_PROXY_MEMORY_LIMIT_EXCEEDED,
            Self::TenantLeft => ErrorCode::ILLEGAL_TENANT_ACCESS,
            Self::QuotaExceeded => ErrorCode::STORAGE_QUOTA_EXCEEDED,
        }
    }
}

fn alarm(kind: &'static CStr) -> Event {
    Event::new(Severity::Alarm, kind).by(Reporter::Nobody)
}

fn told(breach: Breach, occupant: Occupant) -> Event {
    let about = |kind| {
        alarm(kind)
            .detail(c"Tenant", occupant.tenant)
            .detail(c"Prefix", occupant.prefix)
    };
    let rarely = |kind| about(kind).repeated(Repetition::OncePerMinute);
    match breach {
        Breach::Key(key) => about(c"TenantPrefixMismatch").detail(c"Key", key),
        Breach::ClearEnd(key) => rarely(c"TenantClearRangePrefixMismatch").detail(c"Key", key),
        Breach::Stamp { key, offset } => rarely(c"TenantVersionstampInvalidOffset")
            .detail(c"Key", key)
            .detail(c"Offset", i64::from(offset)),
        Breach::Read(keys) => rarely(c"TenantReadConflictPrefixMismatch")
            .detail(c"BeginKey", keys.begin())
            .detail(c"EndKey", keys.end()),
        Breach::Write(keys) => rarely(c"TenantWriteConflictPrefixMismatch")
            .detail(c"BeginKey", keys.begin())
            .detail(c"EndKey", keys.end()),
    }
}

impl Admission {
    pub fn admit<P: BatchDesk>(&self, proxy: &P, query: P::Query) -> Option<P::Query> {
        match self.refusal(proxy, &query) {
            None => Some(query),
            Some(refusal) => {
                self.refuse(proxy, query, refusal);
                None
            }
        }
    }

    fn refusal<P: BatchDesk>(&self, proxy: &P, query: &P::Query) -> Option<Refusal> {
        let bytes = query.bytes();
        Some(Refusal::MemoryExhausted)
            .filter(|_| proxy.held_bytes() + bytes > self.memory)
            .or_else(|| {
                self.warn(proxy, query, bytes);
                self.trespass(proxy, query)
            })
            .or_else(|| self.excess(proxy, query))
    }

    fn warn<P: BatchDesk>(&self, proxy: &P, query: &P::Query, bytes: i64) {
        Some(bytes)
            .filter(|bytes| *bytes > self.warning)
            .into_iter()
            .for_each(|bytes| {
                proxy.host().report(
                    Event::new(Severity::Warning, c"LargeTransaction")
                        .by(Reporter::Nobody)
                        .once_per_second()
                        .detail(c"Size", bytes)
                        .detail(c"Client", query.client()),
                );
            });
    }

    fn trespass<P: BatchDesk>(&self, proxy: &P, query: &P::Query) -> Option<Refusal> {
        let occupant = query.occupant()?;
        let breach = query.breach(Scope::new(occupant.prefix))?;
        proxy.host().report(told(breach, occupant));
        Some(Refusal::TenantLeft)
    }

    fn excess<P: BatchDesk>(&self, proxy: &P, query: &P::Query) -> Option<Refusal> {
        match (self.quotas, query.standing()) {
            (Quotas::Enforced, Standing::Bound) => query
                .occupant()
                .filter(|occupant| proxy.books().over_quota.borrow().contains(&occupant.tenant))
                .map(|_| Refusal::QuotaExceeded),
            (Quotas::Ignored, _) | (_, Standing::Exempt) => None,
        }
    }

    fn refuse<P: BatchDesk>(&self, proxy: &P, query: P::Query, refusal: Refusal) {
        match refusal {
            Refusal::MemoryExhausted | Refusal::TenantLeft => {
                proxy.count(Meter::TransactionsRefused);
            }
            Refusal::QuotaExceeded => {}
        }
        query.refuse(Fault::genuine(refusal.code()));
        match refusal {
            Refusal::MemoryExhausted => proxy.host().report(
                alarm(c"ProxyCommitBatchMemoryThresholdExceeded")
                    .repeated(Repetition::OncePerMinute)
                    .detail(c"MemBytesCount", proxy.held_bytes())
                    .detail(c"MemLimit", self.memory),
            ),
            Refusal::TenantLeft | Refusal::QuotaExceeded => {}
        }
    }
}
