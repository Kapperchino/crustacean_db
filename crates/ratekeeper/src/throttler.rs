use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    promise::Promised,
};
use futures::FutureExt;

use crate::{
    cluster::Cluster, counter::BusyTag, gate::Quota, limit::ClientLimits,
    quota_throttler::QuotaThrottler, tag::Tag, tag_throttler::TagThrottler, throttles::Automation,
    uid::Uid,
};

#[derive(Clone, Copy, Debug)]
pub struct StorageLoad<'a> {
    pub id: Uid,
    pub zone: Option<&'a Bytes>,
    pub queue: i64,
    pub lag: i64,
    pub sustainable: Option<f64>,
    pub reads: &'a [BusyTag],
    pub writes: &'a [BusyTag],
}

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct Census {
    pub automatic: i64,
    pub busy_reads: u32,
    pub busy_writes: u32,
    pub manual: i64,
    pub automation: Automation,
}

pub enum Throttler<H, C> {
    Tags(TagThrottler<H, C>),
    Quotas(QuotaThrottler<H, C>),
}

impl<H: Host, C: Cluster> Throttler<H, C> {
    pub async fn monitor(&self) -> Result<(), Fault> {
        match self {
            Self::Tags(tags) => tags.monitor().await,
            Self::Quotas(quotas) => quotas.monitor().await,
        }
    }

    pub async fn expire(&self) -> Result<(), Fault> {
        match self {
            Self::Tags(tags) => tags.expire().await,
            Self::Quotas(_) => Promised::never().await,
        }
    }

    pub fn revision(&self) -> u64 {
        match self {
            Self::Tags(tags) => tags.revision(),
            Self::Quotas(quotas) => quotas.quotas().revision(),
        }
    }

    pub fn census(&self) -> Census {
        match self {
            Self::Tags(tags) => Census {
                automatic: tags.automatic_count() as i64,
                busy_reads: 0,
                busy_writes: 0,
                manual: tags.manual_count() as i64,
                automation: tags.automation(),
            },
            Self::Quotas(quotas) => Census {
                automatic: quotas.quotas().limited() as i64,
                busy_reads: quotas.quotas().busy_tags(),
                busy_writes: quotas.quotas().busy_tags(),
                manual: 0,
                automation: Automation::Enabled,
            },
        }
    }

    pub fn add_requests(&self, tag: &Tag, count: i32) {
        match self {
            Self::Tags(tags) => tags.add_requests(tag, count),
            Self::Quotas(quotas) => quotas.quotas_mut().add_requests(tag, count),
        }
    }

    pub fn client_limits(&self) -> Vec<ClientLimits> {
        match self {
            Self::Tags(tags) => tags.client_limits(),
            Self::Quotas(quotas) => quotas.quotas_mut().client_limits(),
        }
    }

    pub fn proxy_rates(&self, proxies: i32) -> Result<Vec<Quota>, Fault> {
        match self {
            Self::Tags(_) => Err(Fault::genuine(ErrorCode::NOT_IMPLEMENTED)),
            Self::Quotas(quotas) => Ok(quotas.quotas_mut().proxy_rates(proxies)),
        }
    }

    pub fn observe(&self, load: &StorageLoad<'_>) -> Result<Operation<()>, Fault> {
        match self {
            Self::Tags(tags) => tags.observe(load),
            Self::Quotas(quotas) => {
                quotas.quotas_mut().observe(load);
                Ok(Promised::settled(Ok(())).boxed_local())
            }
        }
    }
}
