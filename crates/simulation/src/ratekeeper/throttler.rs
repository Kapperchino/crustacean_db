use crustacean_exported::exported;
use std::{ffi::c_void, rc::Rc};

use crustacean_ratekeeper::{
    counter::BusyTag,
    ledger::TagQuota,
    limit::TagLimit,
    quota_throttler::QuotaThrottler,
    quotas::{QuotaKnobs, Quotas},
    throttler::{Census, StorageLoad},
    uid::Uid,
};

use super::{
    cluster::{FlowCluster, RawDatabase},
    tag::{RawBusyTag, RawTag},
};
use crate::{flow::RawCompletion, host::FlowHost, memory::Items};

type Throttler = crustacean_ratekeeper::throttler::Throttler<FlowHost, FlowCluster>;

#[repr(C)]
pub struct RawStorageLoad {
    id: Uid,
    zone: Items<u8>,
    has_zone: i32,
    has_ratio: i32,
    ratio: f64,
    queue: i64,
    lag: i64,
    reads: Items<RawBusyTag>,
    writes: Items<RawBusyTag>,
}

#[repr(C)]
pub struct LimitVisitor {
    context: *mut c_void,
    visit: extern "C-unwind" fn(*mut c_void, RawTag, urgency: i32, TagLimit),
}

#[repr(C)]
pub struct RateVisitor {
    context: *mut c_void,
    visit: extern "C-unwind" fn(*mut c_void, RawTag, rate: f64),
}

fn shared(throttler: Throttler) -> *mut Rc<Throttler> {
    Box::into_raw(Box::new(Rc::new(throttler)))
}

#[exported]
pub extern "C-unwind" fn crustacean_rate_throttler_open_quotas(
    first: u64,
    second: u64,
    database: *mut RawDatabase,
    knobs: &QuotaKnobs,
    spared_zones: i32,
) -> *mut Rc<Throttler> {
    let host = FlowHost {
        id: [first, second],
    };
    let cluster = FlowCluster::owning(database);
    let quotas = Quotas::new(host.clone(), *knobs, spared_zones as usize);
    shared(Throttler::Quotas(QuotaThrottler::new(
        host, cluster, quotas,
    )))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_rate_throttler_close(throttler: *mut Rc<Throttler>) {
    drop(unsafe { Box::from_raw(throttler) });
}

#[exported]
pub extern "C-unwind" fn crustacean_rate_throttler_monitor(
    throttler: &Rc<Throttler>,
    completion: RawCompletion,
) -> u64 {
    let throttler = throttler.clone();
    completion.run(async move { throttler.monitor().await })
}

#[exported]
pub extern "C-unwind" fn crustacean_rate_throttler_revision(throttler: &Rc<Throttler>) -> u64 {
    throttler.revision()
}

#[exported]
pub extern "C-unwind" fn crustacean_rate_throttler_census(throttler: &Rc<Throttler>) -> Census {
    throttler.census()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_rate_throttler_add_requests(
    throttler: &Rc<Throttler>,
    tag: RawTag,
    count: i32,
) {
    throttler.add_requests(&unsafe { tag.name() }.to_tag(), count);
}

#[exported]
pub extern "C-unwind" fn crustacean_rate_throttler_client_limits(
    throttler: &Rc<Throttler>,
    visitor: LimitVisitor,
) {
    throttler.client_limits().iter().for_each(|client| {
        client.limits.iter().for_each(|(urgency, limit)| {
            let tag = RawTag::from(&client.tag);
            (visitor.visit)(visitor.context, tag, *urgency as i32, *limit);
        });
    });
}

#[exported]
pub extern "C-unwind" fn crustacean_rate_throttler_proxy_rates(
    throttler: &Rc<Throttler>,
    proxies: i32,
    visitor: RateVisitor,
) {
    throttler
        .proxy_rates(proxies)
        .iter()
        .flatten()
        .for_each(|quota| {
            (visitor.visit)(visitor.context, RawTag::from(&quota.tag), quota.rate);
        });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_rate_throttler_observe(
    throttler: &Rc<Throttler>,
    load: &RawStorageLoad,
    completion: RawCompletion,
) -> u64 {
    let zone = (load.has_zone != 0).then(|| unsafe { load.zone.to_bytes() });
    let [reads, writes] = [&load.reads, &load.writes].map(|busy| {
        unsafe { busy.as_slice() }
            .iter()
            .map(|busy| unsafe { busy.to_busy_tag() })
            .collect::<Vec<BusyTag>>()
    });
    let observed = throttler.observe(&StorageLoad {
        id: load.id,
        zone: zone.as_ref(),
        queue: load.queue,
        lag: load.lag,
        sustainable: (load.has_ratio != 0).then_some(load.ratio),
        reads: &reads,
        writes: &writes,
    });
    completion.run(async move { observed?.await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_rate_quotas_set(
    throttler: &Rc<Throttler>,
    tag: RawTag,
    quota: Option<&TagQuota>,
) {
    let tag = unsafe { tag.name() }.to_tag();
    quotas(throttler)
        .quotas_mut()
        .set_quota(&tag, quota.copied());
}

#[exported]
pub extern "C-unwind" fn crustacean_rate_quotas_forget_idle_tags(throttler: &Rc<Throttler>) {
    quotas(throttler).quotas_mut().forget_idle_tags();
}

#[exported]
pub extern "C-unwind" fn crustacean_rate_quotas_tracked(throttler: &Rc<Throttler>) -> u32 {
    quotas(throttler).quotas().tracked() as u32
}

fn quotas(throttler: &Throttler) -> &QuotaThrottler<FlowHost, FlowCluster> {
    match throttler {
        Throttler::Quotas(quotas) => quotas,
        Throttler::Tags(_) => panic!("the throttler enforces quotas"),
    }
}
