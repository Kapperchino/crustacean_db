use bytes::Bytes;
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    promise::Promised,
};
use futures::{
    FutureExt,
    future::{Either, select},
};

use crate::{
    proxy::{Meter, Proxy, Tuning, since},
    queries::{Question, Rules, Service, Trouble},
};

pub trait TenantQuery: Question {
    fn name(&self) -> Bytes;
    fn since(&self) -> Option<Version>;
    fn answer(self, id: i64);
}

pub trait TenantDesk: Proxy {
    type Query: TenantQuery;

    fn next_tenant_query(&self) -> Operation<Self::Query>;
}

pub struct TenantIdService;

enum Finding {
    Id(i64),
    Unknown(Bytes),
    TooEarly,
}

async fn find<P: TenantDesk>(proxy: &P, query: &P::Query) -> Result<Finding, Fault> {
    proxy.ready().await?;
    let host = proxy.host();
    host.pause(0.0, Priority::DEFAULT_ENDPOINT).await?;
    let since = since(proxy, query.since());
    let patience = match since > proxy.last_assigned().next() {
        true => host.pause(proxy.tuning().longest_wait, Priority::DEFAULT_DELAY),
        false => Promised::never().boxed_local(),
    };
    if since > proxy.version() {
        proxy.request_commit();
    }
    match select(proxy.reached(since), patience).await {
        Either::Right((elapsed, _)) => elapsed.map(|()| Finding::TooEarly),
        Either::Left((reached, _)) => reached.map(|()| {
            let name = query.name();
            proxy
                .consult(|catalog| catalog.tenants.id(&name))
                .map_or(Finding::Unknown(name), Finding::Id)
        }),
    }
}

async fn answer<P: TenantDesk>(proxy: P, query: P::Query) -> Result<(), Fault> {
    match find(&proxy, &query).await? {
        Finding::Id(id) => query.answer(id),
        Finding::TooEarly => {
            query.refuse(Fault::genuine(ErrorCode::FUTURE_VERSION));
            proxy.count(Meter::TenantsRefused);
        }
        Finding::Unknown(name) => {
            proxy.host().report(
                Event::new(Severity::Warning, c"CommitProxyTenantNotFound")
                    .detail(c"TenantName", name),
            );
            proxy.count(Meter::TenantsRefused);
            query.refuse(Fault::genuine(ErrorCode::TENANT_NOT_FOUND));
        }
    }
    proxy.count(Meter::TenantsAnswered);
    Ok(())
}

impl<P: TenantDesk> Service<P> for TenantIdService {
    type Question = P::Query;

    const RULES: Rules = Rules {
        asked: Meter::TenantsAsked,
        answered: Meter::TenantsAnswered,
        refused: Meter::TenantsRefused,
        trouble: Trouble::WhileUnhurried,
        line: 2662,
        probability: 0.0001,
        overflow: c"ProxyGetTenantRequestThresholdExceeded",
        reporter: Reporter::Nobody,
    };

    fn capacity(tuning: &Tuning) -> i64 {
        tuning.tenants_waiting
    }

    fn next(proxy: &P) -> Operation<P::Query> {
        proxy.next_tenant_query()
    }

    fn answer(proxy: P, query: P::Query) -> Operation<()> {
        answer(proxy, query).boxed_local()
    }
}
