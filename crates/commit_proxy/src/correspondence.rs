use std::{collections::HashSet, ffi::CStr};

use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::{
    FutureExt,
    future::{Either, pending, ready, select},
};

use crate::{
    proxy::{Proxy, Tuning},
    uid::Uid,
};

pub trait Peer<P: Proxy>: 'static {
    type Reply: 'static;

    const FOUND: &'static CStr;
    const NAME: &'static CStr;
    const LOST: &'static CStr;

    fn id(proxy: &P) -> Option<Uid>;
    fn ask(proxy: &P) -> Operation<Self::Reply>;
    fn hear(proxy: &P, reply: Self::Reply);
    fn interval(tuning: &Tuning) -> f64;
}

enum Notice<R> {
    Changed,
    Due,
    Heard(R),
}

struct Exchange<R> {
    due: Operation<()>,
    reply: Operation<R>,
}

impl<R: 'static> Exchange<R> {
    fn starting_with(peer: Option<Uid>) -> Self {
        Self {
            due: due_with(peer),
            reply: pending().boxed_local(),
        }
    }

    async fn next(&mut self, changed: Operation<()>) -> Result<Notice<R>, Fault> {
        let expected = select(&mut self.due, &mut self.reply);
        match select(changed, expected).await {
            Either::Left((changed, _)) => changed.map(|()| Notice::Changed),
            Either::Right((Either::Left((due, _)), _)) => due.map(|()| Notice::Due),
            Either::Right((Either::Right((reply, _)), _)) => reply.map(Notice::Heard),
        }
    }
}

fn due_with(peer: Option<Uid>) -> Operation<()> {
    peer.map_or_else(|| pending().boxed_local(), |_| ready(Ok(())).boxed_local())
}

pub async fn correspond<P: Proxy, C: Peer<P>>(proxy: P) -> Result<(), Fault> {
    let host = proxy.host();
    let mut exchange = Exchange::starting_with(C::id(&proxy));
    loop {
        match exchange.next(proxy.changed()).await? {
            Notice::Changed => {
                let peer = C::id(&proxy);
                host.report(match peer {
                    Some(id) => Event::info(C::FOUND).detail(C::NAME, id.abbreviated()),
                    None => Event::info(C::LOST),
                });
                exchange.due = due_with(peer);
            }
            Notice::Due => {
                exchange.due = pending().boxed_local();
                exchange.reply = match C::id(&proxy) {
                    Some(_) => C::ask(&proxy),
                    None => pending().boxed_local(),
                };
            }
            Notice::Heard(reply) => {
                exchange.reply = pending().boxed_local();
                C::hear(&proxy, reply);
                let interval = C::interval(&proxy.tuning());
                exchange.due = host.pause(interval, Priority::DEFAULT_DELAY);
            }
        }
    }
}

pub trait CostDesk: Proxy {
    fn ratekeeper(&self) -> Option<Uid>;
    fn report_costs(&self) -> Operation<()>;
}

pub struct CostReports;

impl<P: CostDesk> Peer<P> for CostReports {
    type Reply = ();

    const FOUND: &'static CStr = c"ProxyRatekeeperChanged";
    const NAME: &'static CStr = c"RKID";
    const LOST: &'static CStr = c"ProxyRatekeeperDied";

    fn id(proxy: &P) -> Option<Uid> {
        proxy.ratekeeper()
    }

    fn ask(proxy: &P) -> Operation<()> {
        proxy.report_costs()
    }

    fn hear(_proxy: &P, (): ()) {}

    fn interval(tuning: &Tuning) -> f64 {
        tuning.cost_report_interval
    }
}

pub trait QuotaDesk: Proxy {
    fn distributor(&self) -> Option<Uid>;
    fn tenants_over_quota(&self) -> Operation<HashSet<i64>>;
}

pub struct QuotaReports;

impl<P: QuotaDesk> Peer<P> for QuotaReports {
    type Reply = HashSet<i64>;

    const FOUND: &'static CStr = c"ServerDBInfoChanged";
    const NAME: &'static CStr = c"DDID";
    const LOST: &'static CStr = c"DataDistributorDied";

    fn id(proxy: &P) -> Option<Uid> {
        proxy.distributor()
    }

    fn ask(proxy: &P) -> Operation<HashSet<i64>> {
        proxy.tenants_over_quota()
    }

    fn hear(proxy: &P, tenants: HashSet<i64>) {
        let count = tenants.len();
        proxy.books().over_quota.replace(tenants);
        proxy.host().report(
            Event::new(Severity::Debug, c"MonitorTenantsOverStorageQuota")
                .by(Reporter::Nobody)
                .detail(c"NumTenants", count),
        );
    }

    fn interval(tuning: &Tuning) -> f64 {
        tuning.quota_interval
    }
}
