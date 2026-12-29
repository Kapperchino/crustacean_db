use std::cell::Cell;

use crustacean_core::{
    error::ErrorCode,
    smoother::{greater, lesser},
};
use crustacean_runtime::{fault::Fault, host::Host, priority::Priority};
use futures::future::{Either, select};

use crate::rules::Rules;

const RECENT: f64 = 1.0;

#[derive(Debug, Default)]
#[repr(C)]
pub struct Outage {
    began: Cell<f64>,
    latest: Cell<f64>,
    skipped: Cell<f64>,
}

impl Outage {
    pub fn is_recent(&self, now: f64) -> bool {
        now - self.latest.get() <= RECENT
    }

    fn patience(&self, now: f64, rules: &Rules) -> f64 {
        if now - self.latest.get() > rules.outage_reset {
            self.began.set(now);
        }
        let elapsed = now - self.began.get();
        let is_first = now - self.skipped.get() > rules.outage_skip;
        self.latest.set(now);
        match is_first {
            true => {
                self.skipped.set(now);
                rules.shortest_outage
            }
            false => [
                lesser(elapsed * rules.outage_ratio, rules.longest_outage),
                lesser(elapsed * rules.slow_outage_ratio, rules.longest_slow_outage),
            ]
            .into_iter()
            .fold(rules.shortest_outage, greater),
        }
    }

    pub async fn endure(
        &self,
        host: &impl Host,
        rules: &Rules,
        recovered: impl Future<Output = Result<(), Fault>>,
    ) -> Result<(), Fault> {
        let patience = self.patience(host.now(), rules);
        let elapsed = async { host.pause_about(patience, Priority::DEFAULT_DELAY).await };
        match select(Box::pin(recovered), Box::pin(elapsed)).await {
            Either::Left((recovered, _)) => recovered,
            Either::Right((elapsed, _)) => {
                elapsed.and(Err(Fault::genuine(ErrorCode::ALL_ALTERNATIVES_FAILED)))
            }
        }
    }
}
