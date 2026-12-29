use std::convert::Infallible;

use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Odds, Site},
    priority::Priority,
};

const PATIENCE: f64 = 600.0;
const SHORT_PATIENCE: f64 = 5.0;
const IMPATIENT: Site = Site {
    component: "storage fetch",
    number: 1,
};

pub trait SlowFetch: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn too_long(&self) -> f64;
    fn phase(&self) -> i32;
    fn range(&self) -> KeyRange;
}

pub async fn warn_of_slow_fetch(fetch: impl SlowFetch) -> Result<Infallible, Fault> {
    let host = fetch.host();
    let start = host.now();
    loop {
        let patience = match host.misbehaves(IMPATIENT, Odds::Usual) {
            true => SHORT_PATIENCE,
            false => PATIENCE,
        };
        host.pause(patience, Priority::DEFAULT_DELAY).await?;
        let severity = match patience > fetch.too_long() {
            true => Severity::Alarm,
            false => Severity::Info,
        };
        let range = fetch.range();
        host.report(
            Event::new(severity, c"FetchKeysTooLong")
                .unnamed()
                .detail(c"Duration", host.now() - start)
                .detail(c"Phase", i64::from(fetch.phase()))
                .detail(c"Begin", range.begin())
                .detail(c"End", range.end()),
        );
    }
}
