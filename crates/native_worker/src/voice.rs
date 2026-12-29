use std::ops::Range;

use crustacean_native_network::station::Native;
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
};
use crustacean_wire::uid::Uid;
use futures::future::LocalBoxFuture;

#[derive(Clone)]
pub struct Voice {
    pub host: Native,
    pub id: Uid,
}

impl Host for Voice {
    fn setting(&self) -> Setting {
        self.host.setting()
    }

    fn spawn(&self, task: LocalBoxFuture<'static, ()>) {
        self.host.spawn(task);
    }

    fn now(&self) -> f64 {
        self.host.now()
    }

    fn timer(&self) -> f64 {
        self.host.timer()
    }

    fn priority(&self) -> Priority {
        self.host.priority()
    }

    fn set_priority(&self, priority: Priority) {
        self.host.set_priority(priority);
    }

    fn pause(&self, seconds: f64, priority: Priority) -> Operation<()> {
        self.host.pause(seconds, priority)
    }

    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()> {
        self.host.pause_about(seconds, priority)
    }

    fn hand_over(&self, priority: Priority) -> Operation<()> {
        self.host.hand_over(priority)
    }

    fn give_way(&self, priority: Priority) -> Option<Operation<()>> {
        self.host.give_way(priority)
    }

    fn breathe(&self) -> Option<Operation<()>> {
        self.host.breathe()
    }

    fn is_pressed(&self, priority: Priority) -> bool {
        self.host.is_pressed(priority)
    }

    fn misbehaves(&self, site: Site, odds: Odds) -> bool {
        self.host.misbehaves(site, odds)
    }

    fn scrutinizes(&self) -> bool {
        self.host.scrutinizes()
    }

    fn uniform(&self) -> f64 {
        self.host.uniform()
    }

    fn between(&self, range: Range<i64>) -> i64 {
        self.host.between(range)
    }

    fn skewed(&self, range: Range<i64>) -> i64 {
        self.host.skewed(range)
    }

    fn report(&self, event: Event) {
        self.host.report(match event.reporter {
            Reporter::Host => event.about([self.id.first, self.id.second]),
            Reporter::Nobody | Reporter::Entity(_) => event,
        });
    }

    fn notices(&self, severity: Severity) -> bool {
        self.host.notices(severity)
    }
}
