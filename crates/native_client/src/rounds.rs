use std::convert::Infallible;

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::TryFutureExt;

use crate::race::first;

pub trait Rounds: Host {
    fn log(&self, elapsed: f64);
}

async fn walk(
    host: &impl Host,
    interval: f64,
    mut visit: impl FnMut(f64),
) -> Result<Infallible, Fault> {
    loop {
        host.pause(interval, Priority::FLUSH_TRACE).await?;
        visit(host.now());
    }
}

pub async fn patrol(rounds: impl Rounds, interval: f64) -> Result<(), Fault> {
    let mut latest = None;
    let visit = |now: f64| {
        rounds.log(latest.replace(now).map_or(0.0, |then| now - then));
    };
    walk(&rounds, interval, visit)
        .await
        .map(|never| match never {})
}

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct Spell {
    pub total: f64,
    pub longest: f64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Saturation {
    pub start: f64,
    pub full: f64,
}

const NARROWEST: f64 = 1e-6;

impl Saturation {
    fn burstiness(self, longest: f64) -> f64 {
        let is_measured = self.start >= 0.0 && self.full >= self.start;
        match is_measured {
            false => 0.0,
            true => {
                let excess = (longest - self.start).max(0.0);
                (excess / (self.full - self.start).max(NARROWEST)).min(1.0)
            }
        }
    }
}

pub fn busyness(elapsed: f64, spell: Spell, saturation: Saturation) -> f64 {
    let share = elapsed.min(spell.total) / elapsed;
    share.max(saturation.burstiness(spell.longest))
}

pub trait Gauge: Host {
    fn spell(&self) -> Spell;
    fn settle(&self, busyness: f64);
}

pub async fn measure(
    gauge: impl Gauge,
    interval: f64,
    saturation: Saturation,
) -> Result<(), Fault> {
    let mut before = gauge.now();
    let visit = |now: f64| {
        gauge.settle(busyness(now - before, gauge.spell(), saturation));
        before = now;
    };
    walk(&gauge, interval, visit)
        .await
        .map(|never| match never {})
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Generation {
    Same,
    Provisional,
    Recovered,
}

pub trait Lookout: Host {
    fn changed(&self) -> Operation<()>;
    fn failed(&self) -> Operation<()>;
    fn generation(&self) -> Generation;
    fn doubt(&self) -> f64;
    fn probe(&self);
    fn adopt(&self);
}

enum Sight {
    Change,
    Failure,
}

fn compare(lookout: &impl Lookout) {
    let generation = lookout.generation();
    if generation != Generation::Same {
        let is_doubted = lookout.uniform() < lookout.doubt();
        if is_doubted && generation == Generation::Recovered {
            lookout.probe();
        }
        lookout.adopt();
    }
}

pub async fn look_out(lookout: impl Lookout) -> Result<(), Fault> {
    let mut change = lookout.changed();
    let mut failure = lookout.failed();
    loop {
        let sight = first(
            (&mut change).map_ok(|()| Sight::Change),
            (&mut failure).map_ok(|()| Sight::Failure),
        )
        .await?;
        match sight {
            Sight::Change => Ok(()),
            Sight::Failure => Err(Fault::genuine(ErrorCode::INTERNAL_ERROR)),
        }?;
        change = lookout.changed();
        compare(&lookout);
    }
}
