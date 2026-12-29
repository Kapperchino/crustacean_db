use std::collections::BTreeMap;

use crustacean_core::version::Version;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LocalSet {
    pub servers: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Audience {
    Everyone(Version),
    Chosen(BTreeMap<u16, Version>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Parcel {
    pub previous: Version,
    pub places: Vec<u16>,
}

impl Audience {
    pub fn parcels(&self, sets: &[LocalSet]) -> Vec<Option<Parcel>> {
        let ends = sets.iter().scan(0, |end, set| {
            let begin = *end;
            *end += set.servers;
            Some(begin..*end)
        });
        ends.flat_map(|places| {
            let chosen = self.chosen(places.clone());
            places.map(move |place| {
                self.previous(place as u16).map(|previous| Parcel {
                    previous,
                    places: chosen.clone(),
                })
            })
        })
        .collect()
    }

    fn chosen(&self, places: std::ops::Range<usize>) -> Vec<u16> {
        match self {
            Self::Everyone(_) => Vec::new(),
            Self::Chosen(versions) => places
                .map(|place| place as u16)
                .filter(|place| versions.contains_key(place))
                .collect(),
        }
    }

    fn previous(&self, place: u16) -> Option<Version> {
        match self {
            Self::Everyone(previous) => Some(*previous),
            Self::Chosen(versions) => versions.get(&place).copied(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Speed {
    Fast,
    Slow,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Tolerance {
    pub longest_latency: f64,
    pub pause_between_resets: f64,
    pub sampling: f64,
    pub slow_replies: f64,
    pub slow_ratio: f64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Tally {
    pub slow: i32,
    pub fast: i32,
}

impl Tally {
    fn is_hopeless(self, tolerance: &Tolerance) -> bool {
        let share = f64::from(self.slow) / f64::from(self.slow + self.fast);
        f64::from(self.slow) >= tolerance.slow_replies && share >= tolerance.slow_ratio
    }
}

pub trait Connection {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn last_reset(&self) -> f64;
    fn begin_sampling_when_idle(&self);
    fn count(&self, speed: Speed);
    fn clear(&self);
    fn tally(&self) -> Tally;
    fn peer(&self) -> String;
    fn reset(&self);
}

pub trait Push: Connection {
    fn acknowledgement(&self) -> Operation<Version>;
    fn sample(&self, seconds: f64);
}

pub async fn measure(push: impl Push, tolerance: Tolerance) -> Result<Version, Fault> {
    let host = push.host();
    let began = host.now();
    let version = push.acknowledgement().await?;
    if host.now() - push.last_reset() > tolerance.pause_between_resets {
        match host.now() - began > tolerance.longest_latency {
            false => push.count(Speed::Fast),
            true => {
                push.begin_sampling_when_idle();
                push.count(Speed::Slow);
            }
        }
    }
    push.sample(host.now() - began);
    Ok(version)
}

pub async fn sample_connection(
    connection: impl Connection,
    tolerance: Tolerance,
) -> Result<(), Fault> {
    let host = connection.host();
    connection.clear();
    host.pause(tolerance.sampling, Priority::DEFAULT_DELAY)
        .await?;
    let tally = connection.tally();
    host.report(
        Event::info(c"SlowPushStats")
            .unnamed()
            .detail(c"PeerAddress", connection.peer())
            .detail(c"SlowReplies", i64::from(tally.slow))
            .detail(c"FastReplies", i64::from(tally.fast)),
    );
    if tally.is_hopeless(&tolerance) {
        connection.reset();
    }
    Ok(())
}
