use std::convert::Infallible;

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Odds, Site},
    priority::Priority,
};

const SETTLING_DELAY: f64 = 5.0;

const LOST_TRACK: Site = Site {
    component: "storage fetches",
    number: 1,
};

#[derive(Clone, Debug, PartialEq)]
pub struct Running {
    pub since: f64,
    pub range: KeyRange,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Fetches {
    running: usize,
    longest: f64,
    range: KeyRange,
}

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct FetchTuning {
    pub interval: f64,
    pub too_long: f64,
}

pub trait FetchRecords: 'static {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn tuning(&self) -> FetchTuning;
    fn running(&self) -> Vec<Running>;
    fn lose_track(&self);
}

pub async fn report_fetches(records: impl FetchRecords) -> Result<Infallible, Fault> {
    let host = records.host();
    loop {
        let FetchTuning { interval, .. } = records.tuning();
        host.pause(interval, Priority::DEFAULT_DELAY).await?;
        Fetches::of(&records)
            .into_iter()
            .for_each(|fetches| host.report(fetches.described(records.tuning(), host.now())));
    }
}

impl Fetches {
    fn of(records: &impl FetchRecords) -> Option<Self> {
        let host = records.host();
        let running = records.running();
        let longest = running
            .iter()
            .max_by(|one, other| other.since.total_cmp(&one.since))?;
        Some(match host.misbehaves(LOST_TRACK, Odds::Usual) {
            true => {
                records.lose_track();
                Self {
                    running: running.len(),
                    longest: -1.0,
                    range: KeyRange::until_key(Bytes::new()),
                }
            }
            false => Self {
                running: running.len(),
                longest: host.now() - longest.since,
                range: longest.range.clone(),
            },
        })
    }

    fn described(&self, tuning: FetchTuning, now: f64) -> Event {
        let severity = match self.longest >= tuning.too_long {
            true => Severity::Alarm,
            false => Severity::Info,
        };
        Event::new(severity, c"FetchKeysCurrentStatus")
            .detail(c"Timestamp", now)
            .detail(c"LongestRunningTime", self.longest)
            .detail(c"StartKey", self.range.begin())
            .detail(c"EndKey", self.range.end())
            .detail(c"NumRunning", self.running)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mapping {
    Settled,
    Changing,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Holding {
    pub range: KeyRange,
    pub shard: Bytes,
}

impl Holding {
    fn is_held(&self) -> bool {
        !self.shard.is_empty()
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Holdings(Vec<Holding>);

impl Holdings {
    pub fn coalesced(holdings: impl IntoIterator<Item = Holding>) -> Self {
        Self(holdings.into_iter().fold(Vec::new(), |mut merged, next| {
            match merged.last_mut() {
                Some(last) if last.shard == next.shard => {
                    last.range =
                        KeyRange::covering(last.range.begin().clone(), [next.range.end().clone()])
                }
                _ => merged.push(next),
            }
            merged
        }))
    }

    fn held(&self) -> impl Iterator<Item = &Holding> {
        self.0.iter().filter(|holding| holding.is_held())
    }

    fn crossing<'a>(&'a self, range: &'a KeyRange) -> impl Iterator<Item = &'a Holding> {
        let first = self
            .0
            .partition_point(|holding| holding.range.end() <= range.begin());
        self.0[first..]
            .iter()
            .take_while(|holding| holding.range.begin() < range.end())
    }
}

pub trait ShardedEngine: 'static {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn interval(&self) -> f64;
    fn mapping(&self) -> Mapping;
    fn assigned(&self) -> Holdings;
    fn stored(&self) -> Holdings;
}

pub async fn compare_with_engine(engine: impl ShardedEngine) -> Result<Infallible, Fault> {
    let host = engine.host();
    loop {
        host.pause(engine.interval(), Priority::DEFAULT_DELAY)
            .await?;
        while let Mapping::Changing = engine.mapping() {
            host.pause(SETTLING_DELAY, Priority::DEFAULT_DELAY).await?;
        }
        let assigned = engine.assigned();
        let stored = engine.stored();
        host.report(Event::info(c"StorageEngineConsistencyCheckStarted").unnamed());
        disagreements(&assigned, &stored).for_each(|event| host.report(event));
        host.report(Event::info(c"StorageEngineConsistencyCheckComplete").unnamed());
    }
}

pub fn disagreements<'a>(
    assigned: &'a Holdings,
    stored: &'a Holdings,
) -> impl Iterator<Item = Event> + 'a {
    let mistaken = stored.held().flat_map(|kept| {
        assigned
            .crossing(&kept.range)
            .filter_map(|owned| match owned.is_held() {
                false => Some(
                    Event::new(Severity::Warning, c"MissingShardSS")
                        .unnamed()
                        .detail(c"Range", &owned.range)
                        .detail(c"ShardIdKv", kept.shard.as_ref()),
                ),
                true if owned.shard != kept.shard => Some(
                    Event::new(Severity::Warning, c"ShardMismatch")
                        .unnamed()
                        .detail(c"Range", &owned.range)
                        .detail(c"ShardIdKv", kept.shard.as_ref())
                        .detail(c"ShardIdSs", owned.shard.as_ref()),
                ),
                true => None,
            })
    });
    let missing = assigned.held().flat_map(|owned| {
        stored
            .crossing(&owned.range)
            .filter(|kept| !kept.is_held())
            .map(|kept| {
                Event::new(Severity::Warning, c"MissingShardKv")
                    .unnamed()
                    .detail(c"Range", &kept.range)
                    .detail(c"ShardIdSS", owned.shard.as_ref())
            })
    });
    mistaken.chain(missing)
}
