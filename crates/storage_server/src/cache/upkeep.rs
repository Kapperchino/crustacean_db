use std::convert::Infallible;

use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::TryFutureExt;

use crate::choice::choose;

const COMPACTION_PAUSE: f64 = 2.0;
const REGISTRATION_PAUSE: f64 = 5.0;

pub trait Compacting: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn wanted(&self) -> Operation<()>;
    fn compact(&self) -> Operation<()>;
    fn finish(&self);
}

pub async fn compact(cache: impl Compacting) -> Result<Infallible, Fault> {
    let host = cache.host();
    loop {
        cache.wanted().await?;
        host.pause(0.0, Priority::COMPACT_CACHE).await?;
        cache.compact().await?;
        if let Some(turn) = host.give_way(Priority::COMPACT_CACHE) {
            turn.await?;
        }
        cache.finish();
        host.pause(COMPACTION_PAUSE, Priority::DEFAULT_DELAY)
            .await?;
    }
}

pub trait Opening: 'static {
    fn read(&self) -> Operation<()>;
    fn apply(&self) -> Result<(), Fault>;
    fn retry(&self, fault: &Fault) -> Operation<()>;
    fn fail(&self, fault: &Fault);
}

pub async fn open(cache: impl Opening) -> Result<(), Fault> {
    warm_up(&cache).await.inspect_err(|fault| cache.fail(fault))
}

async fn warm_up(cache: &impl Opening) -> Result<(), Fault> {
    while let Err(fault) = read_ranges(cache).await {
        cache.retry(&fault).await?;
    }
    Ok(())
}

async fn read_ranges(cache: &impl Opening) -> Result<(), Fault> {
    cache.read().await?;
    cache.apply()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Registration {
    Present,
    Missing,
}

pub trait Registering: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn look_up(&self) -> Operation<()>;
    fn registration(&self) -> Registration;
    fn register(&self) -> Operation<()>;
    fn reset(&self);
    fn retry(&self, fault: &Fault) -> Operation<()>;
}

pub async fn stay_registered(cache: impl Registering) -> Result<Infallible, Fault> {
    loop {
        while let Err(fault) = register(&cache).await {
            cache.retry(&fault).await?;
        }
        cache
            .host()
            .pause(REGISTRATION_PAUSE, Priority::DEFAULT_DELAY)
            .await?;
    }
}

async fn register(cache: &impl Registering) -> Result<(), Fault> {
    cache.look_up().await?;
    if cache.registration() == Registration::Missing {
        cache.register().await?;
    }
    cache.reset();
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Question {
    Value,
    WatchValue,
    Key,
    Range,
    ShardState,
    QueuingMetrics,
    StoreType,
    MappedRange,
    WaitMetrics,
    SplitMetrics,
    Metrics,
    HotRanges,
    SplitPoints,
    RangeStream,
    FeedStream,
    OverlappingFeeds,
    FeedPop,
    FeedVersionUpdate,
}

impl Question {
    pub const ALL: [Self; 18] = [
        Self::Value,
        Self::WatchValue,
        Self::Key,
        Self::Range,
        Self::ShardState,
        Self::QueuingMetrics,
        Self::StoreType,
        Self::MappedRange,
        Self::WaitMetrics,
        Self::SplitMetrics,
        Self::Metrics,
        Self::HotRanges,
        Self::SplitPoints,
        Self::RangeStream,
        Self::FeedStream,
        Self::OverlappingFeeds,
        Self::FeedPop,
        Self::FeedVersionUpdate,
    ];
}

pub trait CacheDesk: 'static {
    fn opened(&self) -> Operation<()>;
    fn start(&self);
    fn count_turn(&self);
    fn asked(&self, question: Question) -> Operation<()>;
    fn answer(&self, question: Question) -> Result<(), Fault>;
    fn failed(&self) -> Operation<()>;
}

pub async fn serve(desk: impl CacheDesk) -> Result<Infallible, Fault> {
    desk.opened().await?;
    desk.start();
    loop {
        desk.count_turn();
        if let Occurrence::Asked(question) = next_occurrence(&desk).await? {
            desk.answer(question)?;
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Occurrence {
    Asked(Question),
    Failed,
}

async fn next_occurrence(desk: &impl CacheDesk) -> Result<Occurrence, Fault> {
    let occurrences = Question::ALL
        .into_iter()
        .map(Occurrence::Asked)
        .chain([Occurrence::Failed]);
    choose(occurrences.map(|occurrence| -> Operation<Occurrence> {
        let event = match occurrence {
            Occurrence::Asked(question) => desk.asked(question),
            Occurrence::Failed => desk.failed(),
        };
        Box::pin(event.map_ok(move |()| occurrence))
    }))
    .await
}
