use std::{
    convert::Infallible,
    future::poll_fn,
    rc::Rc,
    task::{Context, Poll},
};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_runtime::{
    event::Event, fault::Fault, host::Operation, priority::Priority, promise::Promised,
};
use futures::FutureExt;

use crate::{
    channel::Channel,
    jobs::Job,
    partition::span,
    queue::whole,
    surveys::{HottestQuery, ListQuery, MetricsQuery, Surveyor},
    territory::{HotRange, Novelty, Territory},
    tracker::{Relief, ShardTracker},
};

pub struct Tenant {
    pub keys: KeyRange,
    pub answer: Box<dyn FnOnce()>,
}

pub struct Average {
    pub answer: Box<dyn FnOnce(i64)>,
}

#[derive(Default)]
pub struct Desk {
    pub averages: Channel<Average>,
    pub metrics: Channel<MetricsQuery>,
    pub hottest: Channel<HottestQuery>,
    pub lists: Channel<ListQuery>,
    pub reliefs: Channel<Relief>,
    pub tenants: Channel<Tenant>,
    pub restarts: Channel<KeyRange>,
}

enum Turn {
    Average(Average),
    LogDue,
    Metrics(MetricsQuery),
    Hottest(HottestQuery),
    List(ListQuery),
    Relief(Relief),
    Tenant(Tenant),
    Restart(KeyRange),
}

pub struct Patrol<T: Territory> {
    tracker: Rc<ShardTracker<T>>,
    desk: Rc<Desk>,
    supply: Operation<()>,
    log: Operation<()>,
    failure: Promised<()>,
}

impl<T: Territory> Patrol<T> {
    pub fn new(tracker: Rc<ShardTracker<T>>, desk: Rc<Desk>, supply: Operation<()>) -> Self {
        let failure = tracker.failure.promised();
        Self {
            tracker,
            desk,
            supply,
            log: Box::pin(futures::future::ready(Ok(()))),
            failure,
        }
    }

    pub async fn run(mut self, starts: Vec<Bytes>) -> Result<(), Fault> {
        let _detector = Job::start(detect_hot_ranges(self.tracker.clone()));
        let outcome = self.patrol(starts).await.map(|never| match never {});
        outcome.inspect_err(|fault| {
            if fault.code != ErrorCode::OPERATION_CANCELLED {
                self.tracker
                    .territory
                    .report(Event::error(c"DataDistributionTrackerError").because(*fault));
            }
        })
    }

    async fn patrol(&mut self, starts: Vec<Bytes>) -> Result<Infallible, Fault> {
        self.begin(starts).await?;
        loop {
            let turn = poll_fn(|context| self.poll_turn(context)).await?;
            self.take(turn);
        }
    }

    async fn begin(&self, starts: Vec<Bytes>) -> Result<(), Fault> {
        let tracker = &self.tracker;
        let territory = &tracker.territory;
        territory
            .report(Event::info(c"TrackInitialShards").detail(c"InitialShardCount", starts.len()));
        territory.pause(0.0, Priority::DATA_DISTRIBUTION).await?;
        let configured = territory.configured_starts();
        for ends in starts.windows(2) {
            let inner = configured
                .iter()
                .filter(|start| ends[0] < **start && **start < ends[1]);
            let edges: Vec<&Bytes> = [&ends[0]]
                .into_iter()
                .chain(inner)
                .chain([&ends[1]])
                .collect();
            edges.windows(2).for_each(|ends| {
                tracker.restart(&span(ends[0], ends[1]), None, Novelty::New);
            });
            if let Some(turn) = territory.give_way(Priority::DATA_DISTRIBUTION) {
                turn.await?;
            }
        }
        let sized = Job::start(tracker.clone().account_for(whole(), 0));
        territory.open();
        sized.outcome().await?;
        tracker.begin_resizing();
        territory.admit_requests();
        Ok(())
    }

    fn poll_turn(&mut self, context: &mut Context<'_>) -> Poll<Result<Turn, Fault>> {
        let desk = &self.desk;
        let Self {
            supply,
            log,
            failure,
            ..
        } = self;
        type Poller<'a> = &'a mut dyn FnMut(&mut Context<'_>) -> Poll<Result<Turn, Fault>>;
        let pollers: [Poller; 10] = [
            &mut |context| failed(supply.poll_unpin(context)),
            &mut |context| desk.averages.poll_next(context).map(Turn::Average).map(Ok),
            &mut |context| log.poll_unpin(context).map_ok(|()| Turn::LogDue),
            &mut |context| desk.metrics.poll_next(context).map(Turn::Metrics).map(Ok),
            &mut |context| desk.hottest.poll_next(context).map(Turn::Hottest).map(Ok),
            &mut |context| desk.lists.poll_next(context).map(Turn::List).map(Ok),
            &mut |context| desk.reliefs.poll_next(context).map(Turn::Relief).map(Ok),
            &mut |context| failed(failure.poll_unpin(context)),
            &mut |context| desk.tenants.poll_next(context).map(Turn::Tenant).map(Ok),
            &mut |context| desk.restarts.poll_next(context).map(Turn::Restart).map(Ok),
        ];
        pollers
            .into_iter()
            .map(|poller| poller(context))
            .find(Poll::is_ready)
            .unwrap_or(Poll::Pending)
    }

    fn take(&mut self, turn: Turn) {
        let tracker = &self.tracker;
        let surveyor = Surveyor(tracker.clone());
        match turn {
            Turn::Average(query) => (query.answer)(tracker.average_shard_bytes()),
            Turn::LogDue => self.log(),
            Turn::Metrics(query) => tracker.enlist(surveyor.measure(query)),
            Turn::Hottest(query) => tracker.enlist(surveyor.rank(query)),
            Turn::List(query) => tracker.enlist(surveyor.list(query)),
            Turn::Relief(relief) => tracker.relieve(&relief),
            Turn::Tenant(tenant) => {
                tracker.territory.report(
                    Event::info(c"TenantCacheTenantCreated")
                        .unnamed()
                        .detail(c"Begin", tenant.keys.begin())
                        .detail(c"End", tenant.keys.end()),
                );
                tracker.isolate(&tenant.keys);
                (tenant.answer)();
            }
            Turn::Restart(keys) => tracker.restart(&keys, None, Novelty::Known),
        }
    }

    fn log(&mut self) {
        let tracker = &self.tracker;
        let territory = &tracker.territory;
        territory.report(
            Event::info(c"DDTrackerStats")
                .detail(c"Shards", tracker.shard_count())
                .detail(c"TotalSizeBytes", tracker.database_bytes.get())
                .detail(c"SystemSizeBytes", tracker.system_bytes())
                .tracked("DDTrackerStats".to_owned()),
        );
        self.log = territory.pause(territory.tuning().logging_interval, Priority::FLUSH_TRACE);
    }
}

fn failed(polled: Poll<Result<(), Fault>>) -> Poll<Result<Turn, Fault>> {
    match polled {
        Poll::Ready(Err(fault)) => Poll::Ready(Err(fault)),
        Poll::Ready(Ok(())) | Poll::Pending => Poll::Pending,
    }
}

async fn detect_hot_ranges<T: Territory>(tracker: Rc<ShardTracker<T>>) -> Result<(), Fault> {
    let territory = &tracker.territory;
    let mut found: Result<Vec<HotRange>, Fault> = Ok(Vec::new());
    while let Ok(ranges) = found {
        ranges.into_iter().for_each(|range| {
            territory.report(
                Event::info(c"ReadHotRangeLog")
                    .unnamed()
                    .detail(c"ReadDensity", range.density)
                    .detail(c"ReadBandwidth", range.bandwidth)
                    .detail(
                        c"ReadDensityThreshold",
                        territory.tuning().limits.read_density,
                    )
                    .detail(c"KeyRangeBegin", range.keys.begin())
                    .detail(c"KeyRangeEnd", range.keys.end()),
            );
        });
        let keys = poll_fn(|context| tracker.hot.poll_next(context)).await;
        found = territory.hot_ranges(&keys).await;
    }
    found
        .map(|_| ())
        .inspect_err(|fault| territory.fail(*fault))
}
