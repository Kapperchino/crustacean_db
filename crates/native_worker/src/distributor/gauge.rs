use std::{cell::RefCell, future::pending, rc::Rc};

use crustacean_native_database::{database::NativeDatabase, health::health_of};
use crustacean_native_network::service::{Place, Remote};
use crustacean_runtime::{
    event::{Event, Severity},
    host::{Host, Operation},
    priority::Priority,
    promise::Promised,
    shared::Shared,
};
use crustacean_shard_teams::metering::{
    Call, Change, Lag, LagRule, Meter, QueueNews, QueueRelief, QueueReport, QueueRule, QueueWatch,
    Reach, Reply, Rhythm, Rounds, Standing, measure,
};
use crustacean_special_keys::health::Extent;
use crustacean_transport::station::Availability;
use crustacean_wire::interface::storage::{StorageMetricsReply, StorageMetricsRequest};
use futures::{FutureExt, TryFutureExt, future::try_join};

use super::{
    collection::Collection,
    resident::{Resident, pair, server_id},
    stock::Tenant,
    store::Store,
};
use crate::voice::Voice;

type Asked = Shared<Option<StorageMetricsReply>>;

pub struct Gauge {
    collection: Rc<Collection>,
    resident: Rc<Resident>,
    store: RefCell<Store>,
    asked: RefCell<Option<Asked>>,
    reset: RefCell<Option<Shared<()>>>,
    arrival: RefCell<Promised<Tenant>>,
}

fn ask(store: &Store) -> Asked {
    let place = store.place(&store.interface.get_storage_metrics());
    let remote: Remote<StorageMetricsRequest> = Remote::at(store.network(), place);
    Shared::launch(async move {
        let reply = remote
            .attempt(|reply| StorageMetricsRequest { reply })
            .await;
        Ok(reply.ok())
    })
}

impl Gauge {
    pub fn new(collection: &Rc<Collection>, resident: &Rc<Resident>) -> Self {
        let store = resident.store();
        Self {
            collection: collection.clone(),
            resident: resident.clone(),
            asked: RefCell::new(Some(ask(&store))),
            store: RefCell::new(store),
            reset: RefCell::default(),
            arrival: RefCell::new(resident.next_arrival()),
        }
    }

    fn answered(&self) -> Option<StorageMetricsReply> {
        let asked = self.asked.borrow().as_ref().map(Shared::promised)?;
        asked.outcome()?.ok().flatten()
    }

    fn await_reset(&self, reset: Shared<()>) {
        self.reset.replace(Some(reset));
    }

    fn place(&self) -> Place {
        let store = self.store.borrow();
        store.place(&store.interface.get_storage_metrics())
    }
}

impl Meter for Gauge {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.collection.voice
    }

    fn listen(&self, call: Call) -> Operation<()> {
        match call {
            Call::Metrics => match self.asked.borrow().as_ref().map(Shared::promised) {
                Some(asked) => asked.map_ok(drop).boxed_local(),
                None => pending().boxed_local(),
            },
            Call::Interface => self.arrival.borrow().clone().map_ok(drop).boxed_local(),
            Call::Removal => self.resident.removed.promised().boxed_local(),
            Call::Reset => match self.reset.borrow().as_ref().map(Shared::promised) {
                Some(reset) => reset.boxed_local(),
                None => pending().boxed_local(),
            },
        }
    }

    fn reply(&self) -> Reply {
        self.answered().map_or(Reply::Missing, |_| Reply::Arrived)
    }

    fn keep_metrics(&self) {
        self.resident.metrics.replace(self.answered());
        self.collection.weigh(&self.resident);
        self.resident.measured.settle(Ok(()));
    }

    fn ask_later(&self) {
        self.asked.replace(None);
        let host = self.collection.voice.clone();
        let delay = self.collection.settings.delays.metrics_reset;
        let rest =
            Shared::launch(
                async move { host.pause(delay, Priority::DATA_DISTRIBUTION_LAUNCH).await },
            );
        self.await_reset(rest);
    }

    fn follow_interface(&self) {
        let arrived = self.arrival.borrow().outcome().and_then(Result::ok);
        let arrived = arrived.unwrap_or_else(|| self.resident.tenant());
        self.store.replace(arrived.store);
        self.arrival.replace(self.resident.next_arrival());
        self.await_reset(Shared::launch(async { Ok(()) }));
    }

    fn reach(&self) -> Reach {
        let store = self.store.borrow();
        match store
            .network()
            .failures()
            .of_endpoint(self.place().endpoint())
        {
            Availability::Available => Reach::Available,
            Availability::Failed => Reach::Failed,
        }
    }

    fn await_availability(&self) {
        let failures = self.store.borrow().network().failures().clone();
        let endpoint = self.place().endpoint();
        self.await_reset(Shared::launch(
            failures.until(endpoint, Availability::Available),
        ));
    }

    fn ask_again(&self) {
        self.reset.replace(None);
        self.asked.replace(Some(ask(&self.store.borrow())));
    }

    fn lag(&self) -> Lag {
        let metrics = self.resident.metrics.borrow();
        let metrics = metrics.as_ref().expect("the metrics have arrived");
        Lag {
            last_update: metrics.last_update,
            versions: metrics.version_lag,
        }
    }

    fn lag_rule(&self) -> LagRule {
        self.collection.settings.lags
    }

    fn standing(&self) -> Standing {
        self.resident.lag.get()
    }

    fn change_standing(&self, change: Change) {
        let (lag, server) = (self.lag(), self.resident.id.to_string());
        let event = |event: Event| event.detail(c"ServerId", server.clone());
        let (event, standing) = match change {
            Change::Stuck => (
                event(Event::info(c"StorageServerStuck")).detail(c"LastUpdate", lag.last_update),
                Standing::Lagging,
            ),
            Change::FellBehind => (
                event(Event::new(Severity::Warning, c"SSVersionDiffLarge"))
                    .detail(c"VersionLag", lag.versions),
                Standing::Lagging,
            ),
            Change::CaughtUp => (
                event(Event::info(c"SSVersionDiffNormal")).detail(c"VersionLag", lag.versions),
                Standing::Timely,
            ),
        };
        self.collection.voice.report(event);
        self.resident.lag.set(standing);
        self.collection.note_lag(&self.resident, standing);
    }

    fn relief(&self) -> QueueRelief {
        self.collection.settings.relief
    }

    fn queue_size(&self) -> i64 {
        self.resident.queue()
    }

    fn queue_rule(&self) -> QueueRule {
        self.collection.settings.queues
    }

    fn queue_watch(&self) -> QueueWatch {
        self.resident.queue_watch.get()
    }

    fn keep_queue_watch(&self, watch: QueueWatch) {
        self.resident.queue_watch.set(watch);
    }

    fn report_queue(&self, QueueReport { news, duration }: QueueReport, size: i64) {
        let event = match news {
            QueueNews::BecameLong => {
                Event::new(Severity::Warning, c"SSTrackerDetectStorageQueueBecomeLong")
            }
            QueueNews::RemainsLong => {
                Event::new(Severity::Debug, c"SSTrackerDetectStorageQueueRemainLong")
            }
            QueueNews::BecameShort => Event::info(c"SSTrackerDetectStorageQueueBecomeShort"),
        };
        let event = event
            .about(pair(self.resident.id))
            .detail(c"StorageQueueBytes", size);
        self.collection.voice.report(match news {
            QueueNews::BecameShort => event,
            QueueNews::BecameLong | QueueNews::RemainsLong => event.detail(c"Duration", duration),
        });
    }

    fn raise_alarm(&self, size: i64) {
        self.resident.long_queue.set(size);
        self.collection.voice.report(
            Event::info(c"SSTrackerTriggerLongStorageQueue")
                .about(pair(self.resident.id))
                .detail(c"CurrentQueueSize", size),
        );
    }
}

pub struct Beat {
    pub collection: Rc<Collection>,
    pub resident: Rc<Resident>,
    pub database: NativeDatabase,
}

impl Rounds for Beat {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.collection.voice
    }

    fn rhythm(&self) -> Rhythm {
        self.collection.settings.rhythm
    }

    fn refresh(&self) -> Operation<()> {
        let gauge = Gauge::new(&self.collection, &self.resident);
        let (collection, resident) = (self.collection.clone(), self.resident.clone());
        let health = health_of(self.database.clone(), Extent::EveryProcess);
        let health = health.map_ok(move |health| {
            let mut storages = health.storages.iter();
            let known = storages.find(|known| server_id(known.id) == resident.id);
            resident.cpu.set(known.map(|known| known.processor_usage));
            collection.weigh(&resident);
        });
        try_join(measure(gauge), health).map_ok(drop).boxed_local()
    }
}
