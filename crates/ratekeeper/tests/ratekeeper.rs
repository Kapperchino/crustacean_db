mod bench;

use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    ops::Range,
    rc::Rc,
};

use bench::{Bench, tag};
use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_ratekeeper::{
    backlog::{Buffer, DiskSpace, Folding, QueueReport},
    blob::{BlobKnobs, BlobThrottling, Released},
    cluster::{Cluster, Imposition, Row, Section, Transaction},
    counter::BusyTag,
    nursery::Worker,
    proxies::ProxyKnobs,
    rate::{Explanations, Figures, LimitKnobs, RateKnobs, Supply},
    ratekeeper::{Enforcement, Publication, Ratekeeper, RatekeeperKnobs},
    tag::Tag,
    tag_throttler::{TagKnobs, TagThrottler},
    throttler::{Census, Throttler},
    throttles::{AutoKnobs, Automation},
    uid::Uid,
    world::{
        Access, Admission, BlobRanges, BlobWorker, CostReport, Detail, Fleet, HaltRequest,
        Locality, LogReport, LogServer, Pace, RateGrant, RateRequest, Role, Service, StorageReport,
        StorageServer, Survey, Throttling, View, World, WriteBill,
    },
};
use crustacean_runtime::{
    event::{Event, Reporter},
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
    promise::{Promise, Promised},
};
use futures::{FutureExt, future::LocalBoxFuture};

const LIST_INTERVAL: f64 = 1.0;
const METRIC_INTERVAL: f64 = 0.1;
const DEFAULT_RATE: f64 = 1e6;
const REFUSAL: Fault = Fault::genuine(ErrorCode::TAG_TOO_LONG);

fn never<T: Clone + 'static>() -> Operation<T> {
    Promised::never().boxed_local()
}

fn ready<T: Clone + 'static>(value: T) -> Operation<T> {
    Promised::settled(Ok(value)).boxed_local()
}

struct Alarm {
    due: f64,
    promise: Promise<()>,
}

#[derive(Clone, Default)]
struct Stage {
    bench: Bench,
    agenda: Rc<RefCell<Vec<Alarm>>>,
}

impl Stage {
    fn run_until(&self, end: f64) {
        while let Some(alarm) = self.next_alarm(end) {
            self.bench.move_to(alarm.due);
            alarm.promise.settle(Ok(()));
        }
        self.bench.move_to(end);
    }

    fn next_alarm(&self, end: f64) -> Option<Alarm> {
        let mut agenda = self.agenda.borrow_mut();
        let place = agenda
            .iter()
            .enumerate()
            .filter(|(_, alarm)| alarm.due <= end)
            .min_by(|(_, first), (_, second)| first.due.total_cmp(&second.due))
            .map(|(place, _)| place);
        place.map(|place| agenda.remove(place))
    }
}

impl Host for Stage {
    fn setting(&self) -> Setting {
        Setting::Simulated
    }

    fn spawn(&self, task: LocalBoxFuture<'static, ()>) {
        self.bench.spawn(task);
    }

    fn now(&self) -> f64 {
        self.bench.now()
    }

    fn priority(&self) -> Priority {
        self.bench.priority()
    }

    fn set_priority(&self, _priority: Priority) {}

    fn pause(&self, seconds: f64, _priority: Priority) -> Operation<()> {
        let alarm = Alarm {
            due: self.now() + seconds,
            promise: Promise::default(),
        };
        let promised = alarm.promise.promised();
        self.agenda.borrow_mut().push(alarm);
        promised.boxed_local()
    }

    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()> {
        self.pause(seconds, priority)
    }

    fn hand_over(&self, priority: Priority) -> Operation<()> {
        self.pause(0.0, priority)
    }

    fn give_way(&self, _priority: Priority) -> Option<Operation<()>> {
        None
    }

    fn breathe(&self) -> Option<Operation<()>> {
        None
    }

    fn misbehaves(&self, _site: Site, _odds: Odds) -> bool {
        false
    }

    fn uniform(&self) -> f64 {
        self.bench.uniform()
    }

    fn between(&self, range: Range<i64>) -> i64 {
        self.bench.between(range)
    }

    fn skewed(&self, range: Range<i64>) -> i64 {
        self.bench.skewed(range)
    }

    fn report(&self, event: Event) {
        self.bench.report(event);
    }
}

fn queue() -> QueueReport {
    QueueReport {
        instance: 1,
        durable: 0,
        input: 1000,
        space: DiskSpace {
            free: 1 << 40,
            total: 1 << 41,
            used: 0,
            available: 1 << 40,
        },
    }
}

#[derive(Clone)]
struct Storage {
    id: Uid,
    role: Role,
    busiest: Vec<BusyTag>,
    #[allow(dead_code)]
    presence: Rc<()>,
}

impl StorageServer for Storage {
    fn id(&self) -> Uid {
        self.id
    }

    fn role(&self) -> Role {
        self.role
    }

    fn admission(&self) -> Admission {
        Admission::Open
    }

    fn locality(&self) -> Locality {
        Locality {
            zone: None,
            datacenter: None,
        }
    }

    fn locality_text(&self) -> Bytes {
        Bytes::from_static(b"zoneid=[unset]")
    }

    fn is_reached_like(&self, _other: &Self) -> bool {
        true
    }

    fn report(&self) -> Operation<Option<StorageReport>> {
        ready(Some(StorageReport {
            queue: queue(),
            version: 1000,
            durable_version: 900,
            processor_usage: 0.0,
            disk_usage: 0.0,
            busiest: self.busiest.clone(),
        }))
    }

    fn recovery(&self) -> Operation<()> {
        ready(())
    }

    fn charge(&self, _ratekeeper: Uid, _bill: &WriteBill) -> Operation<()> {
        ready(())
    }
}

#[derive(Clone)]
struct Log(Uid);

impl LogServer for Log {
    fn id(&self) -> Uid {
        self.0
    }

    fn report(&self) -> Operation<Option<LogReport>> {
        ready(Some(LogReport {
            queue: queue(),
            version: 1000,
        }))
    }

    fn recovery(&self) -> Operation<()> {
        ready(())
    }
}

struct NoWorker;

impl BlobWorker for NoWorker {
    fn id(&self) -> Uid {
        Uid::NONE
    }

    fn oldest_version(&self, _latest: i64) -> Operation<Option<i64>> {
        never()
    }
}

struct NoData;

impl Transaction for NoData {
    fn restart(&self) {}

    fn prepare(&self) {}

    fn get(&self, _key: &[u8]) -> Operation<Option<Bytes>> {
        never()
    }

    fn scan(&self, _section: Section) -> Operation<Vec<Row>> {
        never()
    }

    fn set(&self, _key: &[u8], _value: &[u8]) -> Result<(), Fault> {
        Ok(())
    }

    fn watch(&self, _key: &[u8]) -> Operation<()> {
        never()
    }

    fn commit(&self) -> Operation<()> {
        never()
    }

    fn recover(&self, _fault: Fault) -> Operation<()> {
        never()
    }
}

struct Inbox<T> {
    letters: RefCell<VecDeque<T>>,
    arrival: RefCell<Promise<()>>,
}

impl<T> Default for Inbox<T> {
    fn default() -> Self {
        Self {
            letters: RefCell::default(),
            arrival: RefCell::default(),
        }
    }
}

impl<T: 'static> Inbox<T> {
    fn send(&self, letter: T) {
        self.letters.borrow_mut().push_back(letter);
        self.arrival.take().settle(Ok(()));
    }

    fn receive(self: Rc<Self>) -> Operation<T> {
        async move {
            let mut letter = self.take();
            while letter.is_none() {
                let arrival = self.arrival.borrow().promised();
                arrival.await?;
                letter = self.take();
            }
            letter.ok_or(Fault::INTERNAL)
        }
        .boxed_local()
    }

    fn take(&self) -> Option<T> {
        self.letters.borrow_mut().pop_front()
    }
}

#[derive(Default)]
struct Town {
    storage: RefCell<Vec<Storage>>,
    rates: Rc<Inbox<RateRequest>>,
    halts: Rc<Inbox<HaltRequest>>,
    discarded: Cell<usize>,
    published: RefCell<Vec<Supply>>,
}

#[derive(Clone, Default)]
struct Model(Rc<Town>);

impl Cluster for Model {
    type Transaction = NoData;

    fn transaction(&self) -> NoData {
        NoData
    }

    fn tag(&self, text: Bytes) -> Tag {
        tag(text)
    }

    fn impose(&self, _imposition: Imposition<'_>) -> Result<Operation<()>, Fault> {
        Err(REFUSAL)
    }

    fn expire_throttles(&self) {}
}

impl Survey for Model {
    type Server = Storage;

    fn restart(&self) {}

    fn prepare(&self, _access: Access) {}

    fn servers(&self) -> Operation<Vec<Storage>> {
        ready(self.0.storage.borrow().clone())
    }

    fn blob_ranges(&self) -> Operation<BlobRanges> {
        never()
    }

    fn recover(&self, _fault: Fault) -> Operation<()> {
        never()
    }
}

impl World for Model {
    type Storage = Storage;
    type Log = Log;
    type Blob = NoWorker;
    type Survey = Self;

    fn survey(&self) -> Self {
        self.clone()
    }

    fn blank_survey(&self) -> Self {
        self.clone()
    }

    fn view(&self) -> View<Log> {
        View {
            logs: vec![Log(Uid([9, 9]))],
            remote: None,
            service: Service::Accepting,
        }
    }

    fn change(&self) -> Operation<()> {
        never()
    }

    fn rate_request(&self) -> Operation<RateRequest> {
        self.0.rates.clone().receive()
    }

    fn halt_request(&self) -> Operation<HaltRequest> {
        self.0.halts.clone().receive()
    }

    fn cost_report(&self) -> Operation<CostReport> {
        futures::future::pending().boxed_local()
    }

    fn answer_health_checks(&self) -> Operation<()> {
        never()
    }

    fn announce_role(&self) -> Operation<()> {
        never()
    }

    fn blob_fleet(&self) -> Operation<Fleet<NoWorker>> {
        futures::future::pending().boxed_local()
    }

    fn blocked_assignments(&self) -> Option<Operation<Option<i64>>> {
        None
    }

    fn pace(&self) -> Pace {
        Pace::Ordinary
    }

    fn discard_id(&self) {
        self.0.discarded.set(self.0.discarded.get() + 1);
    }

    fn publish_throughput(&self, _transactions: f64) {}

    fn publish_limit(&self, figures: &Figures, _unbounded: f64) {
        self.0.published.borrow_mut().push(figures.supply);
    }

    fn publish_figures(&self, _figures: &Figures, _census: &Census, _batch_throughput: f64) {}
}

fn limits() -> LimitKnobs {
    let buffer = Buffer {
        target: 1_000_000_000,
        spring: 100_000_000,
    };
    LimitKnobs {
        storage: buffer,
        log: buffer,
        version_difference: 1e6,
        durability_lag: 350_000_000,
        blob_lag: 90.0,
        least_rate: 0.0,
        most_rate: 1e9,
    }
}

fn knobs() -> RatekeeperKnobs {
    RatekeeperKnobs {
        rate: RateKnobs {
            normal: limits(),
            batch: limits(),
            folding: Folding {
                usual: 1.0,
                slow: 10.0,
            },
            transaction_size: 1e7,
            transactions_per_byte: 1000.0,
            least_space: 100_000_000,
            least_space_ratio: 0.05,
            readable_versions: 5_000_000,
            versions_per_second: 1_000_000,
            initial_lag_multiplier: 1.02,
            lag_reduction: 0.9999,
            lag_increase: 1.001,
            lag_leeway: 50_000_000,
            default_rate: DEFAULT_RATE,
            list_timeout: 20.0,
            explanation_odds: 0.1,
            spared_machines: 1,
            least_samples: 200,
            most_samples: 600,
            explanations: Explanations::Omitted,
        },
        blob: BlobKnobs {
            usual_lag: 90.0,
            estimation_interval: 10.0,
            rising_ratio: 1.1,
            falling_ratio: 0.9,
            longest_block: 10.0,
            log_interval: 5.0,
            fetch_interval: 5.0,
            versions_per_second: 1_000_000,
            patience_end: 1000.0,
            most_recoveries: 100.0,
            least_history: 10,
            throttling: BlobThrottling::Disabled,
        },
        throttling: limits().storage,
        metric_interval: METRIC_INTERVAL,
        jitter_offset: 0.9,
        list_interval: LIST_INTERVAL,
        census_interval: 10.0,
        measurement_interval: 5.0,
        push_interval: 1.0,
        limited_ratio: 2.0,
        least_write_rate: 100,
        hard_storage_limit: 1_500_000_000,
        most_excess: 5,
        proxies: ProxyKnobs {
            most_grv: 4,
            commit_share: 3,
        },
        enforcement: Enforcement::Clients,
        publication: Publication::Enforced,
    }
}

const TAG_KNOBS: TagKnobs = TagKnobs {
    automatic: AutoKnobs {
        smoothing_window: 2.0,
        most_tags: 10,
        aggregation_time: 5.0,
        update_interval: 10.0,
        duration: 240.0,
        ramp_up_time: 120.0,
        target_busyness: 0.1,
    },
    default_automation: Automation::Enabled,
    most_manual_tags: 40,
    cleanup_interval: 30.0,
    least_cost: 200.0,
    longest_queue: 800_000_000,
    longest_lag: 250_000_000,
};

struct Play {
    stage: Stage,
    model: Model,
    presence: Rc<()>,
    ending: Rc<Cell<usize>>,
    worker: Worker,
}

impl Play {
    fn new() -> Self {
        Self::under(TAG_KNOBS, Vec::new())
    }

    fn under(tag_knobs: TagKnobs, busiest: Vec<BusyTag>) -> Self {
        let (stage, model, presence) = (Stage::default(), Model::default(), Rc::new(()));
        stage.bench.move_to(100.0);
        model.0.storage.borrow_mut().extend(
            [Role::Primary, Role::Primary, Role::Testing]
                .into_iter()
                .zip(1..)
                .map(|(role, number)| Storage {
                    id: Uid([number, 0]),
                    role,
                    busiest: busiest.clone(),
                    presence: presence.clone(),
                }),
        );
        let throttler = Throttler::Tags(TagThrottler::new(stage.clone(), model.clone(), tag_knobs));
        let ratekeeper = Ratekeeper::new(
            Uid([7, 7]),
            stage.clone(),
            model.clone(),
            knobs(),
            throttler,
        );
        let ending = Rc::new(Cell::new(0));
        let ended = ending.clone();
        let worker = Worker::start(ratekeeper.run(), move |outcome| {
            ended.set(ended.get() + usize::from(outcome.is_ok()));
        });
        Self {
            stage,
            model,
            presence,
            ending,
            worker,
        }
    }

    fn ask(&self, proxy: u64, detail: Detail) -> RateGrant {
        let answer = Rc::new(RefCell::new(None));
        let written = answer.clone();
        self.model.0.rates.send(RateRequest {
            requester: Uid([proxy, proxy]),
            released: Released { total: 0, batch: 0 },
            version: 1000,
            tags: Vec::new(),
            detail,
            reply: Box::new(move |grant| *written.borrow_mut() = Some(grant)),
        });
        let grant = answer.borrow_mut().take();
        grant.expect("the request is answered at once")
    }
}

#[test]
fn proxies_share_the_limit() {
    let play = Play::new();
    play.stage.run_until(100.55);
    let alone = play.ask(1, Detail::Complete);
    assert_eq!((alone.rate, alone.limit), (DEFAULT_RATE, DEFAULT_RATE));
    assert_eq!(alone.lease, METRIC_INTERVAL);
    assert_eq!(
        alone.health.storage.keys().collect::<Vec<_>>(),
        [&Uid([1, 0]), &Uid([2, 0])]
    );
    assert!(matches!(alone.throttling, Throttling::Clients(_)));
    let shared = play.ask(2, Detail::Summary);
    assert_eq!(
        (shared.rate, shared.limit),
        (DEFAULT_RATE / 2.0, DEFAULT_RATE)
    );
    assert!(shared.health.storage.is_empty());
    assert!(matches!(
        play.ask(1, Detail::Summary).throttling,
        Throttling::Unchanged
    ));
}

#[test]
fn silent_proxies_lose_their_share() {
    let play = Play::new();
    play.stage.run_until(100.55);
    play.ask(1, Detail::Summary);
    play.ask(2, Detail::Summary);
    play.stage.run_until(102.0);
    assert_eq!(play.ask(1, Detail::Summary).rate, DEFAULT_RATE);
}

#[test]
fn both_limits_are_published_on_every_tick() {
    let play = Play::new();
    play.stage.run_until(100.25);
    let published = play.model.0.published.borrow();
    let expected = [Supply::Normal, Supply::Batch].repeat(3);
    assert_eq!(*published, expected);
}

#[test]
fn every_listing_discards_an_id_per_server() {
    let play = Play::new();
    let (listed, followed) = (3, 2);
    play.stage.run_until(100.5);
    assert_eq!(play.model.0.discarded.get(), listed + followed);
    play.stage.run_until(101.5);
    assert_eq!(play.model.0.discarded.get(), 2 * listed + followed);
    play.model.0.storage.borrow_mut().truncate(1);
    play.stage.run_until(102.5);
    assert_eq!(play.model.0.discarded.get(), 2 * listed + followed + 1);
    let grant = play.ask(1, Detail::Complete);
    assert_eq!(
        grant.health.storage.keys().collect::<Vec<_>>(),
        [&Uid([1, 0])]
    );
}

#[test]
fn a_halted_ratekeeper_answers_once_and_lets_go_of_everything() {
    let play = Play::new();
    play.stage.run_until(100.55);
    let answers = Rc::new(Cell::new(0));
    let counted = answers.clone();
    play.model.0.halts.send(HaltRequest {
        requester: Uid([5, 5]),
        reply: Box::new(move |()| counted.set(counted.get() + 1)),
    });
    assert_eq!((answers.get(), play.ending.get()), (1, 1));
    assert_eq!(play.stage.bench.reported(c"RatekeeperHalted"), 1);
    play.model.0.storage.borrow_mut().clear();
    assert_eq!(Rc::strong_count(&play.presence), 1);
    play.stage.run_until(110.0);
    assert_eq!(play.model.0.published.borrow().len(), 12);
    let reported = |kind| play.stage.bench.reported(kind);
    assert_eq!(reported(c"RateKeeperFailedToReadSSList"), 1);
    assert_eq!(reported(c"RatekeeperDied"), 0);
    drop(play.worker);
}

#[test]
fn a_cancelled_ratekeeper_reports_its_death_before_its_audit() {
    let Play { stage, worker, .. } = Play::new();
    stage.run_until(100.55);
    let before = stage.bench.events().len();
    drop(worker);
    let events = stage.bench.events();
    let kinds: Vec<_> = events[before..].iter().map(|event| event.kind).collect();
    assert_eq!(kinds, [c"RatekeeperDied", c"RateKeeperFailedToReadSSList"]);
    assert_eq!(events[before].fault, Some(Fault::CANCELLED));
    assert_eq!(events[before].reporter, Reporter::Host);
    assert_eq!(events[before + 1].reporter, Reporter::Nobody);
}

#[test]
fn a_refused_throttle_ends_the_ratekeeper() {
    let knobs = TagKnobs {
        longest_queue: 0,
        ..TAG_KNOBS
    };
    let busy = BusyTag {
        tag: tag(Bytes::from_static(b"busy")),
        rate: 1000.0,
        busyness: 0.5,
    };
    let play = Play::under(knobs, vec![busy]);
    play.stage.run_until(115.0);
    let events = play.stage.bench.events();
    let deaths: Vec<_> = events
        .iter()
        .filter(|event| event.kind == c"RatekeeperDied")
        .map(|event| event.fault)
        .collect();
    assert_eq!((deaths, play.ending.get()), (vec![Some(REFUSAL)], 1));
}
