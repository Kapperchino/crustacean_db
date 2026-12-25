mod hall;

use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_commit_proxy::{
    catalog::Location,
    distribution::{MetricsDesk, MetricsQuery, relay_metrics},
    granules::{
        Boundaries, Extent, Granule, GranuleDesk, GranuleMap, GranuleQuery, GranuleService,
        Granules, Purpose,
    },
    locations::{LocationDesk, LocationQuery, LocationService},
    proxy::{Meter, Proxy},
    queries::{Direction, Wish, serve},
    rejoin::{Rejoin, RejoinDesk, RejoinQuery, Residence, serve_rejoins},
    tenant_ids::{TenantDesk, TenantIdService, TenantQuery},
    uid::Uid,
    world::{Row, StateStore},
};
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation, Setting},
    priority::Priority,
    promise::Promise,
};
use fastrand::Rng;
use futures::{FutureExt, future::ready};
use hall::{
    Bench, Hall, Inbox, Ledger, Outcome, Slip, Weather,
    town::{Card, Town, server, set, versioned},
};

const TENANT_METERS: [Meter; 3] = [
    Meter::TenantsAsked,
    Meter::TenantsAnswered,
    Meter::TenantsRefused,
];
const LOCATION_METERS: [Meter; 3] = [
    Meter::LocationsAsked,
    Meter::LocationsAnswered,
    Meter::LocationsRefused,
];
const GRANULE_METERS: [Meter; 3] = [
    Meter::GranulesAsked,
    Meter::GranulesAnswered,
    Meter::GranulesRefused,
];

#[derive(Clone)]
struct NameAsked {
    name: &'static [u8],
    since: Option<Version>,
}

type NameSlip = Slip<NameAsked, i64>;

impl TenantQuery for NameSlip {
    fn name(&self) -> Bytes {
        Bytes::from_static(self.asked.name)
    }

    fn since(&self) -> Option<Version> {
        self.asked.since
    }

    fn answer(self, id: i64) {
        self.answered(id);
    }
}

type Shard = (Vec<u8>, Vec<u8>, usize);
type LocationSlip = Slip<Wish, Vec<Shard>>;

impl LocationQuery<Card> for LocationSlip {
    fn wish(&self) -> &Wish {
        &self.asked
    }

    fn answer(self, locations: &[Location<Card>]) {
        let shards = locations.iter().map(|location| {
            (
                location.begin.to_vec(),
                location.end.to_vec(),
                location.hosts.len(),
            )
        });
        self.answered(shards.collect());
    }
}

struct GranulesAsked {
    wish: Wish,
    purpose: Purpose,
}

type GranuleSlip = Slip<GranulesAsked, Granules>;

impl GranuleQuery for GranuleSlip {
    fn wish(&self) -> &Wish {
        &self.asked.wish
    }

    fn purpose(&self) -> Purpose {
        self.asked.purpose
    }

    fn answer(self, granules: Granules) {
        self.answered(granules);
    }
}

type RejoinSlip = Slip<(Uid, &'static [u8]), Residence>;

impl RejoinQuery for RejoinSlip {
    fn server(&self) -> Uid {
        self.asked.0
    }

    fn datacenter(&self) -> Option<Bytes> {
        Some(Bytes::from_static(self.asked.1))
    }

    fn locality_key(&self) -> Bytes {
        [b"\xff/tagLocalityList/", self.asked.1].concat().into()
    }

    fn answer(self, rejoin: &Rejoin) {
        self.answered(rejoin.residence);
    }
}

type MetricsSlip = Slip<Option<Promise<i64>>, i64>;

impl MetricsQuery for MetricsSlip {
    type Metrics = i64;

    fn ask(&self) -> Option<Operation<i64>> {
        self.asked
            .as_ref()
            .map(|metrics| metrics.promised().boxed_local())
    }

    fn answer(self, metrics: i64) {
        self.answered(metrics);
    }
}

#[derive(Clone, Default)]
struct Ground {
    boundaries: Rc<RefCell<Vec<Row>>>,
    workers: Town,
    met: Rc<RefCell<Vec<Uid>>>,
    visited: Rc<RefCell<Vec<Vec<u8>>>>,
    limits: Rc<RefCell<Vec<(KeyRange, i32)>>>,
    maps: Rc<RefCell<Vec<Folding>>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Folding {
    Taken,
    Opened,
    Dropped,
}

#[derive(Clone, Default)]
struct GranuleOffice {
    inbox: Inbox<GranuleSlip>,
    ground: Ground,
}

struct Survey {
    ground: Ground,
    host: Bench,
}

impl Drop for Survey {
    fn drop(&mut self) {
        self.ground.maps.borrow_mut().push(Folding::Dropped);
    }
}

impl GranuleMap for Survey {
    fn open(&self) {
        self.ground.maps.borrow_mut().push(Folding::Opened);
    }

    fn boundaries(&self, keys: &KeyRange, limit: i32, _purpose: Purpose) -> Operation<Boundaries> {
        self.ground.limits.borrow_mut().push((keys.clone(), limit));
        let boundaries = Boundaries {
            rows: self.ground.boundaries.borrow().clone(),
            extent: Extent::Part,
        };
        self.host
            .pause(0.1, Priority::DEFAULT_DELAY)
            .map(|paused| paused.map(|()| boundaries))
            .boxed_local()
    }

    fn worker(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        self.ground.visited.borrow_mut().push(key.to_vec());
        ready(Ok(self.ground.workers.get(key))).boxed_local()
    }
}

impl TenantDesk for Hall<Inbox<NameSlip>> {
    type Query = NameSlip;

    fn next_tenant_query(&self) -> Operation<NameSlip> {
        self.desk.next()
    }
}

impl LocationDesk for Hall<Inbox<LocationSlip>> {
    type Query = LocationSlip;

    fn next_location_query(&self) -> Operation<LocationSlip> {
        self.desk.next()
    }
}

impl GranuleDesk for Hall<GranuleOffice> {
    type Query = GranuleSlip;
    type Map = Survey;

    fn next_granule_query(&self) -> Operation<GranuleSlip> {
        self.desk.inbox.next()
    }

    fn closed_map(&self) -> Survey {
        self.desk.ground.maps.borrow_mut().push(Folding::Taken);
        Survey {
            ground: self.desk.ground.clone(),
            host: self.bench().clone(),
        }
    }

    fn knows_worker(&self, id: Uid) -> bool {
        self.desk.ground.met.borrow().contains(&id)
    }

    fn meet_worker(&self, listing: &[u8]) -> Result<(), Fault> {
        let known = Uid::from(*listing.first_chunk().ok_or(Fault::IO)?);
        self.desk.ground.met.borrow_mut().push(known);
        Ok(())
    }
}

impl RejoinDesk for Hall<Inbox<RejoinSlip>> {
    type Query = RejoinSlip;

    fn next_rejoin_query(&self) -> Operation<RejoinSlip> {
        self.desk.next()
    }
}

impl MetricsDesk for Hall<Inbox<MetricsSlip>> {
    type Query = MetricsSlip;

    fn next_metrics_query(&self) -> Operation<MetricsSlip> {
        self.desk.next()
    }
}

fn with_tenant(id: i64) -> impl Fn(&Hall<Inbox<NameSlip>>) {
    move |hall| add_tenant(hall, id)
}

fn add_tenant<D: Clone + 'static>(hall: &Hall<D>, id: i64) {
    let value = [&id.to_be_bytes()[..], b"tenant"].concat();
    let key = [b"\xff/tenant/map/".as_slice(), &id.to_be_bytes()].concat();
    hall.office().commit(&[set(&key, &value)]);
    hall.gazette();
}

fn name(since: Option<i64>, ledger: &Ledger<i64>) -> NameSlip {
    let since = since.map(Version);
    let name = b"tenant";
    Slip::new(NameAsked { name, since }, ledger)
}

fn wish(tenant: Option<i64>, begin: &[u8], end: Option<&[u8]>) -> Wish {
    Wish {
        tenant,
        since: Some(Version(0)),
        begin: Bytes::copy_from_slice(begin),
        end: end.map(Bytes::copy_from_slice),
        limit: 10,
        direction: Direction::Upwards,
    }
}

fn tenant_hall() -> Hall<Inbox<NameSlip>> {
    let hall = Hall::open();
    hall.adopt(serve::<_, TenantIdService>(hall.clone()).boxed_local());
    hall
}

fn location_hall() -> Hall<Inbox<LocationSlip>> {
    let hall = Hall::open();
    hall.adopt(serve::<_, LocationService>(hall.clone()).boxed_local());
    hall
}

fn granule_hall(rows: Vec<Row>) -> Hall<GranuleOffice> {
    let hall: Hall<GranuleOffice> = Hall::open();
    hall.desk.ground.boundaries.replace(rows);
    hall.adopt(serve::<_, GranuleService>(hall.clone()).boxed_local());
    hall
}

fn refused<T>(code: ErrorCode) -> Vec<Outcome<T>> {
    vec![Outcome::Refused(code)]
}

#[test]
fn a_tenant_is_found_by_its_name() {
    let (hall, ledger) = (tenant_hall(), Ledger::default());
    with_tenant(7)(&hall);
    hall.desk.send(name(Some(100), &ledger));
    assert_eq!(ledger.take(), []);
    hall.bench().step();
    assert_eq!(ledger.take(), [Outcome::Answered(7)]);
    assert_eq!(hall.commits_requested(), 0);
    assert_eq!(hall.counted(TENANT_METERS), [1, 1, 0]);
}

#[test]
fn an_unknown_tenant_is_refused_once_the_latest_changes_are_known() {
    let (hall, ledger) = (tenant_hall(), Ledger::default());
    hall.desk.send(name(None, &ledger));
    hall.bench().step();
    assert_eq!(ledger.take(), []);
    assert_eq!(hall.commits_requested(), 1);
    hall.advance(100);
    assert_eq!(ledger.take(), []);
    hall.advance(101);
    assert_eq!(ledger.take(), refused(ErrorCode::TENANT_NOT_FOUND));
    assert_eq!(
        hall.gazette(),
        ["CommitProxyTenantNotFound TenantName=tenant"]
    );
    assert_eq!(hall.counted(TENANT_METERS), [1, 1, 1]);
}

#[test]
fn only_a_version_from_the_future_is_awaited_for_a_limited_time() {
    let (hall, ledger) = (tenant_hall(), Ledger::default());
    hall.desk.send(name(Some(102), &ledger));
    hall.bench().settle();
    assert_eq!(ledger.take(), refused(ErrorCode::FUTURE_VERSION));
    assert_eq!(hall.counted(TENANT_METERS), [1, 1, 1]);
    hall.desk.send(name(Some(101), &ledger));
    hall.bench().settle();
    assert_eq!(ledger.take(), []);
    hall.close();
    assert_eq!(ledger.take(), [Outcome::Abandoned]);
}

#[test]
fn too_many_waiting_questions_are_refused() {
    let (hall, ledger) = (tenant_hall(), Ledger::default());
    hall.tune(|tuning| tuning.tenants_waiting = 1);
    (0..4).for_each(|_| hall.desk.send(name(None, &ledger)));
    let limit = Outcome::Refused(ErrorCode::COMMIT_PROXY_MEMORY_LIMIT_EXCEEDED);
    assert_eq!(ledger.take(), [limit.clone(), limit]);
    assert_eq!(hall.counted(TENANT_METERS), [2, 0, 2]);
    let gazette = hall.gazette();
    let event = "anonymous ProxyGetTenantRequestThresholdExceeded";
    assert_eq!(gazette, [event, event]);
}

#[test]
fn simulated_trouble_refuses_questions_unless_the_simulation_hurries() {
    let (hall, ledger) = (tenant_hall(), Ledger::default());
    hall.bench().weather.set(Weather::Rough);
    hall.desk.send(name(None, &ledger));
    let code = ErrorCode::COMMIT_PROXY_MEMORY_LIMIT_EXCEEDED;
    assert_eq!(ledger.take(), refused(code));
    hall.hurry();
    hall.desk.send(name(None, &ledger));
    assert_eq!(ledger.take(), []);
}

#[test]
fn locations_are_trouble_free_only_outside_simulation_or_for_data_distribution() {
    let (hall, ledger) = (location_hall(), Ledger::default());
    let code = ErrorCode::COMMIT_PROXY_MEMORY_LIMIT_EXCEEDED;
    hall.bench().weather.set(Weather::Rough);
    hall.hurry();
    hall.desk.send(Slip::new(wish(None, b"a", None), &ledger));
    assert_eq!(ledger.take(), refused(code));
    assert_eq!(hall.counted(LOCATION_METERS), [0, 0, 1]);
    let vital = Wish {
        limit: 100,
        ..wish(None, b"a", None)
    };
    hall.desk.send(Slip::new(vital, &ledger));
    hall.bench().setting.set(Setting::Real);
    hall.desk.send(Slip::new(wish(None, b"a", None), &ledger));
    hall.bench().settle();
    let answer = Outcome::Answered(vec![(b"".to_vec(), b"m".to_vec(), 2)]);
    assert_eq!(ledger.take(), [answer.clone(), answer]);
    assert_eq!(hall.counted(LOCATION_METERS), [2, 2, 1]);
}

#[test]
fn locations_come_back_for_every_kind_of_wish() {
    let (hall, ledger) = (location_hall(), Ledger::default());
    let first = (b"".to_vec(), b"m".to_vec(), 2);
    let last = (b"m".to_vec(), b"\xff\xff".to_vec(), 2);
    let asked = |begin: &[u8], end: Option<&[u8]>, limit, direction| {
        let wish = Wish {
            limit,
            direction,
            ..wish(None, begin, end)
        };
        hall.desk.send(Slip::new(wish, &ledger));
        hall.bench().settle();
        ledger.take()
    };
    let (up, down) = (Direction::Upwards, Direction::Downwards);
    let answered = |shards: &[&Shard]| {
        vec![Outcome::Answered(
            shards.iter().copied().cloned().collect::<Vec<_>>(),
        )]
    };
    assert_eq!(asked(b"m", None, 10, up), answered(&[&last]));
    assert_eq!(asked(b"m", None, 10, down), answered(&[&first]));
    assert_eq!(asked(b"a", Some(b"z"), 10, up), answered(&[&first, &last]));
    assert_eq!(
        asked(b"a", Some(b"z"), 10, down),
        answered(&[&last, &first])
    );
    assert_eq!(asked(b"a", Some(b"z"), 1, down), answered(&[&last]));
    assert_eq!(asked(b"a", Some(b"z"), 0, up), answered(&[]));
    assert_eq!(asked(b"a", Some(b"z"), -5, up), answered(&[]));
    assert_eq!(asked(b"z", Some(b"a"), 10, up), answered(&[]));
}

#[test]
fn a_stranger_gets_no_locations() {
    let (hall, ledger) = (location_hall(), Ledger::default());
    let later = Wish {
        since: Some(Version(103)),
        ..wish(Some(9), b"a", None)
    };
    hall.desk.send(Slip::new(later.clone(), &ledger));
    hall.bench().settle();
    hall.advance(102);
    assert_eq!(ledger.take(), []);
    hall.advance(103);
    assert_eq!(ledger.take(), refused(ErrorCode::TENANT_NOT_FOUND));
    let event = "CommitProxyTenantNotFound Tenant=9 Context=GetKeyServerLocation";
    assert_eq!(hall.gazette(), [event]);
    hall.desk.send(Slip::new(
        Wish {
            since: Some(Version(110)),
            ..later
        },
        &ledger,
    ));
    hall.bench().settle();
    add_tenant(&hall, 9);
    hall.advance(104);
    assert_eq!(ledger.take().len(), 1);
    assert_eq!(hall.gazette(), Vec::<String>::new());
    assert_eq!(hall.counted(LOCATION_METERS), [2, 2, 0]);
}

fn boundary(key: &[u8], worker: Option<u16>) -> Row {
    Row {
        key: Bytes::copy_from_slice(key),
        value: worker
            .map_or_else(Vec::new, |number| versioned(&[&server(number).encoded()]))
            .into(),
    }
}

fn survey(purpose: Purpose, wish: Wish, ledger: &Ledger<Granules>) -> GranuleSlip {
    Slip::new(GranulesAsked { wish, purpose }, ledger)
}

fn listing(number: u16) -> (Vec<u8>, [u8; 16]) {
    let id = server(number).encoded();
    ([b"\xff\x02/bwList/".as_slice(), &id].concat(), id)
}

fn mapped() -> Vec<Row> {
    vec![
        boundary(b"a", Some(1)),
        boundary(b"b", Some(2)),
        boundary(b"c", Some(1)),
        boundary(b"d", None),
    ]
}

#[test]
fn granules_come_with_each_worker_once() {
    let (hall, ledger) = (granule_hall(mapped()), Ledger::default());
    let ground = &hall.desk.ground;
    ground.met.borrow_mut().push(server(2));
    let (key, value) = listing(1);
    ground.workers.set(&key, &value);
    let asked = wish(None, b"a", Some(b"d"));
    hall.desk
        .inbox
        .send(survey(Purpose::Reading, asked, &ledger));
    hall.bench().settle();
    let granule = |begin: &'static [u8], end: &'static [u8], worker| Granule {
        begin: Bytes::from_static(begin),
        end: Bytes::from_static(end),
        worker: server(worker),
    };
    let granules = Granules {
        found: vec![
            granule(b"a", b"b", 1),
            granule(b"b", b"c", 2),
            granule(b"c", b"d", 1),
        ],
        workers: vec![server(1), server(2)],
        extent: Extent::Part,
    };
    assert_eq!(ledger.take(), [Outcome::Answered(granules)]);
    assert_eq!(ground.visited.take(), [key]);
    assert_eq!(hall.counted(GRANULE_METERS), [1, 1, 0]);
}

#[test]
fn an_outline_skips_what_is_not_kept_in_granules() {
    let rows = vec![
        boundary(b"a", None),
        boundary(b"b", Some(0)),
        boundary(b"c", Some(3)),
        boundary(b"d", None),
    ];
    let (hall, ledger) = (granule_hall(rows), Ledger::default());
    let asked = wish(None, b"a", Some(b"d"));
    hall.desk
        .inbox
        .send(survey(Purpose::Outlining, asked, &ledger));
    hall.bench().settle();
    let granule = |begin: &'static [u8], end: &'static [u8]| Granule {
        begin: Bytes::from_static(begin),
        end: Bytes::from_static(end),
        worker: Uid::default(),
    };
    let granules = Granules {
        found: vec![granule(b"b", b"c"), granule(b"c", b"d")],
        workers: vec![],
        extent: Extent::Part,
    };
    assert_eq!(ledger.take(), [Outcome::Answered(granules)]);
    assert_eq!(hall.desk.ground.visited.take(), Vec::<Vec<u8>>::new());
}

#[test]
fn granules_that_cannot_be_read_are_refused() {
    let refusal = |rows| {
        let (hall, ledger) = (granule_hall(rows), Ledger::default());
        let asked = wish(None, b"a", Some(b"d"));
        hall.desk
            .inbox
            .send(survey(Purpose::Reading, asked, &ledger));
        hall.bench().settle();
        assert_eq!(hall.counted(GRANULE_METERS), [1, 1, 0]);
        assert_eq!(hall.failure(), None);
        let visits = hall.desk.ground.visited.take().len();
        (ledger.take(), visits)
    };
    let too_old = || refused(ErrorCode::BLOB_GRANULE_TRANSACTION_TOO_OLD);
    let hole = vec![
        boundary(b"a", Some(1)),
        boundary(b"b", None),
        boundary(b"c", Some(2)),
        boundary(b"d", None),
    ];
    assert_eq!(refusal(hole), (too_old(), 1));
    let unassigned = vec![boundary(b"a", Some(0)), boundary(b"b", None)];
    assert_eq!(refusal(unassigned), (too_old(), 0));
    let gone = refused(ErrorCode::BLOB_GRANULE_REQUEST_FAILED);
    assert_eq!(refusal(mapped()), (gone, 2));
    let broken = refused(ErrorCode::INTERNAL_ERROR);
    assert_eq!(refusal(vec![boundary(b"a", Some(1))]), (broken, 0));
    let nothing = Granules {
        found: vec![],
        workers: vec![],
        extent: Extent::Part,
    };
    assert_eq!(refusal(vec![]), (vec![Outcome::Answered(nothing)], 0));
}

#[test]
fn a_granule_map_is_taken_on_arrival_and_opened_after_admission() {
    let (hall, ledger) = (granule_hall(mapped()), Ledger::default());
    let asked = wish(None, b"a", None);
    let query = survey(Purpose::Reading, asked, &ledger);
    hall.desk.inbox.send(query);
    let maps = &hall.desk.ground.maps;
    assert_eq!(maps.take(), [Folding::Taken]);
    hall.bench().settle();
    assert_eq!(maps.take(), [Folding::Opened, Folding::Dropped]);
    assert_eq!(ledger.take().len(), 1);
}

#[test]
fn unsupported_granule_wishes_are_refused_at_once() {
    let (hall, ledger) = (granule_hall(mapped()), Ledger::default());
    let backwards = Wish {
        direction: Direction::Downwards,
        ..wish(None, b"a", None)
    };
    let wishes = [
        backwards,
        wish(None, b"b", Some(b"b")),
        wish(None, b"b", Some(b"a")),
    ];
    for asked in wishes {
        hall.desk
            .inbox
            .send(survey(Purpose::Reading, asked, &ledger));
        assert_eq!(ledger.take(), refused(ErrorCode::UNSUPPORTED_OPERATION));
        let maps = hall.desk.ground.maps.take();
        assert_eq!(maps, [Folding::Taken, Folding::Dropped]);
    }
    assert_eq!(hall.counted(GRANULE_METERS), [3, 3, 0]);
}

#[test]
fn granule_limits_and_keys_are_adjusted_like_upstream() {
    let (hall, ledger) = (granule_hall(vec![]), Ledger::default());
    add_tenant(&hall, 7);
    let read = |limit, asked: Wish| {
        let asked = Wish { limit, ..asked };
        hall.desk
            .inbox
            .send(survey(Purpose::Reading, asked, &ledger));
        hall.bench().settle();
        hall.desk.ground.limits.take()
    };
    let single = KeyRange::single(Bytes::from_static(b"a"));
    let one = || wish(None, b"a", None);
    assert_eq!(read(10, one()), [(single.clone(), 11)]);
    assert_eq!(read(i32::MAX, one()), [(single.clone(), 21)]);
    assert_eq!(read(0, one()), [(single.clone(), 3)]);
    assert_eq!(read(i32::MIN, one()), [(single.clone(), 3)]);
    let prefix = Bytes::copy_from_slice(&7_i64.to_be_bytes());
    let inside = wish(Some(7), b"a", None);
    assert_eq!(read(10, inside), [(single.prefixed(&prefix), 11)]);
    assert_eq!(hall.failure(), None);
    assert_eq!(read(10, wish(None, b"\xff\xff", None)), []);
    assert_eq!(hall.failure(), Some(ErrorCode::INTERNAL_ERROR));
}

#[test]
fn rejoining_servers_are_told_their_tags() {
    let hall: Hall<Inbox<RejoinSlip>> = Hall::staffed();
    let ledger = Ledger::default();
    hall.adopt(serve_rejoins(hall.clone()).boxed_local());
    hall.desk
        .send(Slip::new((server(1), b"here".as_slice()), &ledger));
    assert_eq!(hall.gazette(), Vec::<String>::new());
    hall.make_ready();
    let unlisted = "anonymous SSRejoinedWithUnknownLocality Tag=0:1 DcId=here";
    assert_eq!(hall.gazette(), ["ProxyReadyForReads", unlisted]);
    assert_eq!(ledger.take(), [Outcome::Answered(Residence::Unlisted)]);
    hall.town()
        .set(b"\xff/tagLocalityList/there", &versioned(&[&[4]]));
    hall.desk
        .send(Slip::new((server(1), b"there".as_slice()), &ledger));
    let moved = "anonymous SSRejoinedWithChangedLocality Tag=0:1 DcId=there NewLocality=4";
    assert_eq!(hall.gazette(), [moved]);
    assert_eq!(ledger.take().len(), 1);
    hall.desk
        .send(Slip::new((server(99), b"here".as_slice()), &ledger));
    assert_eq!(ledger.take(), refused(ErrorCode::WORKER_REMOVED));
}

#[test]
fn distribution_metrics_are_passed_on_one_at_a_time() {
    let hall: Hall<Inbox<MetricsSlip>> = Hall::open();
    let ledger = Ledger::default();
    hall.adopt(relay_metrics(hall.clone()).boxed_local());
    let (first, second) = (Promise::default(), Promise::default());
    let ask = |metrics: Option<&Promise<i64>>| {
        hall.desk.send(Slip::new(metrics.cloned(), &ledger));
    };
    ask(None);
    assert_eq!(ledger.take(), refused(ErrorCode::DD_NOT_FOUND));
    ask(Some(&first));
    ask(Some(&second));
    second.settle(Err(Fault::genuine(ErrorCode::BROKEN_PROMISE)));
    assert_eq!(ledger.take(), []);
    first.settle(Ok(5));
    let broken = Outcome::Refused(ErrorCode::BROKEN_PROMISE);
    assert_eq!(ledger.take(), [Outcome::Answered(5), broken]);
}

#[test]
fn a_closed_request_stream_ends_its_service() {
    let hall = tenant_hall();
    hall.desk.close(ErrorCode::BROKEN_PROMISE);
    assert_eq!(hall.failure(), Some(ErrorCode::BROKEN_PROMISE));
}

#[test]
fn a_dying_proxy_answers_or_abandons_every_question_once() {
    let mut rng = Rng::with_seed(9);
    let mut abandoned = 0;
    for _ in 0..500 {
        let count = rng.usize(1..12);
        let since = [None, Some(100), Some(101), Some(300)];
        let (tenants, names) = (tenant_hall(), Ledger::default());
        for _ in 0..count {
            tenants.desk.send(name(since[rng.usize(..4)], &names));
        }
        tenants.close_at_random(&mut rng);
        let (locations, shards) = (location_hall(), Ledger::default());
        let (granules, found) = (granule_hall(mapped()), Ledger::default());
        for _ in 0..count {
            let asked = Wish {
                since: since[rng.usize(..4)].map(Version),
                ..wish([None, Some(9)][rng.usize(..2)], b"a", None)
            };
            locations.desk.send(Slip::new(asked.clone(), &shards));
            let slip = survey(Purpose::Reading, asked, &found);
            granules.desk.inbox.send(slip);
        }
        locations.close_at_random(&mut rng);
        granules.close_at_random(&mut rng);
        let metrics: Hall<Inbox<MetricsSlip>> = Hall::open();
        let numbers = Ledger::default();
        metrics.adopt(relay_metrics(metrics.clone()).boxed_local());
        metrics
            .desk
            .send(Slip::new(Some(Promise::default()), &numbers));
        metrics.close();
        let (names, shards, found) = (names.take(), shards.take(), found.take());
        assert_eq!([names.len(), shards.len(), found.len()], [count; 3]);
        assert_eq!(numbers.take(), [Outcome::Abandoned]);
        let lost = |outcomes: Vec<bool>| outcomes.into_iter().filter(|lost| *lost).count();
        abandoned += lost(names.iter().map(|it| *it == Outcome::Abandoned).collect());
        abandoned += lost(found.iter().map(|it| *it == Outcome::Abandoned).collect());
    }
    assert!(abandoned > 100);
}
