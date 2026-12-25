mod hall;

use std::{
    cell::{Cell, RefCell},
    collections::{HashSet, VecDeque},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_commit_proxy::{
    burstiness::{Census, log_burstiness},
    correspondence::{CostDesk, CostReports, QuotaDesk, QuotaReports, correspond},
    exclusions::{ExclusionQuery, Safety, check_exclusion},
    expiry::{IdempotencyDesk, IdempotencyKey, Notice, Tidings, expire_idempotency_ids},
    pops::{PopHistory, Recorded, Recruitment, RemoteDesk, RemoteLogs, follow_remote_logs},
    proxy::{Burstiness, Meter, Proxy, Recovery},
    snapshots::{SnapDesk, SnapQuery, take_snapshot},
    uid::Uid,
    world::StateStore,
};
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    promise::Promise,
};
use fastrand::Rng;
use futures::FutureExt;
use hall::{Hall, Inbox, Ledger, Outcome, Slip};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Post {
    Open,
    Broken,
}

#[derive(Clone)]
struct Mail<T> {
    post: Rc<Cell<Post>>,
    peer: Rc<Cell<Option<Uid>>>,
    asked: Rc<RefCell<Vec<Promise<T>>>>,
}

impl<T> Default for Mail<T> {
    fn default() -> Self {
        Self {
            post: Rc::new(Cell::new(Post::Open)),
            peer: Rc::default(),
            asked: Rc::default(),
        }
    }
}

impl<T: Clone + 'static> Mail<T> {
    fn ask(&self) -> Operation<T> {
        assert!(self.post.get() == Post::Open, "the post takes letters");
        let answer = Promise::default();
        self.asked.borrow_mut().push(answer.clone());
        answer.promised().boxed_local()
    }

    fn only(&self) -> Promise<T> {
        let asked = self.asked.take();
        assert_eq!(asked.len(), 1);
        asked[0].clone()
    }
}

impl CostDesk for Hall<Mail<()>> {
    fn ratekeeper(&self) -> Option<Uid> {
        self.desk.peer.get()
    }

    fn report_costs(&self) -> Operation<()> {
        self.desk.ask()
    }
}

impl QuotaDesk for Hall<Mail<HashSet<i64>>> {
    fn distributor(&self) -> Option<Uid> {
        self.desk.peer.get()
    }

    fn tenants_over_quota(&self) -> Operation<HashSet<i64>> {
        self.desk.ask()
    }
}

#[test]
fn costs_are_reported_again_some_time_after_each_reply() {
    let hall: Hall<Mail<()>> = Hall::staffed();
    let mail = hall.desk.clone();
    hall.adopt(correspond::<_, CostReports>(hall.clone()).boxed_local());
    hall.bench().settle();
    assert_eq!(mail.asked.borrow().len(), 0);
    mail.peer.set(Some(Uid::new(5, 6)));
    hall.change();
    let first = mail.only();
    assert_eq!(
        hall.gazette(),
        ["ProxyRatekeeperChanged RKID=0000000000000005"]
    );
    hall.bench().settle();
    assert_eq!(mail.asked.borrow().len(), 0);
    first.settle(Ok(()));
    assert_eq!(mail.asked.borrow().len(), 0);
    hall.bench().step();
    let lost = mail.only();
    mail.peer.set(None);
    hall.change();
    assert_eq!(hall.gazette(), ["ProxyRatekeeperDied"]);
    lost.settle(Ok(()));
    hall.bench().step();
    assert_eq!(mail.asked.borrow().len(), 0);
    assert_eq!(hall.failure(), None);
    mail.peer.set(Some(Uid::new(7, 0)));
    hall.change();
    mail.only().settle(Err(Fault::genuine(ErrorCode::IO_ERROR)));
    assert_eq!(hall.failure(), Some(ErrorCode::IO_ERROR));
}

#[test]
fn a_new_ratekeeper_gets_its_own_report_at_once() {
    let hall: Hall<Mail<()>> = Hall::staffed();
    let mail = hall.desk.clone();
    mail.peer.set(Some(Uid::new(1, 0)));
    hall.adopt(correspond::<_, CostReports>(hall.clone()).boxed_local());
    assert_eq!(hall.gazette(), Vec::<String>::new());
    let old = mail.only();
    mail.peer.set(Some(Uid::new(2, 0)));
    hall.change();
    let new = mail.only();
    old.settle(Err(Fault::genuine(ErrorCode::IO_ERROR)));
    assert_eq!(hall.failure(), None);
    new.settle(Ok(()));
    hall.bench().step();
    mail.only();
}

#[test]
fn tenants_over_their_quota_are_remembered() {
    let hall: Hall<Mail<HashSet<i64>>> = Hall::staffed();
    let mail = hall.desk.clone();
    mail.peer.set(Some(Uid::new(1, 0)));
    hall.adopt(correspond::<_, QuotaReports>(hall.clone()).boxed_local());
    mail.only().settle(Ok(HashSet::from([4, 9])));
    let over_quota = || hall.books().over_quota.borrow().clone();
    assert_eq!(over_quota(), HashSet::from([4, 9]));
    let learned = "anonymous MonitorTenantsOverStorageQuota NumTenants=2";
    assert_eq!(hall.gazette(), [learned]);
    mail.peer.set(None);
    hall.change();
    assert_eq!(hall.gazette(), ["DataDistributorDied"]);
    assert_eq!(over_quota(), HashSet::from([4, 9]));
}

#[test]
fn pops_are_released_in_order_and_each_once() {
    for seed in 0..500 {
        let mut rng = Rng::with_seed(seed);
        let capacity = rng.usize(1..6);
        let mut history = PopHistory::default();
        assert_eq!(
            history.record(Version(1), Version(1), capacity),
            Recorded::Nothing
        );
        history.start();
        let mut kept: VecDeque<(i64, i64)> = VecDeque::new();
        let (mut committed, mut last) = (0, 0);
        for _ in 0..60 {
            committed += rng.i64(1..5);
            let popped = rng.i64(0..=committed);
            let latest = kept.back().map_or(last, |(_, popped)| *popped);
            let expected = match (popped > latest, kept.len() >= capacity) {
                (false, _) => Recorded::Nothing,
                (true, false) => Recorded::Kept,
                (true, true) => {
                    kept.pop_front();
                    Recorded::OldestDiscarded
                }
            };
            kept.extend((popped > latest).then_some((committed, popped)));
            let recorded = history.record(Version(committed), Version(popped), capacity);
            assert_eq!(recorded, expected);
            let everywhere = committed - rng.i64(0..12);
            let released: Vec<_> = history
                .release(Version(everywhere))
                .into_iter()
                .map(|version| version.0)
                .collect();
            let count = kept.iter().take_while(|(at, _)| *at <= everywhere).count();
            let due: Vec<_> = kept.drain(..count).map(|(_, popped)| popped).collect();
            assert_eq!(released, due);
            last = due.last().copied().unwrap_or(last);
            assert_eq!(history.last(), Version(last));
        }
    }
}

#[derive(Default)]
struct Awaited {
    token: Rc<()>,
}

impl Awaited {
    fn count(&self) -> usize {
        Rc::strong_count(&self.token) - 1
    }
}

#[derive(Clone, Default)]
struct Region {
    logs: Rc<RefCell<Option<Vec<Mail<Version>>>>>,
    recruitment: Rc<Cell<Option<Recruitment>>>,
    popped: Rc<RefCell<Vec<i64>>>,
    awaited: Rc<Awaited>,
}

struct Crew {
    logs: Vec<Mail<Version>>,
    awaited: Rc<Awaited>,
    recruitment: Recruitment,
}

impl RemoteLogs for Crew {
    fn recruitment(&self) -> Recruitment {
        self.recruitment
    }

    fn versions(&self) -> Vec<Operation<Version>> {
        assert_eq!(self.awaited.count(), 0);
        let ask = |log: &Mail<Version>| {
            let (answer, awaited) = (log.ask(), self.awaited.token.clone());
            answer.inspect(move |_| drop(awaited)).boxed_local()
        };
        self.logs.iter().map(ask).collect()
    }
}

impl RemoteDesk for Hall<Region> {
    type Logs = Crew;

    fn remote_logs(&self) -> Option<Crew> {
        let logs = self.desk.logs.borrow().clone();
        logs.map(|logs| Crew {
            logs,
            awaited: self.desk.awaited.clone(),
            recruitment: self.desk.recruitment.get().unwrap_or(Recruitment::Partial),
        })
    }

    fn pop_remotely(&self, through: Version) {
        self.desk.popped.borrow_mut().push(through.0);
    }
}

#[test]
fn the_remote_region_is_popped_as_far_as_all_its_logs_got() {
    let hall: Hall<Region> = Hall::staffed();
    let (first, second) = (Mail::default(), Mail::default());
    let record = |committed, popped| {
        let mut pops = hall.books().pops.borrow_mut();
        pops.record(Version(committed), Version(popped), 100)
    };
    hall.adopt(follow_remote_logs(hall.clone()).boxed_local());
    hall.bench().settle();
    assert_eq!(record(1, 1), Recorded::Nothing);
    hall.desk
        .logs
        .replace(Some(vec![first.clone(), second.clone()]));
    hall.change();
    hall.bench().settle();
    assert_eq!(record(1, 1), Recorded::Nothing);
    hall.desk.recruitment.set(Some(Recruitment::Complete));
    hall.recover(Recovery::ACCEPTING_COMMITS);
    hall.bench().settle();
    assert_eq!(record(1, 1), Recorded::Nothing);
    hall.recover(Recovery::ALL_LOGS_RECRUITED);
    hall.bench().settle();
    for (committed, popped) in [(10, 5), (20, 15), (30, 25)] {
        record(committed, popped);
    }
    first.only().settle(Ok(Version(30)));
    assert_eq!(hall.desk.popped.take(), []);
    second.only().settle(Ok(Version(20)));
    assert_eq!(hall.desk.popped.take(), [5, 15]);
    assert_eq!(hall.books().pops.borrow().last(), Version(15));
    hall.bench().step();
    first.only().settle(Ok(Version(40)));
    let late = second.only();
    hall.change();
    late.settle(Ok(Version(40)));
    assert_eq!(hall.desk.popped.take(), []);
    hall.bench().step();
    first.only().settle(Ok(Version(40)));
    second.only().settle(Ok(Version(40)));
    assert_eq!(hall.desk.popped.take(), [25]);
    assert_eq!(hall.failure(), None);
}

#[test]
fn unanswered_logs_are_awaited_until_the_logs_are_asked_again() {
    let hall: Hall<Region> = Hall::staffed();
    let logs = vec![Mail::default(), Mail::default()];
    let awaited = || hall.desk.awaited.count();
    hall.desk.logs.replace(Some(logs.clone()));
    hall.desk.recruitment.set(Some(Recruitment::Complete));
    hall.adopt(follow_remote_logs(hall.clone()).boxed_local());
    hall.bench().settle();
    assert_eq!(awaited(), 2);
    hall.desk.logs.replace(None);
    hall.change();
    hall.bench().settle();
    assert_eq!(awaited(), 2);
    hall.desk.logs.replace(Some(logs));
    hall.change();
    hall.bench().settle();
    assert_eq!(awaited(), 2);
    hall.close();
    assert_eq!(awaited(), 0);
    assert_eq!(hall.failure(), None);
}

#[test]
fn an_empty_remote_region_releases_everything() {
    let hall: Hall<Region> = Hall::staffed();
    hall.desk.logs.replace(Some(vec![]));
    hall.desk.recruitment.set(Some(Recruitment::Complete));
    hall.books().pops.borrow_mut().start();
    let recorded = hall
        .books()
        .pops
        .borrow_mut()
        .record(Version(9), Version(8), 1);
    assert_eq!(recorded, Recorded::Kept);
    hall.adopt(follow_remote_logs(hall.clone()).boxed_local());
    hall.bench().step();
    assert_eq!(hall.desk.popped.take(), [8]);
}

#[derive(Clone, Default)]
struct IdOffice {
    expired: Inbox<Tidings>,
    expected: Inbox<Tidings>,
    cleared: Rc<RefCell<Vec<i64>>>,
}

impl IdempotencyDesk for Hall<IdOffice> {
    fn next_expired(&self) -> Operation<Tidings> {
        self.desk.expired.next()
    }

    fn next_expected(&self) -> Operation<Tidings> {
        self.desk.expected.next()
    }

    fn clear_idempotency_ids(&self, key: IdempotencyKey) {
        self.desk.cleared.borrow_mut().push(key.version.0);
    }
}

fn tidings(version: i64, notice: Notice) -> Tidings {
    let key = IdempotencyKey {
        version: Version(version),
        batch: 3,
    };
    Tidings { key, notice }
}

#[test]
fn idempotency_ids_are_cleared_when_all_expired_and_forgotten_after_a_while() {
    let hall: Hall<IdOffice> = Hall::staffed();
    let desk = hall.desk.clone();
    hall.adopt(expire_idempotency_ids(hall.clone()).boxed_local());
    desk.expected.send(tidings(1, Notice::Expected(2)));
    desk.expired.send(tidings(1, Notice::Expired));
    assert_eq!(desk.cleared.take(), []);
    desk.expired.send(tidings(1, Notice::Expired));
    assert_eq!(desk.cleared.take(), [1]);
    desk.expected.send(tidings(2, Notice::Expected(1)));
    hall.bench().step();
    hall.bench().step();
    desk.expired.send(tidings(2, Notice::Expired));
    assert_eq!(desk.cleared.take(), []);
    desk.expired.send(tidings(2, Notice::Expired));
    assert_eq!(desk.cleared.take(), []);
    assert_eq!(hall.failure(), None);
    desk.expected.send(tidings(3, Notice::Expected(1)));
    desk.expected.send(tidings(3, Notice::Expected(1)));
    assert_eq!(hall.failure(), Some(ErrorCode::INTERNAL_ERROR));
}

#[derive(Clone, Default)]
struct Turnstile(Rc<Cell<i64>>);

impl Census for Hall<Turnstile> {
    fn count_clients_anew(&self) -> i64 {
        self.desk.0.take()
    }
}

#[test]
fn burstiness_is_logged_unless_a_counter_was_reset() {
    let hall: Hall<Turnstile> = Hall::staffed();
    let meters = [
        Meter::BatchesReceived,
        Meter::TransactionsReceived,
        Meter::Mutations,
        Meter::MutationBytes,
    ];
    let record = |totals: [i64; 4]| {
        meters
            .into_iter()
            .zip(totals)
            .for_each(|(meter, total)| hall.meter(meter, total));
    };
    record([1, 1, 1, 1]);
    hall.adopt(log_burstiness(hall.clone()).boxed_local());
    record([2, 4, 6, 8]);
    hall.desk.0.set(7);
    hall.bench().step();
    let logged = "anonymous ProxyDetailedMetrics Elapsed=5 CommitBatchIn=1 TxnCommitIn=3 \
                  Mutations=5 MutationBytes=7 UniqueClients=7";
    assert_eq!(hall.gazette(), [logged]);
    record([9, 9, 9, 7]);
    hall.desk.0.set(3);
    hall.bench().step();
    assert_eq!(hall.gazette(), Vec::<String>::new());
    assert_eq!(hall.desk.0.get(), 3);
    hall.tune(|tuning| tuning.burstiness = Burstiness::Ignored);
    hall.bench().step();
    assert_eq!(hall.gazette().len(), 1);
    assert!(!hall.bench().step());
}

type SnapSlip = Slip<&'static [u8], ()>;

impl SnapQuery for SnapSlip {
    fn payload(&self) -> Bytes {
        Bytes::from_static(self.asked)
    }

    fn id(&self) -> Uid {
        Uid::new(1, 2)
    }

    fn done(self) {
        self.answered(());
    }
}

impl SnapDesk for Hall<Mail<()>> {
    fn distribute_snapshot(&self, _payload: &[u8], _id: Uid) -> Option<Operation<()>> {
        self.desk.peer.get().map(|_| self.desk.ask())
    }
}

fn snapshot(hall: &Hall<Mail<()>>, payload: &'static [u8]) -> Ledger<()> {
    let ledger = Ledger::default();
    let query = Slip::new(payload, &ledger);
    hall.adopt(take_snapshot(hall.clone(), query).boxed_local());
    ledger
}

fn snap_hall() -> Hall<Mail<()>> {
    let hall: Hall<Mail<()>> = Hall::staffed();
    hall.desk.peer.set(Some(Uid::new(1, 0)));
    hall
}

fn kinds(gazette: Vec<String>) -> Vec<String> {
    let kinds = gazette.iter().filter_map(|event| {
        let kind = event.trim_start_matches("anonymous ").split(' ').next()?;
        Some(kind.trim_start_matches("SnapCommitProxy_").to_owned())
    });
    kinds.collect()
}

#[test]
fn a_snapshot_is_passed_to_the_distributor() {
    let hall = snap_hall();
    let ledger = snapshot(&hall, b"/bin/copy --to there");
    assert_eq!(ledger.take(), []);
    hall.desk.only().settle(Ok(()));
    assert_eq!(ledger.take(), [Outcome::Answered(())]);
    let told = " SnapPayload=/bin/copy --to there SnapUID=0000000000000001";
    let gazette = hall.gazette();
    assert_eq!(
        gazette[0],
        format!("anonymous SnapCommitProxy_SnapReqEnter{told}")
    );
    let expected = [
        "SnapReqEnter",
        "BinPath",
        "Element",
        "Element",
        "SnapReqExit",
    ];
    assert_eq!(kinds(gazette), expected);
}

#[test]
fn unsuitable_snapshots_are_refused() {
    let refusal = |hall: &Hall<Mail<()>>, payload| {
        let outcome = snapshot(hall, payload).take();
        (outcome, kinds(hall.gazette()).split_off(4).join(" "))
    };
    let refused = |code, kind: &str| {
        let events = format!("{kind} SnapReqError SnapReqExit");
        (vec![Outcome::Refused(code)], events)
    };
    let hall = snap_hall();
    let unlisted = refused(ErrorCode::SNAP_PATH_NOT_WHITELISTED, "WhiteListCheckFailed");
    assert_eq!(refusal(&hall, b"/bin/other"), unlisted);
    assert_eq!(refusal(&hall, b""), unlisted);
    hall.recover(Recovery::ALL_LOGS_RECRUITED);
    let unrecovered = refused(
        ErrorCode::SNAP_NOT_FULLY_RECOVERED_UNSUPPORTED,
        "ClusterNotFullyRecovered",
    );
    assert_eq!(refusal(&hall, b"/bin/snap"), unrecovered);
    hall.recover(Recovery::FULLY_RECOVERED);
    let quorum = refused(
        ErrorCode::SNAP_LOG_ANTI_QUORUM_UNSUPPORTED,
        "LogAntiQuorumNotSupported",
    );
    let absent = refused(ErrorCode::DD_NOT_FOUND, "DataDistributorNotPresent");
    hall.desk.peer.set(None);
    let cases = [
        (b"1".as_slice(), &quorum),
        (b" +2x", &quorum),
        (b"0", &absent),
        (b"-3", &absent),
        (b"none", &absent),
    ];
    for (value, expected) in cases {
        hall.town().set(b"\xff/conf/log_anti_quorum", value);
        hall.gazette();
        assert_eq!(&refusal(&hall, b"/bin/snap"), expected);
    }
}

#[test]
fn only_doubtful_snapshots_are_retried_and_with_growing_pauses() {
    let hall = snap_hall();
    let ledger = snapshot(&hall, b"/bin/snap");
    let doubt = || Err(Fault::genuine(ErrorCode::REQUEST_MAYBE_DELIVERED));
    let mut waited = vec![];
    for _ in 0..2 {
        hall.desk.only().settle(doubt());
        let before = hall.bench().now();
        hall.bench().step();
        waited.push(hall.bench().now() - before);
    }
    assert_eq!(waited, [0.5, 1.0]);
    assert_eq!(ledger.take(), []);
    hall.desk.only().settle(doubt());
    let refused = |code| [Outcome::Refused(code)];
    assert_eq!(ledger.take(), refused(ErrorCode::REQUEST_MAYBE_DELIVERED));
    let ledger = snapshot(&hall, b"/bin/snap");
    let failed = Err(Fault::genuine(ErrorCode::BROKEN_PROMISE));
    hall.desk.only().settle(failed);
    assert_eq!(ledger.take(), refused(ErrorCode::BROKEN_PROMISE));
}

#[test]
fn a_failed_assertion_below_a_snapshot_refuses_it() {
    let hall = snap_hall();
    let broken = [Outcome::Refused(ErrorCode::INTERNAL_ERROR)];
    let ledger = snapshot(&hall, b"/bin/snap");
    let asked = hall.desk.only();
    hall.desk.post.set(Post::Broken);
    asked.settle(Err(Fault::genuine(ErrorCode::REQUEST_MAYBE_DELIVERED)));
    hall.bench().step();
    assert_eq!(ledger.take(), broken);
    hall.gazette();
    assert_eq!(snapshot(&hall, b"/bin/snap").take(), broken);
    assert_eq!(
        kinds(hall.gazette()).split_off(4),
        ["SnapReqError", "SnapReqExit"]
    );
    assert_eq!(hall.failure(), None);
}

#[test]
fn a_cancelled_snapshot_is_abandoned_and_logged() {
    let hall = snap_hall();
    let ledger = snapshot(&hall, b"/bin/snap");
    hall.gazette();
    hall.close();
    assert_eq!(ledger.take(), [Outcome::Abandoned]);
    assert_eq!(
        kinds(hall.gazette()),
        ["DDSnapResponseError", "SnapReqError"]
    );
    let ledger = snapshot(&hall, b"/bin/snap");
    let doubt = Fault::genuine(ErrorCode::REQUEST_MAYBE_DELIVERED);
    let asked = hall.desk.asked.take();
    asked[1].settle(Err(doubt));
    hall.gazette();
    hall.close();
    assert_eq!(ledger.take(), [Outcome::Abandoned]);
    assert_eq!(kinds(hall.gazette()), ["SnapReqError"]);
    assert_eq!(hall.failure(), None);
}

#[derive(Clone, Default)]
struct Safeties {
    distributor: Mail<Safety>,
    blob_manager: Mail<Safety>,
}

type SafetySlip = Slip<Safeties, Safety>;

impl ExclusionQuery for SafetySlip {
    fn ask_distributor(&self) -> Option<Operation<Safety>> {
        let distributor = &self.asked.distributor;
        distributor.peer.get().map(|_| distributor.ask())
    }

    fn blob_manager(&self) -> Option<Uid> {
        self.asked.blob_manager.peer.get()
    }

    fn ask_blob_manager(&self) -> Operation<Safety> {
        self.asked.blob_manager.ask()
    }

    fn answer(self, safety: Safety) {
        self.answered(safety);
    }
}

fn exclusion(hall: &Hall<Safeties>) -> Ledger<Safety> {
    let ledger = Ledger::default();
    let query = Slip::new(hall.desk.clone(), &ledger);
    hall.adopt(check_exclusion(hall.clone(), query).boxed_local());
    ledger
}

#[test]
fn an_exclusion_is_safe_when_everyone_agrees() {
    let hall: Hall<Safeties> = Hall::staffed();
    let Safeties {
        distributor,
        blob_manager,
    } = hall.desk.clone();
    assert_eq!(exclusion(&hall).take(), [Outcome::Answered(Safety::Unsafe)]);
    assert_eq!(
        kinds(hall.gazette()),
        ["SafetyCheckCommitProxyBegin", "DataDistributorNotPresent"]
    );
    distributor.peer.set(Some(Uid::new(1, 0)));
    let ledger = exclusion(&hall);
    distributor.only().settle(Ok(Safety::Safe));
    assert_eq!(ledger.take(), [Outcome::Answered(Safety::Safe)]);
    blob_manager.peer.set(Some(Uid::new(2, 0)));
    hall.gazette();
    for (first, second, both) in [
        (Safety::Safe, Safety::Safe, Safety::Safe),
        (Safety::Safe, Safety::Unsafe, Safety::Unsafe),
        (Safety::Unsafe, Safety::Safe, Safety::Unsafe),
    ] {
        let ledger = exclusion(&hall);
        distributor.only().settle(Ok(first));
        assert_eq!(ledger.take(), []);
        blob_manager.only().settle(Ok(second));
        assert_eq!(ledger.take(), [Outcome::Answered(both)]);
        let events = [
            "anonymous SafetyCheckCommitProxyBegin",
            "anonymous SafetyCheckCommitProxyBM BMID=0000000000000002",
            "anonymous SafetyCheckCommitProxyFinish",
        ];
        assert_eq!(hall.gazette(), events);
    }
}

#[test]
fn a_failed_or_cancelled_safety_check_is_never_answered_as_safe() {
    let hall: Hall<Safeties> = Hall::staffed();
    let Safeties {
        distributor,
        blob_manager,
    } = hall.desk.clone();
    [&distributor, &blob_manager]
        .iter()
        .for_each(|mail| mail.peer.set(Some(Uid::new(1, 0))));
    let failed = || Err(Fault::genuine(ErrorCode::REQUEST_MAYBE_DELIVERED));
    let refused = [Outcome::Refused(ErrorCode::REQUEST_MAYBE_DELIVERED)];
    let ledger = exclusion(&hall);
    distributor.only().settle(failed());
    assert_eq!(ledger.take(), refused);
    let ledger = exclusion(&hall);
    distributor.only().settle(Ok(Safety::Safe));
    blob_manager.only().settle(failed());
    assert_eq!(ledger.take(), refused);
    let events = kinds(hall.gazette());
    assert_eq!(
        events.last().map(String::as_str),
        Some("SafetyCheckCommitProxyResponseError")
    );
    let ledger = exclusion(&hall);
    hall.gazette();
    hall.close();
    assert_eq!(ledger.take(), [Outcome::Abandoned]);
    assert_eq!(hall.gazette(), Vec::<String>::new());
}

#[test]
fn a_failed_assertion_below_a_safety_check_refuses_it() {
    let hall: Hall<Safeties> = Hall::staffed();
    let Safeties {
        distributor,
        blob_manager,
    } = hall.desk.clone();
    [&distributor, &blob_manager]
        .iter()
        .for_each(|mail| mail.peer.set(Some(Uid::new(1, 0))));
    blob_manager.post.set(Post::Broken);
    let ledger = exclusion(&hall);
    distributor.only().settle(Ok(Safety::Safe));
    assert_eq!(ledger.take(), [Outcome::Refused(ErrorCode::INTERNAL_ERROR)]);
    assert_eq!(hall.failure(), None);
}
