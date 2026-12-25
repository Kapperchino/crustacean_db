use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    ffi::CStr,
    ops::Range,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
};
use crustacean_storage_server::watches::{
    Claim, Desk, Registry, Signal, Standing, Subject, Traffic, Verdict, WAITER_BYTES, Waiter,
    Watcher, serve, wait, watch,
};
use futures::{
    FutureExt,
    future::{LocalBoxFuture, pending, ready},
};

#[derive(Clone, Copy)]
struct Machine;

impl Host for Machine {
    fn setting(&self) -> Setting {
        Setting::Simulated
    }
    fn spawn(&self, _task: LocalBoxFuture<'static, ()>) {}
    fn now(&self) -> f64 {
        0.0
    }
    fn priority(&self) -> Priority {
        Priority(0)
    }
    fn set_priority(&self, _priority: Priority) {}
    fn pause(&self, seconds: f64, _priority: Priority) -> Operation<()> {
        match seconds > 1.0 {
            true => pending().boxed_local(),
            false => done(),
        }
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
    fn scrutinizes(&self) -> bool {
        false
    }
    fn uniform(&self) -> f64 {
        0.5
    }
    fn between(&self, range: Range<i64>) -> i64 {
        range.start
    }
    fn skewed(&self, range: Range<i64>) -> i64 {
        range.start
    }
    fn report(&self, _event: Event) {}
}

fn done() -> Operation<()> {
    ready(Ok(())).boxed_local()
}

#[derive(Clone, Default)]
struct Log(Rc<RefCell<Vec<String>>>);

impl Log {
    fn note(&self, entry: impl Into<String>) {
        self.0.borrow_mut().push(entry.into());
    }

    fn take(&self) -> Vec<String> {
        self.0.take()
    }
}

struct Lamp {
    log: Log,
    settled: bool,
}

impl Signal for Lamp {
    fn is_settled(&self) -> bool {
        self.settled
    }
    fn fire(&self, version: Version) {
        self.log.note(format!("fire {}", version.0));
    }
    fn cancel(&self) {
        self.log.note("cancel");
    }
}

fn subject() -> Subject {
    Subject {
        tenant: -1,
        key: "key".into(),
    }
}

fn claim(value: Option<&'static str>, version: i64) -> Claim {
    Claim {
        subject: subject(),
        value: value.map(Bytes::from),
        version: Version(version),
    }
}

fn watched(log: &Log) -> Rc<Registry<Lamp>> {
    let registry = Rc::new(Registry::default());
    registry.open(
        claim(Some("old"), 5),
        Lamp {
            log: log.clone(),
            settled: false,
        },
    );
    registry
}

#[test]
fn a_claim_is_judged_by_its_value_and_then_its_version() {
    let registry = watched(&Log::default());
    let judge = |value, version| registry.judge(&claim(value, version));
    assert_eq!(judge(Some("old"), 4), Verdict::Shared);
    assert_eq!(judge(Some("old"), 5), Verdict::Shared);
    assert_eq!(judge(Some("old"), 6), Verdict::Renewed);
    assert_eq!(judge(None, 4), Verdict::Superseded(Version(5)));
    assert_eq!(judge(None, 5), Verdict::Disputed);
    assert_eq!(judge(None, 6), Verdict::Superseding);
    registry.renew(&claim(Some("old"), 9));
    assert_eq!(
        registry.judge(&claim(None, 7)),
        Verdict::Superseded(Version(9))
    );
    let other = Claim {
        subject: Subject {
            tenant: 3,
            ..subject()
        },
        ..claim(None, 5)
    };
    assert_eq!(registry.judge(&other), Verdict::Unwatched);
}

#[test]
fn only_the_last_waiter_ends_a_watch() {
    let log = Log::default();
    let registry = watched(&log);
    let first = registry.sit(&subject());
    let second = registry.sit(&subject());
    registry.stand(&subject(), Standing::Waited);
    assert!(registry.claim_of(&subject()).is_some());
    drop(first);
    registry.stand(&subject(), Standing::Late);
    assert!(registry.claim_of(&subject()).is_some());
    registry.stand(&subject(), Standing::Waited);
    drop(second);
    assert_eq!(registry.claim_of(&subject()), None);
    assert_eq!(log.take(), ["cancel"]);
}

struct Client {
    log: Log,
    registry: Rc<Registry<Lamp>>,
    subject: Subject,
    fired: Option<Result<Version, ErrorCode>>,
    settled: bool,
    patience: f64,
}

impl Client {
    fn new(log: &Log, registry: &Rc<Registry<Lamp>>) -> Self {
        Self {
            log: log.clone(),
            registry: Rc::clone(registry),
            subject: subject(),
            fired: None,
            settled: false,
            patience: 100.0,
        }
    }
}

impl Waiter for Client {
    type Host = Machine;
    type Signal = Lamp;

    fn host(&self) -> &Machine {
        &Machine
    }
    fn registry(&self) -> &Registry<Lamp> {
        &self.registry
    }
    fn subject(&self) -> &Subject {
        &self.subject
    }
    fn count(&self) {}
    fn occupy(&self, bytes: i64) {
        self.log.note(format!("occupy {}", bytes / WAITER_BYTES));
    }
    fn leave(&self) {
        self.log.note("leave");
    }
    fn is_settled(&self) -> bool {
        self.settled
    }
    fn fired(&self) -> Operation<Version> {
        self.fired.map_or_else(
            || pending().boxed_local(),
            |fired| ready(fired.map_err(Fault::genuine)).boxed_local(),
        )
    }
    fn traffic(&self) -> Traffic {
        Traffic::Recent
    }
    fn patience(&self, _traffic: Traffic) -> f64 {
        self.patience
    }
    fn traffic_changed(&self) -> Operation<()> {
        pending().boxed_local()
    }
    fn answer(&self, version: Version) {
        self.log.note(format!("answer {}", version.0));
    }
    fn expire(&self) {
        self.log.note("expire");
    }
    fn refuse(&self, fault: Fault) -> Result<(), Fault> {
        self.log.note("refuse");
        Err(fault)
    }
}

#[test]
fn a_waiter_leaves_after_every_end() {
    let end = |change: fn(&mut Client)| {
        let log = Log::default();
        let registry = watched(&log);
        let mut client = Client::new(&log, &registry);
        change(&mut client);
        let _ = wait(client).now_or_never();
        (log.take(), registry.claim_of(&subject()).is_some())
    };
    let owned = |entries: &[&str]| entries.iter().map(|entry| (*entry).to_owned()).collect();
    let fire: fn(&mut Client) = |client| client.fired = Some(Ok(Version(8)));
    let expire: fn(&mut Client) = |client| client.patience = 1.0;
    let fail: fn(&mut Client) = |client| client.fired = Some(Err(ErrorCode::TENANT_REMOVED));
    let late: fn(&mut Client) = |client| {
        client.fired = Some(Err(ErrorCode::TENANT_REMOVED));
        client.settled = true;
    };
    let abandon: fn(&mut Client) = |_| {};
    assert_eq!(
        end(fire),
        (
            owned(&["occupy 1", "answer 8", "cancel", "leave", "occupy -1"]),
            false
        )
    );
    assert_eq!(
        end(expire),
        (
            owned(&["occupy 1", "expire", "cancel", "leave", "occupy -1"]),
            false
        )
    );
    assert_eq!(
        end(fail),
        (
            owned(&["occupy 1", "cancel", "leave", "occupy -1", "refuse"]),
            false
        )
    );
    assert_eq!(
        end(late),
        (owned(&["occupy 1", "leave", "occupy -1", "refuse"]), true)
    );
    assert_eq!(
        end(abandon),
        (owned(&["occupy 1", "cancel", "leave", "occupy -1"]), false)
    );
}

struct Look {
    latest: i64,
    found: Result<Option<&'static str>, ErrorCode>,
}

struct Eye {
    log: Log,
    registry: Rc<Registry<Lamp>>,
    subject: Subject,
    looks: RefCell<VecDeque<Look>>,
    found: RefCell<Option<Bytes>>,
    occupied: Rc<Cell<i64>>,
    has_room: bool,
}

impl Eye {
    fn new(looks: impl IntoIterator<Item = Look>) -> Self {
        let log = Log::default();
        Self {
            registry: watched(&log),
            log,
            subject: subject(),
            looks: RefCell::new(looks.into_iter().collect()),
            found: RefCell::default(),
            occupied: Rc::default(),
            has_room: true,
        }
    }
}

impl Watcher for Eye {
    type Host = Machine;
    type Signal = Lamp;

    fn host(&self) -> &Machine {
        &Machine
    }
    fn registry(&self) -> &Registry<Lamp> {
        &self.registry
    }
    fn subject(&self) -> &Subject {
        &self.subject
    }
    fn mark(&self, _stage: &'static CStr) {}
    fn admitted(&self, version: Version) -> Operation<()> {
        self.log.note(format!("admit {}", version.0));
        done()
    }
    fn written(&self) -> Version {
        Version(10)
    }
    fn listen(&self) {
        self.log.note("listen");
    }
    fn check_tenant(&self) -> Result<(), Fault> {
        Ok(())
    }
    fn latest(&self) -> Version {
        Version(self.looks.borrow().front().map_or(0, |look| look.latest))
    }
    fn look(&self, _latest: Version) -> Operation<()> {
        let look = self.looks.borrow_mut().pop_front();
        match look.map(|look| look.found) {
            Some(Ok(found)) => {
                self.found.replace(found.map(Bytes::from));
                done()
            }
            Some(Err(code)) => ready(Err(Fault::genuine(code))).boxed_local(),
            None => pending().boxed_local(),
        }
    }
    fn examine(&self) -> Result<(), Fault> {
        Ok(())
    }
    fn report(&self, _latest: Version) {}
    fn found(&self) -> Option<Bytes> {
        self.found.borrow().clone()
    }
    fn has_room(&self) -> bool {
        self.has_room
    }
    fn occupy(&self, bytes: i64) {
        self.occupied.set(self.occupied.get() + bytes);
        self.log.note(format!("occupy {bytes}"));
    }
    fn listen_for_version(&self, version: Version) {
        self.log.note(format!("listen for {}", version.0));
    }
    fn listen_briefly(&self) {}
    fn changed(&self) -> Operation<()> {
        done()
    }
    fn reaching(&self, version: Version) -> Operation<()> {
        self.log.note(format!("reach {}", version.0));
        done()
    }
}

#[test]
fn a_watch_fires_when_another_value_is_seen_no_earlier_than_claimed() {
    let look = |latest, value| Look {
        latest,
        found: Ok(value),
    };
    let eye = Eye::new([look(4, None), look(12, Some("old")), look(13, None)]);
    let (log, occupied) = (eye.log.clone(), Rc::clone(&eye.occupied));
    assert_eq!(watch(eye).now_or_never(), Some(Ok(Version(13))));
    assert_eq!(occupied.get(), 0);
    let bytes = 3 + 3 + 3 + 1312;
    assert_eq!(
        log.take(),
        [
            "admit 5".to_owned(),
            "listen".to_owned(),
            format!("occupy {bytes}"),
            "listen for 10".to_owned(),
            format!("occupy -{bytes}"),
            "listen".to_owned(),
            "reach 10".to_owned(),
            format!("occupy {bytes}"),
            format!("occupy -{bytes}"),
            "listen".to_owned(),
            "reach 10".to_owned(),
        ]
    );
}

#[test]
fn a_watch_looks_again_after_an_old_read_and_ends_without_room() {
    let same = || Look {
        latest: 12,
        found: Ok(Some("old")),
    };
    let old = Look {
        latest: 12,
        found: Err(ErrorCode::TRANSACTION_TOO_OLD),
    };
    let eye = Eye {
        has_room: false,
        ..Eye::new([old, same()])
    };
    assert_eq!(
        watch(eye)
            .now_or_never()
            .map(|end| end.map_err(|fault| fault.code)),
        Some(Err(ErrorCode::WATCH_CANCELLED))
    );
}

struct Counter {
    log: Log,
    registry: Registry<Lamp>,
    claims: RefCell<VecDeque<Claim>>,
    current: RefCell<Claim>,
    found: Option<&'static str>,
}

impl Counter {
    fn serve(claims: impl IntoIterator<Item = Claim>, found: Option<&'static str>) -> Vec<String> {
        let log = Log::default();
        let counter = Self {
            log: log.clone(),
            registry: Registry::default(),
            claims: RefCell::new(claims.into_iter().collect()),
            current: RefCell::new(claim(None, 0)),
            found,
        };
        assert!(serve(counter).now_or_never().is_none());
        log.take()
    }
}

impl Desk for Counter {
    type Signal = Lamp;

    fn registry(&self) -> &Registry<Lamp> {
        &self.registry
    }
    fn asked(&self) -> Operation<()> {
        let claim = self.claims.borrow_mut().pop_front();
        claim.map_or_else(
            || pending().boxed_local(),
            |claim| {
                self.current.replace(claim);
                done()
            },
        )
    }
    fn claim(&self) -> Claim {
        self.current.borrow().clone()
    }
    fn enter(&self) {}
    fn signal(&self) -> Lamp {
        Lamp {
            log: self.log.clone(),
            settled: false,
        }
    }
    fn relabel(&self, _signal: &Lamp) {
        self.log.note("relabel");
    }
    fn watch(&self, _signal: &Lamp) {
        self.log.note("watch");
    }
    fn wait(&self, _signal: &Lamp) {
        self.log.note("wait");
    }
    fn answer(&self, version: Version) {
        self.log.note(format!("answer {}", version.0));
    }
    fn latest(&self) -> Version {
        Version(20)
    }
    fn look(&self, signal: Option<&Lamp>, _latest: Version) -> Operation<()> {
        self.log.note(match signal {
            Some(_) => "look",
            None => "look unlabelled",
        });
        done()
    }
    fn found(&self) -> Option<Bytes> {
        self.found.map(Bytes::from)
    }
    fn refuse(&self, fault: Fault) -> Result<(), Fault> {
        Err(fault)
    }
}

#[test]
fn a_newer_value_replaces_a_watch_and_an_older_one_fires_at_once() {
    assert_eq!(
        Counter::serve(
            [
                claim(Some("a"), 5),
                claim(Some("a"), 6),
                claim(Some("b"), 7),
                claim(Some("a"), 6),
            ],
            None
        ),
        [
            "watch", "wait", "relabel", "wait", "fire 7", "cancel", "watch", "wait", "answer 7"
        ]
    );
}

#[test]
fn the_server_settles_two_values_of_one_version() {
    let claims = [claim(Some("a"), 5), claim(Some("b"), 5)];
    assert_eq!(
        Counter::serve(claims.clone(), Some("a")),
        ["watch", "wait", "look", "answer 20"]
    );
    assert_eq!(
        Counter::serve(claims.clone(), Some("b")),
        ["watch", "wait", "look", "fire 5", "cancel", "watch", "wait"]
    );
    assert_eq!(
        Counter::serve(claims, None),
        ["watch", "wait", "look", "fire 5", "cancel", "answer 20"]
    );
}
