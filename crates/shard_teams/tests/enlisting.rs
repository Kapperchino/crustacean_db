mod bench;

use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use bench::Bench;
use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_shard_teams::{
    enlisting::{
        Aftermath, Agency, Board, Call, Candidate, Hired, Muster, Office, Order, Patience,
        Preference, Role, Store, Survey, Tenant, Worker, enlist, keep_posted, recruit,
    },
    pairing::{Pairing, Partner, Success, Zone},
    recruiting::{Address, Held, Occupation, Resident, Twins},
    roster::ServerId,
    tracker::Answer,
    wiggle::Migration,
};
use futures::{
    FutureExt,
    executor::block_on,
    future::{pending, ready},
};

const PARTNER: Partner = Partner {
    server: ServerId { high: 7, low: 7 },
    version: 70,
};

fn home(port: i64) -> Address {
    Address {
        family: 0,
        high: 0,
        low: 1,
        port,
    }
}

fn zone(name: &'static str) -> Zone {
    Zone {
        datacenter: Some(Bytes::from_static(name.as_bytes())),
        hall: None,
    }
}

struct Applicant(Worker);

impl Applicant {
    fn of(port: i64, datacenter: &'static str) -> Self {
        Self(Worker {
            id: port.to_string(),
            home: home(port),
            address: port.to_string(),
            locality: datacenter.to_string(),
            zone: zone(datacenter),
        })
    }
}

impl Candidate for Applicant {
    fn worker(&self) -> Worker {
        self.0.clone()
    }
}

struct Hire(Result<Partner, Fault>);

impl Hired for Hire {
    fn outcome(&self) -> Result<Partner, Fault> {
        self.0
    }
}

#[derive(Default)]
struct Ledger {
    openings: Cell<i32>,
    ids: Cell<u64>,
    orders: RefCell<Vec<Order>>,
    added: Cell<usize>,
    released: Cell<usize>,
    restarted: Cell<usize>,
}

struct Desk {
    bench: Bench,
    applicant: Applicant,
    ledger: Rc<Ledger>,
    outcome: Result<Partner, Fault>,
    admits: Answer,
    knows: Answer,
}

impl Desk {
    fn answering(outcome: Result<Partner, Fault>) -> Self {
        Self {
            bench: Bench::seeded(3),
            applicant: Applicant::of(1, "a"),
            ledger: Rc::default(),
            outcome,
            admits: Answer::Yes,
            knows: Answer::No,
        }
    }
}

impl Office for Desk {
    type Host = Bench;
    type Candidate = Applicant;
    type Hired = Hire;

    fn host(&self) -> &Bench {
        &self.bench
    }
    fn primary(&self) -> Answer {
        Answer::Yes
    }
    fn patience(&self) -> Patience {
        Patience {
            retry: 1.0,
            twin: 3.0,
        }
    }
    fn candidate(&self) -> &Applicant {
        &self.applicant
    }
    fn openings(&self) -> i32 {
        self.ledger.openings.get()
    }
    fn set_openings(&self, openings: i32) {
        self.ledger.openings.set(openings);
    }
    fn admits(&self) -> Answer {
        self.admits
    }
    fn unique_id(&self) -> ServerId {
        self.ledger.ids.set(self.ledger.ids.get() + 1);
        ServerId {
            high: self.ledger.ids.get(),
            low: 0,
        }
    }
    fn reserve(&self, _interface: ServerId) {}
    fn release(&self, _interface: ServerId) {
        self.ledger.released.set(self.ledger.released.get() + 1);
    }
    fn preference(&self) -> Preference {
        Preference {
            migration: Migration::Disabled,
            has_perpetual: Answer::No,
            suits: Answer::No,
        }
    }
    fn store_name(&self, store: Store) -> String {
        format!("{store:?}")
    }
    fn hire(&self, order: Order) -> Operation<Hire> {
        self.ledger.orders.borrow_mut().push(order);
        ready(Ok(Hire(self.outcome))).boxed_local()
    }
    fn knows(&self, _server: ServerId) -> Answer {
        self.knows
    }
    fn add(&self, _hired: &Hire) {
        self.ledger.added.set(self.ledger.added.get() + 1);
    }
    fn stop_waiting(&self) {}
    fn recruit_again(&self) {
        self.ledger.restarted.set(self.ledger.restarted.get() + 1);
    }
}

fn states(bench: &Bench) -> Vec<String> {
    let events = bench.events.borrow();
    events
        .iter()
        .map(|event| event.kind.to_string_lossy().into_owned())
        .collect()
}

#[test]
fn a_store_follows_the_role_and_the_migration() {
    let gradual = Preference {
        migration: Migration::Gradual,
        has_perpetual: Answer::Yes,
        suits: Answer::Yes,
    };
    let elsewhere = Preference {
        suits: Answer::No,
        ..gradual
    };
    assert_eq!(gradual.store(Role::Server), Store::Perpetual);
    assert_eq!(gradual.store(Role::Twin), Store::Twin);
    assert_eq!(elsewhere.store(Role::Server), Store::Usual);
}

#[test]
fn an_inactive_pairing_takes_no_answers() {
    let pairing = Pairing::default();
    assert_eq!(pairing.held(&zone("a")), Held::Nothing);
    assert_eq!(pairing.settle_server(Some(PARTNER)), Answer::No);
    assert_eq!(pairing.settle_twin(Answer::Yes), Answer::No);
}

#[test]
fn a_cancelled_pairing_answers_both_halves_once() {
    let pairing = Pairing::within(zone("a"));
    assert_eq!(pairing.held(&zone("a")), Held::Here);
    assert_eq!(pairing.held(&zone("b")), Held::Elsewhere);
    pairing.cancel();
    assert_eq!(pairing.settle_twin(Answer::Yes), Answer::No);
    assert_eq!(block_on(pairing.partner()), Ok(None));
    assert_eq!(block_on(pairing.completed()), Ok(()));
    let waited = block_on(pairing.twin_within(&Bench::seeded(1), 3.0));
    assert_eq!(waited, Success::Failed);
}

#[test]
fn a_half_decided_pairing_is_not_cancelled() {
    let pairing = Pairing::within(zone("a"));
    pairing.settle_server(Some(PARTNER));
    pairing.cancel();
    assert_eq!(block_on(pairing.partner()), Ok(Some(PARTNER)));
    assert_eq!(pairing.settle_twin(Answer::Yes), Answer::Yes);
}

#[test]
fn a_hired_server_is_added() {
    let desk = Desk::answering(Ok(PARTNER));
    let (ledger, bench) = (desk.ledger.clone(), desk.bench.clone());
    assert_eq!(block_on(enlist(desk, Role::Server, Rc::default())), Ok(()));
    assert_eq!((ledger.added.get(), ledger.released.get()), (1, 1));
    assert_eq!((ledger.openings.get(), ledger.restarted.get()), (0, 1));
    let expected = Order {
        request: ServerId { high: 2, low: 0 },
        interface: ServerId { high: 1, low: 0 },
        store: Store::Usual,
        partner: None,
    };
    assert_eq!(*ledger.orders.borrow(), [expected]);
    assert_eq!(states(&bench), ["DDRecruiting"; 3]);
}

#[test]
fn a_crowded_worker_is_not_asked() {
    let desk = Desk {
        admits: Answer::No,
        ..Desk::answering(Ok(PARTNER))
    };
    let ledger = desk.ledger.clone();
    assert_eq!(block_on(enlist(desk, Role::Server, Rc::default())), Ok(()));
    assert_eq!((ledger.ids.get(), ledger.restarted.get()), (0, 1));
}

#[test]
fn a_refusal_waits_and_other_faults_end_the_recruitment() {
    let refused = Desk::answering(Err(Fault::genuine(ErrorCode::RECRUITMENT_FAILED)));
    let bench = refused.bench.clone();
    assert_eq!(
        block_on(enlist(refused, Role::Server, Rc::default())),
        Ok(())
    );
    assert_eq!(*bench.pauses.borrow(), [1.0]);
    let fault = Fault::genuine(ErrorCode::IO_ERROR);
    let broken = Desk::answering(Err(fault));
    let ledger = broken.ledger.clone();
    assert_eq!(
        block_on(enlist(broken, Role::Server, Rc::default())),
        Err(fault)
    );
    assert_eq!((ledger.openings.get(), ledger.released.get()), (1, 0));
}

#[test]
fn a_twin_joins_the_server_it_is_paired_with() {
    let pairing = Rc::new(Pairing::within(zone("a")));
    pairing.settle_server(Some(PARTNER));
    let desk = Desk::answering(Ok(PARTNER));
    let ledger = desk.ledger.clone();
    assert_eq!(block_on(enlist(desk, Role::Twin, pairing.clone())), Ok(()));
    let order = ledger.orders.borrow()[0];
    assert_eq!((order.store, order.partner), (Store::Twin, Some(PARTNER)));
    assert_eq!(ledger.added.get(), 1);
    assert_eq!(block_on(pairing.completed()), Ok(()));
}

#[test]
fn a_twin_without_a_server_is_not_hired() {
    let pairing = Rc::new(Pairing::within(zone("a")));
    pairing.settle_server(None);
    let desk = Desk::answering(Ok(PARTNER));
    let ledger = desk.ledger.clone();
    assert_eq!(block_on(enlist(desk, Role::Twin, pairing.clone())), Ok(()));
    assert!(ledger.orders.borrow().is_empty());
    assert_eq!(block_on(pairing.completed()), Ok(()));
}

struct Poster {
    bench: Bench,
    openings: RefCell<VecDeque<i32>>,
    roles: RefCell<VecDeque<Role>>,
    changes: Cell<usize>,
}

impl Board for Poster {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
    fn primary(&self) -> Answer {
        Answer::Yes
    }
    fn topic(&self) -> String {
        "topic".to_string()
    }
    fn idle_delay(&self) -> f64 {
        1.0
    }
    fn openings(&self) -> i32 {
        self.openings.borrow_mut().pop_front().unwrap_or(0)
    }
    fn openings_changed(&self) -> Operation<()> {
        match self.changes.get().checked_sub(1) {
            Some(left) => {
                self.changes.set(left);
                ready(Ok(())).boxed_local()
            }
            None => ready(Err(Fault::CANCELLED)).boxed_local(),
        }
    }
    fn role(&self) -> Role {
        self.roles.borrow_mut().pop_front().unwrap_or(Role::Server)
    }
}

#[test]
fn the_board_shows_who_is_sought() {
    let poster = Poster {
        bench: Bench::seeded(1),
        openings: RefCell::new(VecDeque::from([0, 1, 1])),
        roles: RefCell::new(VecDeque::from([Role::Server, Role::Twin])),
        changes: Cell::new(2),
    };
    let bench = poster.bench.clone();
    assert_eq!(block_on(keep_posted(poster)), Err(Fault::CANCELLED));
    assert_eq!(states(&bench), ["StorageServerRecruitment"; 3]);
    let topics: Vec<_> = bench
        .events
        .borrow()
        .iter()
        .map(|event| event.topic.clone())
        .collect();
    assert_eq!(
        topics,
        [const { Some("topic") }; 3].map(|topic| topic.map(String::from))
    );
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Act {
    Called(Answer, usize),
    Enlisted(Role, Held),
    Sought(Role),
    Killed(usize),
}

#[derive(Clone, Copy)]
enum Supply {
    Ends,
    Stalls,
}

struct Bureau {
    supply: Supply,
    bench: Bench,
    acts: Rc<RefCell<Vec<Act>>>,
    applicants: RefCell<VecDeque<Applicant>>,
    survey: Survey,
    muster: Muster,
    existing: usize,
    role: Cell<Role>,
    checks: Cell<usize>,
    aftermath: Aftermath,
}

impl Bureau {
    fn with(applicants: impl IntoIterator<Item = Applicant>) -> Self {
        Self {
            supply: Supply::Ends,
            bench: Bench::seeded(5),
            acts: Rc::default(),
            applicants: RefCell::new(applicants.into_iter().collect()),
            survey: Survey::default(),
            muster: Muster {
                twin_target: 0,
                healthy_teams: 1,
                datacenters: 0,
            },
            existing: 0,
            role: Cell::new(Role::Server),
            checks: Cell::new(0),
            aftermath: Aftermath::Continuing,
        }
    }

    fn act(&self, act: Act) {
        self.acts.borrow_mut().push(act);
    }
}

impl Agency for Bureau {
    type Host = Bench;
    type Candidate = Applicant;

    fn host(&self) -> &Bench {
        &self.bench
    }
    fn primary(&self) -> Answer {
        Answer::Yes
    }
    fn check_interval(&self) -> f64 {
        5.0
    }
    fn spin_delay(&self) -> f64 {
        0.01
    }
    fn survey(&self) -> Survey {
        self.survey.clone()
    }
    fn name(&self, address: Address) -> String {
        address.port.to_string()
    }
    fn muster(&self) -> Muster {
        self.muster
    }
    fn twins(&self, missing: i32) -> Twins {
        Twins {
            missing: missing.into(),
            existing: self.existing,
            recruiting: match self.role.get() {
                Role::Twin => Answer::Yes,
                Role::Server => Answer::No,
            },
            none_healthy: match self.muster.healthy_teams {
                0 => Answer::Yes,
                _ => Answer::No,
            },
        }
    }
    fn set_role(&self, role: Role) {
        self.role.set(role);
        self.act(Act::Sought(role));
    }
    fn ready(&self) -> Operation<()> {
        match self.checks.get().checked_sub(1) {
            Some(left) => {
                self.checks.set(left);
                ready(Ok(())).boxed_local()
            }
            None => pending().boxed_local(),
        }
    }
    fn call(&self, call: &Call) -> Operation<Rc<Applicant>> {
        self.act(Act::Called(call.critical, call.excluded.len()));
        let applicant = self.applicants.borrow_mut().pop_front();
        match (applicant, self.supply) {
            (Some(applicant), _) => ready(Ok(Rc::new(applicant))).boxed_local(),
            (None, Supply::Ends) => ready(Err(Fault::CANCELLED)).boxed_local(),
            (None, Supply::Stalls) => pending().boxed_local(),
        }
    }
    fn controller_changed(&self) -> Operation<()> {
        pending().boxed_local()
    }
    fn health_changed(&self) -> Operation<()> {
        pending().boxed_local()
    }
    fn restarted(&self) -> Operation<()> {
        pending().boxed_local()
    }
    fn enlist(&self, candidate: &Applicant, role: Role, pairing: Rc<Pairing>) {
        self.act(Act::Enlisted(role, pairing.held(&candidate.0.zone)));
    }
    fn doomed_twin(&self, place: usize) -> Option<ServerId> {
        Some(ServerId {
            high: place as u64,
            low: 0,
        })
    }
    fn kill_twin(&self, place: usize) -> Aftermath {
        self.act(Act::Killed(place));
        self.aftermath
    }
}

#[test]
fn a_twin_is_held_until_a_server_of_its_zone_appears() {
    let bureau = Bureau {
        muster: Muster {
            twin_target: 1,
            healthy_teams: 1,
            datacenters: 0,
        },
        ..Bureau::with([
            Applicant::of(1, "a"),
            Applicant::of(2, "b"),
            Applicant::of(3, "a"),
        ])
    };
    let acts = bureau.acts.clone();
    assert_eq!(block_on(recruit(bureau)), Err(Fault::CANCELLED));
    let called = Act::Called(Answer::No, 0);
    let expected = [
        called.clone(),
        Act::Sought(Role::Twin),
        Act::Enlisted(Role::Twin, Held::Here),
        called.clone(),
        Act::Enlisted(Role::Server, Held::Nothing),
        called.clone(),
        Act::Sought(Role::Server),
        Act::Enlisted(Role::Server, Held::Here),
        called,
    ];
    assert_eq!(*acts.borrow(), expected);
}

#[test]
fn a_crowded_address_is_reported_and_excluded() {
    let tenant = Tenant {
        resident: Resident {
            address: home(1),
            occupation: Occupation::Blocking,
        },
        address: "1".to_string(),
    };
    let bureau = Bureau {
        survey: Survey {
            tenants: vec![tenant.clone(), tenant],
            invalid: vec![home(9)],
            ..Survey::default()
        },
        muster: Muster {
            twin_target: 0,
            healthy_teams: 0,
            datacenters: 0,
        },
        ..Bureau::with([Applicant::of(1, "a")])
    };
    let (acts, bench) = (bureau.acts.clone(), bureau.bench.clone());
    assert_eq!(block_on(recruit(bureau)), Err(Fault::CANCELLED));
    assert_eq!(acts.borrow()[0], Act::Called(Answer::Yes, 2));
    let reported = states(&bench);
    assert!(reported.contains(&"StorageRecruiterTooManySSOnSameAddr".to_string()));
    assert!(reported.contains(&"DDRecruitingEmergency".to_string()));
}

#[test]
fn surplus_twins_die_until_the_collection_is_destroyed() {
    let bureau = Bureau {
        existing: 3,
        muster: Muster {
            twin_target: 1,
            healthy_teams: 1,
            datacenters: 0,
        },
        checks: Cell::new(2),
        aftermath: Aftermath::Destroyed,
        supply: Supply::Stalls,
        ..Bureau::with([])
    };
    let acts = bureau.acts.clone();
    assert_eq!(block_on(recruit(bureau)), Ok(()));
    assert_eq!(acts.borrow().last(), Some(&Act::Killed(0)));
}
