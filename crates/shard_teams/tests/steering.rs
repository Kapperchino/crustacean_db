mod bench;

use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use bench::Bench;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{event::Value, fault::Fault, host::Operation};
use crustacean_shard_teams::{
    roster::ServerId,
    steering::{
        Exposure, Freight, Helm, Inspector, Placement, Rampart, Rank, Residence, Settlement, Watch,
        dismiss_abandoned, inspect_localities, mend_replication, settle, steer,
    },
    tracker::Answer,
};
use futures::{
    FutureExt,
    executor::block_on,
    future::{pending, ready},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Signal {
    Server,
    Twin,
    Health,
    Quiet,
    Failed(Fault),
}

struct Field {
    log: RefCell<Vec<String>>,
    surveys: RefCell<VecDeque<Result<(), Fault>>>,
    workers: Vec<(&'static str, Placement)>,
    suspects: RefCell<Vec<&'static str>>,
    rounds: Cell<u32>,
    large: RefCell<Vec<Answer>>,
    exposures: Vec<Exposure>,
    residences: Vec<Residence>,
    inspected: Cell<Answer>,
    signals: RefCell<VecDeque<Signal>>,
    undue: Vec<Watch>,
    lacking: Answer,
    ranks: Vec<Rank>,
}

impl Default for Field {
    fn default() -> Self {
        Self {
            log: RefCell::default(),
            surveys: RefCell::default(),
            workers: Vec::new(),
            suspects: RefCell::default(),
            rounds: Cell::new(1),
            large: RefCell::default(),
            exposures: Vec::new(),
            residences: Vec::new(),
            inspected: Cell::new(Answer::No),
            signals: RefCell::default(),
            undue: Vec::new(),
            lacking: Answer::Yes,
            ranks: Vec::new(),
        }
    }
}

#[derive(Clone)]
struct Yard {
    bench: Bench,
    field: Rc<Field>,
}

impl Yard {
    fn of(field: Field) -> Self {
        Self {
            bench: Bench::seeded(1),
            field: Rc::new(field),
        }
    }

    fn note(&self, act: impl Into<String>) {
        self.field.log.borrow_mut().push(act.into());
    }

    fn done(&self, act: &str) -> Operation<()> {
        self.note(act);
        ready(Ok(())).boxed_local()
    }

    fn log(&self) -> Vec<String> {
        self.field.log.borrow().clone()
    }

    fn told(&self) -> Vec<String> {
        let events = self.bench.events.borrow();
        let kinds = events.iter().map(|event| event.kind.to_string_lossy());
        kinds.map(|kind| kind.into_owned()).collect()
    }

    fn detail(&self, kind: &str, name: &str) -> Option<Value> {
        let events = self.bench.events.borrow();
        let event = events
            .iter()
            .find(|event| event.kind.to_bytes() == kind.as_bytes())?;
        let mut details = event.details.iter();
        let found = details.find(|detail| detail.name.to_bytes() == name.as_bytes());
        found.map(|detail| detail.value.clone())
    }

    fn on(&self, awaited: Signal) -> Operation<()> {
        let yard = self.clone();
        async move {
            let next = yard.field.signals.borrow().front().copied();
            match next == Some(awaited) {
                true => {
                    yard.field.signals.borrow_mut().pop_front();
                    Ok(())
                }
                false => pending().await,
            }
        }
        .boxed_local()
    }
}

impl Inspector for Yard {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
    fn delay(&self) -> f64 {
        60.0
    }
    fn survey(&self) -> Operation<()> {
        let next = self.field.surveys.borrow_mut().pop_front();
        ready(next.unwrap_or(Ok(()))).boxed_local()
    }
    fn workers(&self) -> usize {
        self.field.workers.len()
    }
    fn address(&self, worker: usize) -> String {
        self.field.workers[worker].0.to_owned()
    }
    fn placement(&self, worker: usize) -> Placement {
        self.field.workers[worker].1
    }
    fn pardon(&self, worker: usize) {
        let pardoned = self.field.workers[worker].0;
        let mut suspects = self.field.suspects.borrow_mut();
        suspects.retain(|suspect| *suspect != pardoned);
    }
    fn suspects(&self) -> usize {
        self.field.suspects.borrow().len()
    }
    fn suspect(&self, place: usize) -> String {
        self.field.suspects.borrow()[place].to_owned()
    }
    fn forget(&self, place: usize) {
        self.field.suspects.borrow_mut().remove(place);
    }
    fn explain(&self, fault: Fault) -> String {
        format!("fault {}", fault.code.0)
    }
    fn recruit_again(&self) {
        self.note("recruit");
    }
}

#[test]
fn localities_are_inspected_until_none_is_suspect() {
    let yard = Yard::of(Field {
        surveys: RefCell::new(VecDeque::from([Err(Fault::IO)])),
        workers: vec![("a", Placement::Corrected), ("b", Placement::Unsuspected)],
        suspects: RefCell::new(vec!["a", "c", "d"]),
        ..Field::default()
    });
    assert_eq!(block_on(inspect_localities(yard.clone())), Ok(()));
    let expected = [
        "CheckAndRemoveInvalidLocalityAddrRetry",
        "InvalidLocalityCorrected",
        "InvalidLocalityNoLongerExists",
        "InvalidLocalityNoLongerExists",
    ];
    assert_eq!(yard.told(), expected);
    assert_eq!(yard.log(), ["recruit"]);
    assert_eq!(
        yard.detail("InvalidLocalityNoLongerExists", "Addr"),
        Some(Value::from("d"))
    );
}

impl Rampart for Yard {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
    fn delay(&self) -> f64 {
        60.0
    }
    fn most_checked(&self) -> i32 {
        3
    }
    fn large_teams(&self) -> usize {
        self.field.large.borrow().len()
    }
    fn is_abandoned(&self, team: usize) -> Answer {
        self.field.large.borrow()[team]
    }
    fn dismiss(&self, team: usize) {
        self.note(format!("dismiss {team}"));
        self.field.large.borrow_mut().swap_remove(team);
    }
    fn largest_team(&self) -> i32 {
        5
    }
    fn expose(&self, limit: usize) -> usize {
        let rounds = self.field.rounds.get();
        self.field.rounds.set(rounds - 1);
        assert!(rounds > 0, "one round is enough");
        self.field.exposures.len().min(limit)
    }
    fn exposure(&self, shard: usize) -> Exposure {
        self.field.exposures[shard]
    }
    fn relocate(&self, shard: usize) {
        self.note(format!("relocate {shard}"));
    }
    fn cover(&self, shard: usize) {
        self.note(format!("cover {shard}"));
    }
}

#[test]
fn abandoned_large_teams_leave_within_the_limit() {
    use Answer::{No, Yes};
    let yard = Yard::of(Field {
        large: RefCell::new(vec![No, Yes, No, Yes, Yes]),
        ..Field::default()
    });
    dismiss_abandoned(&yard);
    assert_eq!(yard.log(), ["dismiss 1", "dismiss 1", "dismiss 1"]);
    assert_eq!(*yard.field.large.borrow(), [No, No]);
}

fn mended(exposures: &[Exposure]) -> Yard {
    let yard = Yard::of(Field {
        exposures: exposures.to_vec(),
        ..Field::default()
    });
    let mut mending = Box::pin(mend_replication(yard.clone()));
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| block_on(&mut mending)));
    assert!(outcome.is_err());
    yard
}

fn exposed(moving: Answer, replicas: i32, wanted: i32) -> Exposure {
    Exposure {
        moving,
        replicas,
        wanted,
    }
}

#[test]
fn the_first_repairable_shard_is_mended() {
    use Answer::{No, Yes};
    let moved = mended(&[exposed(Yes, 1, 3), exposed(No, 5, 6), exposed(No, 3, 4)]);
    assert_eq!(moved.log(), ["relocate 2", "cover 2"]);
    assert_eq!(moved.told(), ["FixUnderReplication"]);
    let covered = mended(&[exposed(No, 3, 3), exposed(No, 1, 3)]);
    assert_eq!(covered.log(), ["cover 0"]);
    let busy = exposed(Yes, 1, 3);
    assert!(
        mended(&[busy, busy, busy, exposed(No, 1, 3)])
            .log()
            .is_empty()
    );
}

impl Settlement for Yard {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
    fn servers(&self) -> usize {
        self.field.residences.len()
    }
    fn residence(&self, place: usize) -> Residence {
        self.field.residences[place]
    }
    fn server(&self, place: usize) -> ServerId {
        ServerId {
            high: place as u64,
            low: 0,
        }
    }
    fn locality(&self, _place: usize) -> String {
        "nowhere".to_owned()
    }
    fn suspect(&self, place: usize) {
        self.note(format!("suspect {place}"));
    }
    fn is_inspected(&self) -> Answer {
        self.field.inspected.get()
    }
    fn inspect(&self) {
        self.note("inspect");
        self.field.inspected.set(Answer::Yes);
    }
    fn admit(&self, place: usize) {
        self.note(format!("admit {place}"));
    }
    fn teams(&self) -> usize {
        2
    }
    fn add_team(&self, place: usize) {
        self.note(format!("team {place}"));
    }
}

#[test]
fn servers_without_a_place_are_admitted_and_inspected_once() {
    let yard = Yard::of(Field {
        residences: vec![
            Residence::Unplaced,
            Residence::Foreign,
            Residence::Sound,
            Residence::Unplaced,
        ],
        ..Field::default()
    });
    assert_eq!(block_on(settle(yard.clone())), Ok(()));
    let expected = [
        "suspect 0",
        "inspect",
        "admit 0",
        "admit 2",
        "suspect 3",
        "admit 3",
        "team 0",
        "team 1",
    ];
    assert_eq!(yard.log(), expected);
    assert_eq!(yard.told(), ["MissingLocality", "MissingLocality"]);
}

impl Helm for Yard {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
    fn primary(&self) -> Answer {
        Answer::No
    }
    fn settled(&self) -> Operation<()> {
        self.done("settled")
    }
    fn forget_origin(&self) {
        self.note("forget");
    }
    fn failure(&self) -> Operation<()> {
        pending().boxed_local()
    }
    fn tracking_failure(&self) -> Operation<()> {
        pending().boxed_local()
    }
    fn ready(&self) -> Operation<()> {
        self.done("ready")
    }
    fn is_due(&self, watch: Watch) -> Answer {
        match self.field.undue.contains(&watch) {
            true => Answer::No,
            false => Answer::Yes,
        }
    }
    fn begin(&self, watch: Watch) {
        self.note(format!("{watch:?}"));
    }
    fn report_teams(&self) {
        self.note("report");
    }
    fn removed_server(&self) -> Operation<()> {
        let next = self.field.signals.borrow().front().copied();
        match next {
            Some(Signal::Failed(fault)) => ready(Err(fault)).boxed_local(),
            _ => self.on(Signal::Server),
        }
    }
    fn remove_server(&self) {
        self.note("remove server");
    }
    fn removed_twin(&self) -> Operation<()> {
        self.on(Signal::Twin)
    }
    fn remove_twin(&self) {
        self.note("remove twin");
    }
    fn announce_removal(&self) {
        self.note("announce");
    }
    fn recruit_again(&self) {
        self.note("recruit");
    }
    fn health_changed(&self) -> Operation<()> {
        self.on(Signal::Health)
    }
    fn lacks_healthy_teams(&self) -> Answer {
        self.field.lacking
    }
    fn freight(&self) -> Freight {
        Freight {
            bytes: 1,
            unhealthy_servers: 2,
            servers: 3,
            standing_servers: 2,
            teams: 0,
            team_size: 3,
            lacks_optimal_teams: Answer::Yes,
        }
    }
    fn ranks(&self) -> Vec<Rank> {
        self.field.ranks.clone()
    }
    fn log_interval(&self) -> f64 {
        assert_eq!(
            self.field.signals.borrow_mut().pop_front(),
            Some(Signal::Quiet)
        );
        5.0
    }
}

fn steered(signals: &[Signal], fault: Fault, field: Field) -> Yard {
    let ending = [Signal::Failed(fault)];
    let yard = Yard::of(Field {
        signals: RefCell::new(signals.iter().chain(&ending).copied().collect()),
        ..field
    });
    assert_eq!(block_on(steer(yard.clone())), Err(fault));
    yard
}

#[test]
fn a_collection_starts_its_watches_in_order() {
    let conflict = Fault::genuine(ErrorCode::MOVE_KEYS_CONFLICT);
    let undue = vec![Watch::DiscardedTeams, Watch::Replication, Watch::Exclusions];
    let yard = steered(
        &[],
        conflict,
        Field {
            undue,
            ..Field::default()
        },
    );
    let expected = [
        "settled",
        "forget",
        "Requests",
        "ready",
        "SpareMachineTeams",
        "SpareServerTeams",
        "WrongStores",
        "report",
        "ReplicaCount",
        "Recruiter",
        "Recruitment",
        "ServerList",
        "HealthyTeams",
        "Maintenance",
        "Wiggle",
    ];
    assert_eq!(yard.log(), expected);
    let told = ["DDTeamCollectionBegin", "DDTeamCollectionReadyToStart"];
    assert_eq!(yard.told(), told);
}

#[test]
fn removals_and_lost_health_ask_for_recruits() {
    let signals = [Signal::Server, Signal::Twin, Signal::Health];
    let yard = steered(&signals, Fault::IO, Field::default());
    let expected = [
        "remove server",
        "announce",
        "recruit",
        "remove twin",
        "announce",
        "recruit",
        "recruit",
    ];
    assert!(yard.log().ends_with(&expected.map(str::to_owned)));
    let told = yard.told();
    assert!(told.contains(&"NoHealthyTeams".to_owned()));
    assert_eq!(told.last().unwrap(), "DataDistributionTeamCollectionError");
    let healthy = Field {
        lacking: Answer::No,
        ..Field::default()
    };
    let yard = steered(&[Signal::Health], Fault::IO, healthy);
    assert_eq!(yard.log().last().unwrap(), "Wiggle");
}

#[test]
fn the_busiest_priority_is_logged() {
    let rank = |priority, teams| Rank { priority, teams };
    let yard = steered(
        &[Signal::Quiet],
        Fault::IO,
        Field {
            ranks: vec![rank(140, 2), rank(700, 0), rank(121, 1)],
            ..Field::default()
        },
    );
    let highest = yard.detail("TotalDataInFlight", "HighestPriority");
    assert_eq!(highest, Some(Value::from(140i64)));
    assert_eq!(*yard.bench.pauses.borrow(), [5.0]);
}
