mod bench;

use std::{cell::RefCell, collections::VecDeque, rc::Rc};

use bench::Bench;
use crustacean_runtime::{event::Value, fault::Fault, host::Operation};
use crustacean_shard_teams::{
    assembly::{
        Achievement, Foreman, Herald, Holdings, Quotas, Spread, Tally, Workshop, announce_tracking,
        assemble, check_teams,
    },
    roster::ServerId,
    tracker::Answer,
    upkeep::{BuildPlan, Need},
};
use futures::{
    FutureExt,
    executor::block_on,
    future::{pending, ready},
};

const PLAN: BuildPlan = BuildPlan {
    healthy_servers: 4,
    zones: 3,
    desired: 20,
    most: 100,
    healthy_teams: 18,
    usable_teams: 19,
    wiggling_teams: 1,
    wanted: 2,
    need: Need::Usual,
};

struct Field {
    log: RefCell<Vec<String>>,
    rescued: Answer,
    gathered: Vec<Vec<u64>>,
    known: Vec<Vec<u64>>,
    refused: Vec<Vec<u64>>,
    chosen: Vec<u64>,
    absences: RefCell<VecDeque<Answer>>,
    plan: BuildPlan,
    lacking: Answer,
    added: i32,
    teams: usize,
    busy: RefCell<VecDeque<Answer>>,
    ordered: Answer,
}

impl Default for Field {
    fn default() -> Self {
        Self {
            log: RefCell::default(),
            rescued: Answer::Yes,
            gathered: Vec::new(),
            known: Vec::new(),
            refused: Vec::new(),
            chosen: Vec::new(),
            absences: RefCell::default(),
            plan: PLAN,
            lacking: Answer::No,
            added: 2,
            teams: 19,
            busy: RefCell::default(),
            ordered: Answer::Yes,
        }
    }
}

#[derive(Clone)]
struct Yard {
    bench: Bench,
    field: Rc<Field>,
}

fn server(low: u64) -> ServerId {
    ServerId { high: low, low }
}

fn servers(ids: &[u64]) -> Vec<ServerId> {
    ids.iter().copied().map(server).collect()
}

fn ids(servers: &[ServerId]) -> Vec<u64> {
    servers.iter().map(|server| server.low).collect()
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

    fn teams_with(&self, server: ServerId) -> Vec<&Vec<u64>> {
        let known = self.field.known.iter();
        known.filter(|team| team.contains(&server.low)).collect()
    }
}

impl Workshop for Yard {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
    fn primary(&self) -> Answer {
        Answer::Yes
    }
    fn quotas(&self) -> Quotas {
        Quotas {
            team_size: 3,
            relief: 10,
            desired_per_member: 5,
            most_per_member: 25,
            absence_limit: 60.0,
        }
    }
    fn topic(&self) -> String {
        "topic".to_owned()
    }
    fn holdings(&self) -> Holdings {
        Holdings {
            servers: 5,
            teams: self.field.teams,
            bad_teams: 1,
            machines: 5,
            machine_teams: 7,
        }
    }
    fn tally(&self) -> Tally {
        Tally {
            healthy_servers: 4,
            healthy_machines: 3,
            healthy_machine_teams: 6,
            per_server: Spread { least: 1, most: 2 },
            per_machine: Spread { least: 3, most: 4 },
            awaits_building: Answer::No,
        }
    }
    fn is_rescued(&self) -> Answer {
        self.field.rescued
    }
    fn gather(&self) -> usize {
        self.field.gathered.len()
    }
    fn able_members(&self, team: usize) -> Vec<ServerId> {
        servers(&self.field.gathered[team])
    }
    fn teams_of(&self, server: ServerId) -> usize {
        self.teams_with(server).len()
    }
    fn members(&self, server: ServerId, team: usize) -> Vec<ServerId> {
        servers(self.teams_with(server)[team])
    }
    fn satisfies(&self, servers: &[ServerId]) -> Answer {
        match self.field.refused.contains(&ids(servers)) {
            true => Answer::No,
            false => Answer::Yes,
        }
    }
    fn select(&self, _servers: &[ServerId]) -> Vec<ServerId> {
        servers(&self.field.chosen)
    }
    fn adopt(&self, servers: &[ServerId]) {
        self.note(format!("adopt {:?}", ids(servers)));
    }
    fn end_rescue(&self) {
        self.note("rescued");
    }
    fn restarted(&self) -> Operation<()> {
        pending().boxed_local()
    }
    fn awaits_recruit(&self) -> Answer {
        let next = self.field.absences.borrow_mut().pop_front();
        next.unwrap_or(Answer::No)
    }
    fn absence_changed(&self) -> Operation<()> {
        match self.field.absences.borrow().len() {
            1 => pending().boxed_local(),
            _ => self.done("absence changed"),
        }
    }
    fn plan(&self) -> BuildPlan {
        self.note("plan");
        self.field.plan
    }
    fn mark(&self, achievement: Achievement) {
        self.note(format!("{achievement:?}"));
    }
    fn lacks_teams(&self) -> Answer {
        self.field.lacking
    }
    fn build(&self, wanted: i64, desired: i64, most: i64) -> i32 {
        self.note(format!("build {wanted} {desired} {most}"));
        self.field.added
    }
    fn judge_quality(&self) {
        self.note("judge");
    }
}

fn assembled(field: Field) -> Yard {
    let yard = Yard::of(field);
    assert_eq!(block_on(assemble(yard.clone())), Ok(()));
    yard
}

fn rescued(gathered: &[u64], field: Field) -> Yard {
    assembled(Field {
        rescued: Answer::No,
        gathered: vec![gathered.to_vec()],
        ..field
    })
}

#[test]
fn a_rescue_prefers_the_first_members() {
    let first = |yard: Yard| yard.log()[0].clone();
    let usual = rescued(&[4, 1, 3, 2], Field::default());
    assert_eq!(usual.log()[..2], ["adopt [4, 1, 3]", "rescued"]);
    assert_eq!(usual.told()[0], "TeamCollectionInfo");
    let few = rescued(&[1, 2], Field::default());
    assert_eq!(first(few), "rescued");
    let selected = Field {
        refused: vec![vec![4, 1, 3]],
        chosen: vec![4, 2, 1],
        ..Field::default()
    };
    assert_eq!(first(rescued(&[4, 1, 3, 2], selected)), "adopt [1, 2, 4]");
}

#[test]
fn a_rescue_skips_teams_that_already_have_a_healthy_part() {
    let known = |team: &[u64]| Field {
        known: vec![team.to_vec()],
        ..Field::default()
    };
    let covered = rescued(&[1, 2, 3, 4], known(&[2, 3, 4]));
    assert_eq!(covered.log()[0], "rescued");
    let partly = rescued(&[1, 2, 3, 4], known(&[2, 3, 9]));
    assert_eq!(partly.log()[0], "adopt [1, 2, 3]");
}

#[test]
fn a_rescue_reports_teams_that_no_policy_allows() {
    let refused = Field {
        refused: vec![vec![1, 2, 3]],
        ..Field::default()
    };
    let yard = rescued(&[1, 2, 3], refused);
    assert_eq!(yard.log()[0], "rescued");
    let named = "0000000000000001,0000000000000002,0000000000000003";
    assert_eq!(
        yard.detail("CannotAddSubset", "Servers"),
        Some(Value::from(named.to_owned()))
    );
}

#[test]
fn an_impossible_selection_is_a_fault() {
    let yard = Yard::of(Field {
        rescued: Answer::No,
        gathered: vec![vec![1, 2, 3, 4]],
        refused: vec![vec![1, 2, 3]],
        chosen: vec![1],
        ..Field::default()
    });
    assert_eq!(block_on(assemble(yard)), Err(Fault::INTERNAL));
}

#[test]
fn missing_teams_are_built() {
    let yard = assembled(Field::default());
    assert_eq!(yard.log(), ["plan", "Succeeded", "build 2 20 100", "judge"]);
    assert_eq!(yard.told(), ["BuildTeams", "BuildTeamsBegin"]);
    assert_eq!(*yard.bench.pauses.borrow(), [0.0, 0.0]);
    let empty = assembled(Field {
        added: 0,
        teams: 0,
        ..Field::default()
    });
    assert_eq!(empty.told()[2], "NoTeamAfterBuildTeam");
}

#[test]
fn enough_teams_are_only_counted() {
    let enough = |lacking| Field {
        plan: BuildPlan { wanted: 0, ..PLAN },
        lacking,
        ..Field::default()
    };
    let yard = assembled(enough(Answer::No));
    assert_eq!(yard.log(), ["plan", "Succeeded", "judge"]);
    let detail = |name| yard.detail("TeamCollectionInfo", name);
    assert_eq!(detail("Servers"), Some(Value::from(5usize)));
    assert_eq!(detail("DesiredMachineTeams"), Some(Value::from(15i64)));
    assert_eq!(detail("MinMachineTeamsOnMachine"), Some(Value::from(4i64)));
    assert_eq!(detail("MaxMachineTeamsOnMachine"), Some(Value::from(3i64)));
    let lacking = assembled(enough(Answer::Yes));
    assert_eq!(lacking.log()[2], "build 0 20 100");
}

#[test]
fn relief_and_scarcity_are_announced() {
    let relief = assembled(Field {
        plan: BuildPlan {
            need: Need::Relief,
            ..PLAN
        },
        ..Field::default()
    });
    assert_eq!(
        relief.told()[1],
        "BuildServerTeamsHaveTooManyUnhealthyTeams"
    );
    let scarce = assembled(Field {
        plan: BuildPlan { zones: 2, ..PLAN },
        ..Field::default()
    });
    assert_eq!(scarce.log(), ["plan", "Failed", "judge"]);
    assert_eq!(scarce.told()[1], "BuildTeamsLastBuildTeamsFailed");
}

#[test]
fn building_waits_for_a_recruit_until_its_patience_ends() {
    let absences = |answers: &[Answer]| Field {
        absences: RefCell::new(answers.iter().copied().collect()),
        ..Field::default()
    };
    let back = assembled(absences(&[Answer::Yes]));
    assert_eq!(back.log()[..2], ["absence changed", "plan"]);
    let late = assembled(absences(&[Answer::Yes, Answer::Yes]));
    assert_eq!(late.log()[0], "plan");
    assert_eq!(*late.bench.pauses.borrow(), [0.0, 60.0, 0.0]);
}

impl Foreman for Yard {
    fn rested(&self) -> Operation<()> {
        self.done("rested")
    }
    fn is_building(&self) -> Answer {
        let next = self.field.busy.borrow_mut().pop_front();
        next.unwrap_or(Answer::No)
    }
    fn built(&self) -> Operation<()> {
        self.done("built")
    }
    fn takes_order(&self) -> Answer {
        self.field.ordered
    }
    fn start(&self) {
        self.note("start");
    }
}

#[test]
fn an_order_waits_for_the_running_build() {
    let checked = |ordered| {
        let yard = Yard::of(Field {
            busy: RefCell::new(VecDeque::from([Answer::Yes, Answer::Yes])),
            ordered,
            ..Field::default()
        });
        assert_eq!(block_on(check_teams(yard.clone())), Ok(()));
        yard.log()
    };
    let ordered = ["rested", "built", "built", "start", "built"];
    assert_eq!(checked(Answer::Yes), ordered);
    assert_eq!(checked(Answer::No), ordered[..3]);
}

impl Herald for Yard {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
    fn delay(&self) -> f64 {
        2.0
    }
    fn signalled(&self) -> Operation<()> {
        self.done("signalled")
    }
    fn announces(&self) -> Answer {
        self.field.ordered
    }
    fn distributor(&self) -> ServerId {
        server(7)
    }
    fn topic(&self) -> String {
        "topic".to_owned()
    }
}

#[test]
fn only_the_leading_collection_announces_tracking() {
    let announced = |ordered| {
        let yard = Yard::of(Field {
            ordered,
            ..Field::default()
        });
        assert_eq!(block_on(announce_tracking(yard.clone())), Ok(()));
        yard.told()
    };
    assert_eq!(announced(Answer::Yes), ["DDTrackerStarting"]);
    assert!(announced(Answer::No).is_empty());
}
