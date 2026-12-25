mod bench;

use std::{
    cell::{Cell, RefCell},
    collections::BTreeSet,
    ffi::CStr,
    rc::Rc,
};

use bench::Bench;
use bytes::Bytes;
use crustacean_runtime::{assertion::guarded, event::Event, fault::Fault};
use crustacean_shard_teams::{
    builder::{Builder, Shortage, Side, Yard},
    condition::Condition,
    locality::{DATA_HALL, Locality, PROCESS, ZONE},
    policy::Policy,
    roster::{
        Goals, Inspection, LastBuild, MachineId, MachineTeamGoal, Roster, ServerId, Standing,
    },
};

#[derive(Clone, Debug, PartialEq, Eq)]
struct TeamRow {
    key: u64,
    servers: Vec<ServerId>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Survey {
    Works,
    Fails,
}

struct City {
    bench: Bench,
    goals: Goals,
    roster: RefCell<Roster>,
    teams: RefCell<Vec<TeamRow>>,
    machine_teams: RefCell<Vec<Vec<MachineId>>>,
    shortages: RefCell<Vec<Shortage>>,
    issued: Cell<u64>,
    refused: Cell<Option<usize>>,
    survey: Cell<Survey>,
}

fn id(number: usize) -> ServerId {
    ServerId {
        high: number as u64,
        low: 0,
    }
}

fn locality(process: usize, zone: usize) -> Locality {
    let text = |number: usize| Some(Bytes::from(number.to_string()));
    [
        (Bytes::from_static(PROCESS), text(process)),
        (Bytes::from_static(ZONE), text(zone)),
        (Bytes::from_static(DATA_HALL), text(process % 3)),
    ]
    .into_iter()
    .collect()
}

fn goals(team_size: usize) -> Goals {
    let policy = Policy::across(team_size, ZONE, Policy::One);
    Goals {
        needed: policy.attributes(),
        policy,
        team_size,
        desired_per_server: 5,
        most_per_server: 25,
        machine_teams: MachineTeamGoal::AsManyAsServerTeams,
        attempts: 4,
        overlap_penalty: 10_000,
        extra_when_stuck: 10,
    }
}

impl City {
    fn new(seed: u64, team_size: usize) -> Self {
        Self {
            bench: Bench::seeded(seed),
            goals: goals(team_size),
            roster: RefCell::default(),
            teams: RefCell::default(),
            machine_teams: RefCell::default(),
            shortages: RefCell::default(),
            issued: Cell::new(1),
            refused: Cell::new(None),
            survey: Cell::new(Survey::Works),
        }
    }

    fn settled(seed: u64, team_size: usize, processes: usize, zones: usize) -> Self {
        let city = Self::new(seed, team_size);
        (1..=processes).for_each(|process| city.admit(process, process % zones));
        city
    }

    fn admit(&self, process: usize, zone: usize) {
        let mut roster = self.roster.borrow_mut();
        roster.admit(id(process), locality(process, zone));
        roster.assess(id(process), Standing::Healthy);
        roster.house(id(process));
    }

    fn issue(&self) -> u64 {
        self.issued.replace(self.issued.get() + 1)
    }

    fn enroll(&self, servers: &[ServerId], home: u64) {
        let key = self.issue();
        self.teams.borrow_mut().push(TeamRow {
            key,
            servers: servers.to_vec(),
        });
        let mut roster = self.roster.borrow_mut();
        roster.raise_team(key.into(), servers.to_vec(), Rc::new(Condition::healthy(0)));
        roster.settle(key.into(), home.into());
    }

    fn build<T>(&self, work: impl FnOnce(&Builder<'_, Bench, Self>) -> T) -> T {
        work(&Builder {
            roster: &self.roster,
            goals: self.goals.clone(),
            side: Side::Primary,
            host: &self.bench,
            yard: self,
        })
    }

    fn remove(&self, process: usize) {
        let removed = id(process);
        let zone = self.roster.borrow().residence(removed).cloned();
        let zone = zone.expect("the server is housed");
        let mut teams = self.teams.borrow_mut();
        let gone = teams.extract_if(.., |team| team.servers.contains(&removed));
        let gone: Vec<_> = gone.collect();
        let mut roster = self.roster.borrow_mut();
        for team in &gone {
            assert!(roster.remove_team(team.key.into()).is_some());
        }
        roster.leave(removed);
        if roster.residents(&zone).is_empty() {
            roster.remove_machine(&zone);
        }
        roster.remove_server(removed);
        roster.redraw();
    }
}

impl Yard for City {
    fn raise_machine_team(&self, machines: &[MachineId]) {
        let key = self.issue();
        self.machine_teams.borrow_mut().push(machines.to_vec());
        let mut roster = self.roster.borrow_mut();
        roster.raise_machine_team(key.into(), machines.to_vec());
    }

    fn raise_team(&self, servers: &[ServerId]) {
        self.enroll(servers, 0);
        assert!(self.refused.get() != Some(self.teams.borrow().len()));
    }

    fn survey_machines(&self) {
        assert!(self.roster.try_borrow_mut().is_ok());
        assert_eq!(self.survey.get(), Survey::Works);
    }

    fn found_no_server(&self) {
        assert!(self.roster.try_borrow_mut().is_ok());
    }

    fn fell_short(&self, shortage: Shortage) {
        assert!(self.roster.try_borrow_mut().is_ok());
        self.shortages.borrow_mut().push(shortage);
    }
}

fn combinations(total: usize, chosen: usize) -> usize {
    match chosen {
        0 => 1,
        _ => combinations(total - 1, chosen - 1) * total / chosen,
    }
}

#[test]
fn builds_every_team_when_asked_for_more_than_exist() {
    let city = City::settled(3, 3, 10, 5);
    let built = city.build(|builder| builder.raise_teams(200));
    let teams = city.teams.borrow();
    let distinct: BTreeSet<_> = teams.iter().map(|team| &team.servers).collect();
    assert_eq!(distinct.len(), teams.len());
    assert_eq!(built.teams, teams.len());
    assert!(teams.len() <= combinations(10, 3) - 5 * 8);
    assert!(teams.len() >= 70);
    assert_eq!(city.machine_teams.borrow().len(), combinations(5, 3));
}

#[test]
fn stops_once_the_wanted_number_and_every_server_are_covered() {
    let city = City::settled(5, 3, 10, 5);
    let built = city.build(|builder| builder.raise_teams(10));
    assert!(built.teams >= 10);
    assert!(!city.roster.borrow().lacks_teams(&city.goals));
    assert!(!city.shortages.borrow().contains(&Shortage::ServerTeams));
}

#[test]
fn a_refused_team_ends_the_build_with_its_fault() {
    let city = City::settled(3, 3, 10, 5);
    city.refused.set(Some(2));
    let built = guarded(|| city.build(|builder| builder.raise_teams(200)));
    assert_eq!(built, Err(Fault::INTERNAL));
    assert_eq!(city.teams.borrow().len(), 2);
    assert!(city.roster.try_borrow_mut().is_ok());
}

#[test]
fn a_build_that_fails_still_reports_its_machine_teams() {
    let details = |survey| {
        let city = City::settled(3, 3, 10, 5);
        city.survey.set(survey);
        let built = guarded(|| city.build(|builder| builder.raise_teams(200)));
        assert_eq!(built.is_err(), survey == Survey::Fails);
        let events = city.bench.events.borrow();
        let mut reports = events
            .iter()
            .filter(|event| event.kind == c"BuildMachineTeams");
        let named = |event: &Event, name: &CStr| event.details.iter().any(|it| *it.name == *name);
        reports
            .find(|event| named(event, c"MachineTeamsToBuild"))
            .map(|event| named(event, c"MachineTeamsAdded"))
    };
    assert_eq!(details(Survey::Works), Some(true));
    assert_eq!(details(Survey::Fails), Some(false));
}

#[test]
fn a_server_moved_into_the_zone_of_a_teammate_fails_the_build_and_nothing_else() {
    let failed = (0..40).filter(|seed| {
        let city = City::settled(*seed, 3, 4, 4);
        {
            let mut roster = city.roster.borrow_mut();
            let zone = |zone: usize| MachineId(Bytes::from(zone.to_string()));
            roster.relocate(id(2), locality(2, 1));
            roster.leave(id(2));
            roster.remove_machine(&zone(2));
            roster.house(id(2));
            roster.raise_machine_team(0.into(), vec![zone(1), zone(1), zone(3)]);
        }
        let built = guarded(|| city.build(|builder| builder.raise_teams(3)));
        assert!(city.roster.try_borrow_mut().is_ok());
        let roster = city.roster.borrow();
        assert_eq!(roster.team_keys().len(), city.teams.borrow().len());
        let raised = city.machine_teams.borrow().len();
        assert_eq!(roster.machine_team_keys().len(), raised + 1);
        built.is_err()
    });
    assert!(failed.count() > 0);
}

#[test]
fn reports_a_shortage_when_too_few_teams_can_exist() {
    let city = City::settled(5, 3, 3, 3);
    let built = city.build(|builder| builder.raise_teams(4));
    assert_eq!(built.teams, 1);
    let shortages = city.shortages.borrow();
    assert_eq!(*shortages, [Shortage::MachineTeams, Shortage::ServerTeams]);
}

#[test]
fn unhealthy_servers_are_left_out() {
    (0..40).for_each(|seed| {
        let city = City::settled(seed, 2, 12, 6);
        let sick: BTreeSet<_> = (0..3).map(|_| id(1 + city.bench.below(12))).collect();
        sick.iter()
            .for_each(|id| city.roster.borrow_mut().assess(*id, Standing::Unhealthy));
        city.build(|builder| builder.raise_teams(20));
        let teams = city.teams.borrow();
        let mut members = teams.iter().flat_map(|team| &team.servers);
        assert!(members.all(|id| !sick.contains(id)));
        assert!(!city.roster.borrow().lacks_teams(&city.goals));
    });
}

#[test]
fn every_team_satisfies_the_policy_through_arrivals_and_departures() {
    (0..60).for_each(|seed| {
        let city = City::settled(seed, 3, 14, 7);
        let mut present: BTreeSet<usize> = (1..=14).collect();
        (15..27).for_each(|arrival| {
            city.build(|builder| builder.raise_teams(city.bench.below(12)));
            let teams = city.teams.borrow().clone();
            for team in &teams {
                let mut roster = city.roster.borrow_mut();
                assert!(roster.satisfies(&city.goals, &city.bench, &team.servers));
                assert_eq!(team.servers.len(), 3);
            }
            let distinct: BTreeSet<_> = teams.iter().map(|team| &team.servers).collect();
            assert_eq!(distinct.len(), teams.len());
            assert!(!city.roster.borrow().lacks_teams(&city.goals));
            let census = city.roster.borrow().census();
            assert_eq!(census.healthy_servers, present.len());
            assert!(census.teams_on_server.least >= 10);
            let leaving = *present
                .iter()
                .nth(city.bench.below(present.len()))
                .expect("someone");
            city.remove(leaving);
            present.remove(&leaving);
            city.admit(arrival, arrival % 7);
            present.insert(arrival);
        });
    });
}

#[test]
fn picks_only_teams_whose_members_all_have_spare_teams() {
    let city = City::settled(9, 3, 12, 6);
    city.build(|builder| builder.raise_teams(12));
    let roster = city.roster.borrow();
    let floor = city.goals.teams_per_server();
    let pick = roster.most_shared_team(&city.goals);
    assert!(pick.is_none_or(|pick| pick.count > floor));
    let shared = roster.most_shared_machine_team(&city.goals);
    assert!(shared.is_none_or(|pick| pick.count > floor));
    let emptiest = roster.emptiest_machine_team(Inspection::Never, &city.bench);
    assert_eq!(emptiest.map(|pick| pick.position), Some(0));
}

#[test]
fn quality_is_an_error_only_after_a_successful_build() {
    let city = City::settled(2, 3, 6, 6);
    let roster = city.roster.borrow();
    let report = |last_build| {
        let bench = Bench::seeded(1);
        roster.report_quality(&city.goals, last_build, &bench);
        let events = bench.events.borrow();
        let failures = events
            .iter()
            .filter(|event| event.kind == c"NewAddServerNotMatchTargetSTCount");
        failures.count()
    };
    assert_eq!(report(LastBuild::Failed), 0);
    assert_eq!(report(LastBuild::Succeeded), 6);
}
