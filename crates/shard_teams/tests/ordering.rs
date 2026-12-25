mod bench;

use std::{
    collections::{BTreeMap, BTreeSet},
    rc::Rc,
};

use bench::Bench;
use bytes::Bytes;
use crustacean_shard_teams::{
    condition::Condition,
    locality::Locality,
    roster::{Configuration, MachineId, MachineSize, Roster, ServerId, Standing, Wanted},
    shelf::Key,
    tracker::Holder,
};

#[derive(Default)]
struct ServerRow {
    machine: Option<usize>,
    teams: Vec<u64>,
}

#[derive(Default)]
struct MachineRow {
    servers: Vec<usize>,
    teams: Vec<u64>,
}

#[derive(Clone)]
struct MachineTeamRow {
    key: u64,
    machines: Vec<usize>,
    teams: Vec<u64>,
}

#[derive(Clone)]
struct TeamRow {
    key: u64,
    servers: Vec<usize>,
    home: u64,
}

#[derive(Default)]
struct Model {
    servers: BTreeMap<usize, ServerRow>,
    machines: BTreeMap<usize, MachineRow>,
    machine_teams: Vec<MachineTeamRow>,
    teams: Vec<TeamRow>,
    departed: BTreeMap<usize, usize>,
}

fn id(server: usize) -> ServerId {
    ServerId {
        high: server as u64,
        low: 7,
    }
}

fn zone(machine: usize) -> MachineId {
    MachineId(Bytes::from(format!("{machine:02}")))
}

fn locality(machine: usize) -> Locality {
    let named = (Bytes::from_static(b"zoneid"), Some(zone(machine).0));
    [named].into_iter().collect()
}

fn swapped_out<T>(rows: &mut Vec<T>, position: usize) -> T {
    let last = rows.len() - 1;
    rows.swap(position, last);
    rows.pop().expect("the position is taken")
}

fn drop_key(keys: &mut Vec<u64>, key: u64) {
    if let Some(position) = keys.iter().position(|held| *held == key) {
        swapped_out(keys, position);
    }
}

fn drop_keys(keys: &mut Vec<u64>, unwanted: &BTreeSet<u64>) {
    let mut position = 0;
    while let Some(key) = keys.get(position) {
        if unwanted.contains(key) {
            swapped_out(keys, position);
        } else {
            position += 1;
        }
    }
}

fn names<T>(keys: &[Key<T>]) -> Vec<u64> {
    keys.iter().copied().map(u64::from).collect()
}

impl Model {
    fn machine_team(&mut self, key: u64) -> Option<&mut MachineTeamRow> {
        self.machine_teams.iter_mut().find(|team| team.key == key)
    }

    fn house(&mut self, server: usize, machine: usize) {
        self.machines
            .entry(machine)
            .or_default()
            .servers
            .push(server);
        self.servers.entry(server).or_default().machine = Some(machine);
    }

    fn raise_machine_team(&mut self, key: u64, machines: &[usize]) {
        for machine in machines {
            let machine = self.machines.get_mut(machine).expect("known");
            machine.teams.push(key);
        }
        self.machine_teams.push(MachineTeamRow {
            key,
            machines: machines.to_vec(),
            teams: Vec::new(),
        });
    }

    fn raise_team(&mut self, key: u64, servers: &[usize], home: u64) {
        for server in servers {
            let server = self.servers.get_mut(server).expect("known");
            server.teams.push(key);
        }
        let lodging = self.machine_team(home).expect("the home stands");
        lodging.teams.push(key);
        self.teams.push(TeamRow {
            key,
            servers: servers.to_vec(),
            home,
        });
    }

    fn remove_team(&mut self, position: usize) -> TeamRow {
        let team = swapped_out(&mut self.teams, position);
        for server in &team.servers {
            let server = self.servers.get_mut(server).expect("known");
            drop_key(&mut server.teams, team.key);
        }
        if let Some(home) = self.machine_team(team.home) {
            drop_key(&mut home.teams, team.key);
        }
        team
    }

    fn remove_machine_team(&mut self, position: usize) -> MachineTeamRow {
        let team = swapped_out(&mut self.machine_teams, position);
        for machine in &team.machines {
            if let Some(machine) = self.machines.get_mut(machine) {
                drop_key(&mut machine.teams, team.key);
            }
        }
        team
    }

    fn part(&mut self, removed: usize) {
        let shared: BTreeSet<_> = self.servers[&removed].teams.iter().copied().collect();
        for (server, row) in &mut self.servers {
            if *server != removed {
                drop_keys(&mut row.teams, &shared);
            }
        }
    }

    fn leave(&mut self, server: usize) -> usize {
        let machine = self.servers[&server].machine.expect("housed");
        if let Some(machine) = self.machines.get_mut(&machine) {
            let position = machine.servers.iter().position(|held| *held == server);
            position.map(|position| swapped_out(&mut machine.servers, position));
        }
        machine
    }

    fn remove_machine(&mut self, removed: usize) -> Vec<usize> {
        let machine = self.machines.remove(&removed).expect("known");
        let shared: BTreeSet<_> = machine.teams.into_iter().collect();
        for machine in self.machines.values_mut() {
            drop_keys(&mut machine.teams, &shared);
        }
        let mut positions = Vec::new();
        let mut position = 0;
        while let Some(team) = self.machine_teams.get(position) {
            if team.machines.contains(&removed) {
                swapped_out(&mut self.machine_teams, position);
                positions.push(position);
            } else {
                position += 1;
            }
        }
        positions
    }
}

struct Twins {
    model: Model,
    roster: Roster,
    bench: Bench,
    issued: u64,
}

impl Twins {
    fn seeded(seed: u64) -> Self {
        let mut twins = Self {
            model: Model::default(),
            roster: Roster::default(),
            bench: Bench::seeded(seed),
            issued: 100,
        };
        (0..12).for_each(|server| twins.arrive(server, server % 6));
        twins
    }

    fn issue(&mut self) -> u64 {
        self.issued += 1;
        self.issued
    }

    fn drawn<T: Copy>(&self, from: &[T]) -> Option<T> {
        (!from.is_empty()).then(|| from[self.bench.below(from.len())])
    }

    fn arrive(&mut self, server: usize, machine: usize) {
        self.roster.admit(id(server), locality(machine));
        self.roster.house(id(server));
        self.model.house(server, machine);
    }

    fn home(&mut self, machines: &[usize]) -> u64 {
        let mut sorted = machines.to_vec();
        sorted.sort_unstable();
        let wanted: Vec<_> = sorted.iter().map(|machine| zone(*machine)).collect();
        let first = &self.model.machines[&sorted[0]];
        let expected = first.teams.iter().copied().find(|key| {
            let team = self
                .model
                .machine_teams
                .iter()
                .find(|team| team.key == *key);
            let mut machines = team.expect("listed teams stand").machines.clone();
            machines.sort_unstable();
            machines == sorted
        });
        let found = self.roster.machine_team_of(&wanted).map(u64::from);
        assert_eq!(found, expected);
        expected.unwrap_or_else(|| {
            let key = self.issue();
            self.raise_machine_team(key, machines);
            key
        })
    }

    fn raise_machine_team(&mut self, key: u64, machines: &[usize]) {
        let zones = machines.iter().map(|machine| zone(*machine)).collect();
        self.roster.raise_machine_team(key.into(), zones);
        self.model.raise_machine_team(key, machines);
    }

    fn raise_team(&mut self) {
        let mut machines: Vec<_> = self.model.machines.keys().copied().collect();
        if machines.len() >= 3 {
            let chosen: Vec<_> = (0..3)
                .map(|_| machines.remove(self.bench.below(machines.len())))
                .collect();
            let servers: Vec<_> = chosen
                .iter()
                .filter_map(|machine| self.drawn(&self.model.machines[machine].servers))
                .collect();
            let home = self.home(&chosen);
            let key = self.issue();
            let condition = Rc::new(Condition::healthy(0));
            let members = servers.iter().map(|server| id(*server)).collect();
            self.roster.raise_team(key.into(), members, condition);
            self.roster.settle(key.into(), home.into());
            self.model.raise_team(key, &servers, home);
        }
    }

    fn remove_team(&mut self, position: usize) {
        let team = self.model.remove_team(position);
        assert_eq!(self.roster.remove_team(team.key.into()), Some(position));
        assert_eq!(self.roster.remove_team(team.key.into()), None);
    }

    fn remove_some_team(&mut self) {
        let positions: Vec<_> = (0..self.model.teams.len()).collect();
        if let Some(position) = self.drawn(&positions) {
            self.remove_team(position);
        }
    }

    fn remove_some_machine_team(&mut self) {
        let positions: Vec<_> = (0..self.model.machine_teams.len()).collect();
        if let Some(position) = self.drawn(&positions) {
            while let Some(lodger) = self.model.machine_teams[position].teams.first() {
                let mut teams = self.model.teams.iter();
                let lodger = teams.position(|team| team.key == *lodger);
                self.remove_team(lodger.expect("lodgers are teams"));
            }
            let team = self.model.remove_machine_team(position);
            let removed = self.roster.remove_machine_team(team.key.into());
            assert_eq!(removed, Some(position));
        }
    }

    fn vacate(&mut self, server: usize) {
        let machine = self.model.leave(server);
        self.roster.leave(id(server));
        if self.model.machines[&machine].servers.is_empty() {
            let positions = self.model.remove_machine(machine);
            assert_eq!(self.roster.remove_machine(&zone(machine)), positions);
        }
    }

    fn depart(&mut self) {
        let servers: Vec<_> = self.model.servers.keys().copied().collect();
        if let Some(server) = self.drawn(&servers) {
            self.model.part(server);
            self.roster.part(id(server));
            self.agree();
            let holds = |team: &TeamRow| team.servers.contains(&server);
            let mut scanned = 0;
            while let Some(position) = self.model.teams[scanned..].iter().position(holds) {
                scanned += position;
                assert_eq!(
                    self.roster.first_team_with(id(server), scanned),
                    Some(scanned)
                );
                assert_eq!(self.roster.first_team_with(id(server), 0), Some(scanned));
                self.remove_team(scanned);
                self.agree();
            }
            assert_eq!(self.roster.first_team_with(id(server), 0), None);
            self.vacate(server);
            let machine = self.model.servers.remove(&server);
            let machine = machine.and_then(|row| row.machine).expect("housed");
            self.model.departed.insert(server, machine);
            self.roster.remove_server(id(server));
        }
    }

    fn move_house(&mut self) {
        let servers: Vec<_> = self.model.servers.keys().copied().collect();
        if let Some(server) = self.drawn(&servers) {
            let machine = self.bench.below(8);
            self.vacate(server);
            self.roster.relocate(id(server), locality(machine));
            self.roster.house(id(server));
            self.model.house(server, machine);
            self.agree();
            for key in self.model.servers[&server].teams.clone() {
                let mut teams = self.model.teams.iter();
                let position = teams.position(|team| team.key == key);
                self.remove_team(position.expect("servers list live teams"));
            }
        }
    }

    fn forget(&mut self) {
        let departed: Vec<_> = self.model.departed.keys().copied().collect();
        if let Some(server) = self.drawn(&departed) {
            self.model.departed.remove(&server);
            self.roster.forget(id(server));
        }
    }

    fn step(&mut self) {
        match self.bench.below(16) {
            0 => {
                let server = 12 + self.issue() as usize;
                self.arrive(server, self.bench.below(8));
            }
            1 => self.depart(),
            2 => self.move_house(),
            3 => self.forget(),
            4 => self.remove_some_machine_team(),
            5..8 => self.remove_some_team(),
            _ => self.raise_team(),
        }
    }

    fn agree(&self) {
        let teams: Vec<_> = self.model.teams.iter().map(|team| team.key).collect();
        assert_eq!(names(self.roster.team_keys()), teams);
        let machine_teams = &self.model.machine_teams;
        let homes: Vec<_> = machine_teams.iter().map(|team| team.key).collect();
        assert_eq!(names(self.roster.machine_team_keys()), homes);
        for team in &self.model.teams {
            let home = self.roster.home_of(team.key.into()).map(u64::from);
            let stands = homes.contains(&team.home);
            assert_eq!(home, stands.then_some(team.home));
        }
        for team in machine_teams {
            assert_eq!(names(self.roster.lodgers(team.key.into())), team.teams);
        }
        for (server, row) in &self.model.servers {
            assert_eq!(names(self.roster.teams_of(id(*server))), row.teams);
            let machine = row.machine.map(zone);
            assert_eq!(self.roster.residence(id(*server)), machine.as_ref());
        }
        for (server, machine) in &self.model.departed {
            assert_eq!(self.roster.residence(id(*server)), Some(&zone(*machine)));
            assert!(self.roster.teams_of(id(*server)).is_empty());
        }
        for (machine, row) in &self.model.machines {
            let machine = zone(*machine);
            let servers: Vec<_> = row.servers.iter().map(|server| id(*server)).collect();
            assert_eq!(self.roster.residents(&machine), servers);
            assert_eq!(names(self.roster.machine_teams_on(&machine)), row.teams);
            let size = MachineSize {
                servers: row.servers.len(),
                teams: row.teams.len(),
            };
            assert_eq!(self.roster.machine_size(&machine), size);
        }
    }
}

#[test]
fn every_list_keeps_the_order_of_a_plain_vector_with_swapped_removals() {
    (0..60).for_each(|seed| {
        let mut twins = Twins::seeded(seed);
        (0..300).for_each(|_| {
            twins.step();
            twins.agree();
        });
    });
}

#[test]
fn a_team_is_housed_while_its_machine_team_stands() {
    let mut twins = Twins::seeded(3);
    twins.raise_team();
    let team = twins.model.teams[0].clone();
    let members: Vec<_> = team.servers.iter().map(|server| id(*server)).collect();
    assert!(twins.roster.is_housed(&members));
    assert!(twins.roster.remove_machine_team(team.home.into()).is_some());
    assert!(!twins.roster.is_housed(&members));
    assert!(twins.roster.lodgers(team.home.into()).is_empty());
    assert!(twins.roster.home_of(team.key.into()).is_none());
    let machines = team.servers.iter().map(|server| zone(server % 6)).collect();
    twins.roster.raise_machine_team(team.home.into(), machines);
    assert!(twins.roster.is_housed(&members));
    assert!(twins.roster.home_of(team.key.into()).is_none());
    assert!(twins.roster.first_lodger(team.home.into()).is_none());
    twins.roster.settle(team.key.into(), team.home.into());
    let first = twins.roster.first_lodger(team.home.into());
    assert_eq!(first.map(u64::from), Some(team.key));
    assert!(!twins.roster.is_housed(&[id(999)]));
}

#[test]
fn a_departed_server_is_remembered_until_its_handle_goes() {
    let mut roster = Roster::default();
    roster.admit(id(1), locality(4));
    assert_eq!(roster.residence(id(1)), None);
    roster.house(id(1));
    roster.leave(id(1));
    assert!(roster.residents(&zone(4)).is_empty());
    assert_eq!(roster.residence(id(1)), Some(&zone(4)));
    assert!(roster.remove_machine(&zone(4)).is_empty());
    roster.remove_server(id(1));
    assert_eq!(roster.residence(id(1)), Some(&zone(4)));
    roster.forget(id(1));
    assert_eq!(roster.residence(id(1)), None);
}

#[test]
fn a_condition_outlives_the_team_in_the_roster() {
    let condition = Rc::new(Condition::healthy(140));
    let mut roster = Roster::default();
    roster.admit(id(1), locality(1));
    roster.raise_team(5.into(), vec![id(1)], condition.clone());
    condition.assess(Standing::Unhealthy);
    condition.configure(Configuration::Wrong);
    condition.prioritize(950);
    assert!(matches!(roster.holder(&[id(1)]), Holder::Team(950)));
    assert_eq!(roster.remove_team(5.into()), Some(0));
    assert_eq!(condition.standing(), Standing::Unhealthy);
    assert_eq!(condition.configuration(), Configuration::Wrong);
    assert_eq!(condition.priority(), 950);
    roster.raise_team(5.into(), vec![id(1)], condition);
    assert!(matches!(roster.holder(&[id(1)]), Holder::Team(950)));
    assert!(roster.team_within(&[id(1)], Wanted::Healthy).is_none());
}
