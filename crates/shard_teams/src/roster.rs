use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fmt::{Display, Formatter},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_runtime::{
    event::{Event, Severity},
    host::Host,
};

use crate::{
    chooser::Preference,
    condition::Condition,
    figures::{Crew, Figures},
    locality::{Locality, ZONE},
    membership::LaggingZones,
    placement::{Atlas, Entry},
    policy::Policy,
    shelf::{Key, Shelf, remove_all, remove_first},
    tracker::Holder,
};

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ServerId {
    pub high: u64,
    pub low: u64,
}

impl ServerId {
    pub fn short(self) -> String {
        format!("{:016x}", self.high)
    }
}

impl Display for ServerId {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{:016x}{:016x}", self.high, self.low)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MachineId(pub Bytes);

impl Display for MachineId {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}", String::from_utf8_lossy(&self.0))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Healthy,
    Unhealthy,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wanted {
    Healthy,
    Any,
}

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pause {
    Running,
    Paused,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Entrance {
    Open,
    Closed,
}

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Configuration {
    Right,
    Wrong,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Admission {
    pub space: Entrance,
    pub cpu: Entrance,
}

#[derive(Clone, Debug)]
pub struct Goals {
    pub policy: Policy,
    pub team_size: usize,
    pub desired_per_server: usize,
    pub most_per_server: usize,
    pub machine_teams: MachineTeamGoal,
    pub needed: BTreeSet<Bytes>,
    pub attempts: usize,
    pub overlap_penalty: i64,
    pub extra_when_stuck: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MachineTeamGoal {
    AsManyAsServerTeams,
    AsDesired,
}

impl Goals {
    pub fn teams_per_server(&self) -> usize {
        self.desired_per_server * (self.team_size + 1) / 2
    }

    fn machine_teams_per_machine(&self) -> usize {
        match self.machine_teams {
            MachineTeamGoal::AsManyAsServerTeams => self.teams_per_server(),
            MachineTeamGoal::AsDesired => self.desired_per_server,
        }
    }

    fn accepts(&self, locality: &Locality) -> bool {
        self.needed.iter().all(|name| locality.names(name))
    }
}

pub(crate) struct Server {
    pub locality: Locality,
    pub standing: Standing,
    entry: Entry,
    pub teams: Vec<Key<Team>>,
    pub machine: Option<MachineId>,
    pub figures: Figures,
}

impl Server {
    pub fn zone(&self) -> MachineId {
        let zone = self.locality.get(ZONE);
        MachineId(zone.cloned().expect("every server names its zone"))
    }
}

#[derive(Default)]
pub(crate) struct Machine {
    pub servers: Vec<ServerId>,
    pub teams: Vec<Key<MachineTeam>>,
}

pub struct MachineTeam {
    pub(crate) machines: Vec<MachineId>,
    sorted: Vec<MachineId>,
    teams: Vec<Key<Team>>,
}

pub struct Team {
    pub(crate) servers: Rc<[ServerId]>,
    machine_team: Option<Key<MachineTeam>>,
    pub(crate) condition: Rc<Condition>,
    admission: Admission,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Spread {
    pub least: i64,
    pub most: i64,
}

impl FromIterator<usize> for Spread {
    fn from_iter<I: IntoIterator<Item = usize>>(counts: I) -> Self {
        let empty = Self {
            least: i64::MAX,
            most: 0,
        };
        counts.into_iter().fold(empty, |spread, count| Self {
            least: spread.least.min(count as i64),
            most: spread.most.max(count as i64),
        })
    }
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Census {
    pub healthy_servers: usize,
    pub healthy_machines: usize,
    pub teams_on_server: Spread,
    pub machine_teams_on_machine: Spread,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MachineSize {
    pub servers: usize,
    pub teams: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Pick {
    pub position: usize,
    pub count: usize,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Inspection {
    Never,
    Chance(f64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LastBuild {
    Succeeded,
    Failed,
}

#[derive(Default)]
pub struct Roster {
    atlas: Atlas,
    servers: BTreeMap<ServerId, Server>,
    departed: HashMap<ServerId, MachineId>,
    machines: BTreeMap<MachineId, Machine>,
    machine_teams: Shelf<MachineTeam>,
    teams: Shelf<Team>,
    lowest_from: usize,
    highest_from: usize,
    pub lagging: LaggingZones,
}

impl Roster {
    pub fn admit(&mut self, id: ServerId, locality: Locality) {
        let entry = self.atlas.add(&locality);
        let server = Server {
            locality,
            standing: Standing::Unhealthy,
            entry,
            teams: Vec::new(),
            machine: None,
            figures: Figures::default(),
        };
        self.servers.insert(id, server);
    }

    pub fn relocate(&mut self, id: ServerId, locality: Locality) {
        if let Some(server) = self.servers.get_mut(&id) {
            server.locality = locality;
        }
    }

    pub fn assess(&mut self, id: ServerId, standing: Standing) {
        if let Some(server) = self.servers.get_mut(&id) {
            server.standing = standing;
        }
    }

    pub fn measure(&mut self, id: ServerId, figures: Figures) {
        if let Some(server) = self.servers.get_mut(&id) {
            server.figures = figures;
        }
    }

    pub fn redraw(&mut self) {
        self.atlas = Atlas::default();
        for server in self.servers.values_mut() {
            server.entry = self.atlas.add(&server.locality);
        }
    }

    pub fn house(&mut self, id: ServerId) {
        let server = self.servers.get_mut(&id).expect("the server is known");
        let zone = server.zone();
        server.machine = Some(zone.clone());
        self.machines.entry(zone).or_default().servers.push(id);
    }

    pub fn leave(&mut self, id: ServerId) {
        let housed = self.servers.get(&id).and_then(|it| it.machine.as_ref());
        if let Some(machine) = housed.and_then(|zone| self.machines.get_mut(zone)) {
            remove_first(&mut machine.servers, |held| *held == id);
        }
    }

    pub fn remove_server(&mut self, id: ServerId) {
        let housed = self.servers.remove(&id).and_then(|server| server.machine);
        self.departed.extend(housed.map(|machine| (id, machine)));
    }

    pub fn forget(&mut self, id: ServerId) {
        self.departed.remove(&id);
    }

    pub fn remove_machine(&mut self, id: &MachineId) -> Vec<usize> {
        let joined = self.machines.remove(id).unwrap_or_default().teams;
        joined.iter().for_each(|key| self.evict(*key));
        let teams = &self.machine_teams;
        let neighbours: BTreeSet<_> = joined
            .iter()
            .filter_map(|key| teams.get(*key))
            .flat_map(|team| &team.machines)
            .collect();
        for neighbour in neighbours {
            if let Some(machine) = self.machines.get_mut(neighbour) {
                remove_all(&mut machine.teams, |key| {
                    let team = teams.get(*key);
                    team.is_some_and(|team| team.machines.contains(id))
                });
            }
        }
        self.machine_teams
            .discard(|team| team.machines.contains(id))
    }

    pub fn raise_machine_team(&mut self, key: Key<MachineTeam>, machines: Vec<MachineId>) {
        for id in &machines {
            let machine = self.machines.get_mut(id).expect("the machine is known");
            machine.teams.push(key);
        }
        let mut sorted = machines.clone();
        sorted.sort();
        let team = MachineTeam {
            machines,
            sorted,
            teams: Vec::new(),
        };
        self.machine_teams.push(key, team);
    }

    pub fn remove_machine_team(&mut self, key: Key<MachineTeam>) -> Option<usize> {
        self.evict(key);
        let taken = self.machine_teams.take(key)?;
        for id in &taken.item.machines {
            if let Some(machine) = self.machines.get_mut(id) {
                remove_first(&mut machine.teams, |held| *held == key);
            }
        }
        Some(taken.position)
    }

    pub fn raise_team(&mut self, key: Key<Team>, servers: Vec<ServerId>, condition: Rc<Condition>) {
        for id in &servers {
            let server = self.servers.get_mut(id).expect("the server is known");
            server.teams.push(key);
        }
        let team = Team {
            servers: servers.into(),
            machine_team: None,
            condition,
            admission: Admission {
                space: Entrance::Open,
                cpu: Entrance::Open,
            },
        };
        self.teams.push(key, team);
    }

    pub fn holder(&self, servers: &[ServerId]) -> Holder {
        let first = servers.first();
        match first.map(|id| self.servers.get(id)) {
            None => Holder::Nobody,
            Some(None) => Holder::Departed,
            Some(Some(server)) => {
                let mut teams = server.teams.iter().map(|key| self.team(*key));
                teams
                    .find(|team| *team.servers == *servers)
                    .map_or(Holder::Untracked, |team| {
                        Holder::Team(team.condition.priority())
                    })
            }
        }
    }

    pub fn settle(&mut self, key: Key<Team>, home: Key<MachineTeam>) {
        if let Some(team) = self.teams.get_mut(key) {
            team.machine_team = Some(home);
        }
        if let Some(home) = self.machine_teams.get_mut(home) {
            home.teams.push(key);
        }
    }

    fn evict(&mut self, home: Key<MachineTeam>) {
        for key in self.lodgers(home).to_vec() {
            let team = self.teams.get_mut(key);
            if let Some(team) = team.filter(|team| team.machine_team == Some(home)) {
                team.machine_team = None;
            }
        }
    }

    pub fn part(&mut self, removed: ServerId) {
        let teams = &self.teams;
        let joined = self.servers.get(&removed).map(|server| &server.teams);
        let joined = joined
            .into_iter()
            .flatten()
            .filter_map(|key| teams.get(*key));
        let neighbours: BTreeSet<_> = joined
            .flat_map(|team| team.servers.iter().copied())
            .filter(|id| *id != removed)
            .collect();
        for neighbour in neighbours {
            if let Some(server) = self.servers.get_mut(&neighbour) {
                remove_all(&mut server.teams, |key| {
                    let team = teams.get(*key);
                    team.is_some_and(|team| team.servers.contains(&removed))
                });
            }
        }
    }

    pub fn remove_team(&mut self, key: Key<Team>) -> Option<usize> {
        let taken = self.teams.take(key)?;
        for id in &*taken.item.servers {
            if let Some(server) = self.servers.get_mut(id) {
                remove_first(&mut server.teams, |held| *held == key);
            }
        }
        let home = taken.item.machine_team;
        if let Some(home) = home.and_then(|home| self.machine_teams.get_mut(home)) {
            remove_first(&mut home.teams, |held| *held == key);
        }
        Some(taken.position)
    }

    pub fn first_team_with(&self, id: ServerId, from: usize) -> Option<usize> {
        let mut teams = self.teams.iter().enumerate().skip(from);
        let found = teams.find(|(_, team)| team.servers.contains(&id));
        found.map(|(position, _)| position)
    }

    pub fn teams_of(&self, id: ServerId) -> &[Key<Team>] {
        self.servers.get(&id).map_or(&[], |server| &server.teams)
    }

    pub fn home_of(&self, key: Key<Team>) -> Option<Key<MachineTeam>> {
        self.teams.get(key)?.machine_team
    }

    pub fn lodgers(&self, key: Key<MachineTeam>) -> &[Key<Team>] {
        self.machine_teams.get(key).map_or(&[], |team| &team.teams)
    }

    pub fn machines_in(&self, key: Key<MachineTeam>) -> String {
        let team = self.machine_teams.get(key);
        named(team.map_or(&[], |team| &team.sorted))
    }

    pub fn first_lodger(&self, home: Key<MachineTeam>) -> Option<Key<Team>> {
        let first = self.lodgers(home).first().copied()?;
        let housed = self.home_of(first).map(|key| self.machine_team(key));
        let housed = housed.map(|team| &team.sorted);
        assert_eq!(housed, Some(&self.machine_team(home).sorted));
        Some(first)
    }

    pub fn residence(&self, id: ServerId) -> Option<&MachineId> {
        let server = self.servers.get(&id);
        server.map_or_else(|| self.departed.get(&id), |server| server.machine.as_ref())
    }

    pub fn residents(&self, id: &MachineId) -> &[ServerId] {
        self.machines
            .get(id)
            .map_or(&[], |machine| &machine.servers)
    }

    pub fn machine_teams_on(&self, id: &MachineId) -> &[Key<MachineTeam>] {
        self.machines.get(id).map_or(&[], |machine| &machine.teams)
    }

    pub fn machine_size(&self, id: &MachineId) -> MachineSize {
        MachineSize {
            servers: self.residents(id).len(),
            teams: self.machine_teams_on(id).len(),
        }
    }

    pub fn machine_team_of(&self, machines: &[MachineId]) -> Option<Key<MachineTeam>> {
        let mut teams = self.machine_teams_on(machines.first()?).iter().copied();
        teams.find(|key| self.machine_team(*key).sorted == machines)
    }

    pub fn is_housed(&self, servers: &[ServerId]) -> bool {
        let machines = servers.iter().map(|id| self.residence(*id).cloned());
        machines.collect::<Option<Vec<_>>>().is_some_and(|homes| {
            let mut sorted = homes.clone();
            sorted.sort();
            homes.iter().all(|home| {
                let mut teams = self.machine_teams_on(home).iter();
                teams.any(|key| self.machine_team(*key).sorted == sorted)
            })
        })
    }

    pub fn satisfies(&mut self, goals: &Goals, host: &impl Host, servers: &[ServerId]) -> bool {
        let entries: Vec<_> = servers.iter().map(|id| self.servers[id].entry).collect();
        self.atlas.satisfies(&goals.policy, host, &entries)
    }

    pub fn team_within(&self, servers: &[ServerId], wanted: Wanted) -> Option<Key<Team>> {
        let known = servers.iter().filter_map(|id| self.servers.get(id));
        let mut keys = known.flat_map(|server| &server.teams).copied();
        keys.find(|key| {
            let team = self.team(*key);
            let suits = wanted == Wanted::Any || team.condition.standing() == Standing::Healthy;
            suits && team.servers.iter().all(|id| servers.contains(id))
        })
    }

    pub fn team_of(&self, servers: &[ServerId]) -> Option<Key<Team>> {
        let sorted = |servers: &[ServerId]| {
            let mut servers = servers.to_vec();
            servers.sort();
            servers
        };
        let wanted = sorted(servers);
        let mut keys = self.teams.keys().iter().copied();
        keys.find(|key| sorted(&self.team(*key).servers) == wanted)
    }

    pub fn random_team_without(&self, excluded: ServerId, host: &impl Host) -> Vec<ServerId> {
        let spared = |team: &&Team| !team.servers.contains(&excluded);
        let healthy = |team: &&Team| team.condition.standing() == Standing::Healthy && spared(team);
        let useful = |team: &&Team| !healthy(team) && team.servers.iter().any(|id| *id != excluded);
        let best: Vec<_> = self.teams.iter().filter(healthy).collect();
        let backup: Vec<_> = self.teams.iter().filter(useful).collect();
        let candidates = if best.is_empty() { &backup } else { &best };
        let drawn = match candidates.len() {
            0 => None,
            count => candidates.get(host.between(0..count as i64) as usize),
        };
        let members = drawn.into_iter().flat_map(|team| &*team.servers);
        let members: Vec<_> = members.filter(|id| **id != excluded).copied().collect();
        if best.is_empty() && !backup.is_empty() {
            host.report(
                Event::info(c"FoundNonoptimalTeamForDroppedShard")
                    .detail(c"Team", described(&members)),
            );
        }
        members
    }

    pub fn lacks_teams(&self, goals: &Goals) -> bool {
        self.healthy_servers()
            .any(|server| server.teams.len() < goals.teams_per_server())
    }

    pub fn lacks_machine_teams(&self, goals: &Goals) -> bool {
        self.healthy_machines()
            .any(|machine| machine.teams.len() < goals.machine_teams_per_machine())
    }

    pub fn healthy_machine_teams(&self, goals: &Goals) -> usize {
        let healthy = |team: &&MachineTeam| {
            assert_eq!(team.machines.len(), goals.team_size);
            self.is_team_of_healthy(team)
        };
        self.machine_teams.iter().filter(healthy).count()
    }

    pub fn census(&self) -> Census {
        Census {
            healthy_servers: self.healthy_servers().count(),
            healthy_machines: self.healthy_machines().count(),
            teams_on_server: self.healthy_servers().map(|it| it.teams.len()).collect(),
            machine_teams_on_machine: self.healthy_machines().map(|it| it.teams.len()).collect(),
        }
    }

    pub fn emptiest_machine_team(&self, inspection: Inspection, host: &impl Host) -> Option<Pick> {
        let mut emptiest: Option<Pick> = None;
        for (position, team) in self.machine_teams.iter().enumerate() {
            let inspected = match inspection {
                Inspection::Never => false,
                Inspection::Chance(chance) => host.uniform() < chance,
            };
            if inspected {
                self.inspect(team, host);
            }
            let count = team.teams.len();
            if emptiest.is_none_or(|pick| count < pick.count) {
                emptiest = Some(Pick { position, count });
            }
        }
        emptiest
    }

    fn inspect(&self, machine_team: &MachineTeam, host: &impl Host) {
        let belongs = |team: &&Team| {
            let home = team.machine_team;
            let home = home.and_then(|key| self.machine_teams.get(key));
            home.is_some_and(|home| home.sorted == machine_team.sorted)
        };
        let counted = self.teams.iter().filter(belongs).count();
        if counted != machine_team.teams.len() {
            host.report(
                Event::error(c"ServerTeamCountOnMachineIncorrect")
                    .detail(c"MachineTeam", named(&machine_team.sorted))
                    .detail(c"ServerTeamsSize", machine_team.teams.len())
                    .detail(c"CountedServerTeams", counted),
            );
        }
    }

    pub fn most_shared_machine_team(&self, goals: &Goals) -> Option<Pick> {
        let shared = self.machine_teams.iter().map(|team| {
            let counts = team.machines.iter().map(|id| self.machines[id].teams.len());
            counts.min().unwrap_or(usize::MAX)
        });
        first_largest(shared, goals.teams_per_server())
    }

    pub fn most_shared_team(&self, goals: &Goals) -> Option<Pick> {
        let shared = self.teams.iter().map(|team| {
            let counts = team.servers.iter().map(|id| self.servers[id].teams.len());
            counts.min().unwrap_or(usize::MAX)
        });
        first_largest(shared, goals.teams_per_server())
    }

    pub fn report_quality(&self, goals: &Goals, last_build: LastBuild, host: &impl Host) {
        let average = (self.teams.count() * goals.team_size) as f64 / self.servers.len() as f64;
        let mut least = i64::from(i32::MAX);
        let mut most = i64::from(i32::MIN);
        let mut variance = 0.0;
        let mut on_machine: BTreeMap<MachineId, i64> = BTreeMap::new();
        for server in self.healthy_servers() {
            let count = server.teams.len();
            let distance = count as f64 - average;
            least = least.min(count as i64);
            most = most.max(count as i64);
            variance = distance.mul_add(distance, variance);
            *on_machine.entry(server.zone()).or_default() += count as i64;
            if last_build == LastBuild::Succeeded && count < goals.teams_per_server() {
                host.report(
                    Event::error(c"NewAddServerNotMatchTargetSTCount")
                        .detail(c"CurrentServerTeams", count)
                        .detail(c"TargetServerTeams", goals.teams_per_server()),
                );
            }
        }
        let severity = match least > 0 {
            true => Severity::Info,
            false => Severity::Warning,
        };
        let sparest = on_machine.values().min().copied();
        let fullest = on_machine.values().max().copied();
        host.report(
            Event::new(severity, c"DataDistributionTeamQuality")
                .detail(c"Servers", self.servers.len())
                .detail(c"Teams", self.teams.count())
                .detail(c"TeamsPerServer", average)
                .detail(
                    c"Variance",
                    variance / (average * average) / self.servers.len() as f64,
                )
                .detail(c"ServerMinTeams", least)
                .detail(c"ServerMaxTeams", most)
                .detail(c"MachineMinTeams", sparest.unwrap_or(i32::MAX.into()))
                .detail(c"MachineMaxTeams", fullest.unwrap_or(i32::MIN.into())),
        );
    }

    pub fn team_keys(&self) -> &[Key<Team>] {
        self.teams.keys()
    }

    pub fn machine_team_keys(&self) -> &[Key<MachineTeam>] {
        self.machine_teams.keys()
    }

    pub(crate) fn healthy_teams(&self) -> impl Iterator<Item = Key<Team>> {
        let keys = self.teams.keys().iter().copied();
        keys.filter(|key| self.team_standing(*key) == Standing::Healthy)
    }

    pub(crate) fn team_standing(&self, key: Key<Team>) -> Standing {
        self.team(key).condition.standing()
    }

    pub(crate) fn admission(&self, key: Key<Team>) -> Admission {
        self.team(key).admission
    }

    pub fn members(&self, key: Key<Team>) -> Rc<[ServerId]> {
        self.team(key).servers.clone()
    }

    pub(crate) fn crew(&self, key: Key<Team>) -> Crew<'_> {
        self.crew_of(self.team(key))
    }

    pub(crate) fn crews(&self) -> impl Iterator<Item = Crew<'_>> {
        self.teams.iter().map(|team| self.crew_of(team))
    }

    pub(crate) fn pause(&self, key: Key<Team>, paused: Option<ServerId>) -> Pause {
        let members = &self.team(key).servers;
        match paused.is_some_and(|id| members.contains(&id)) {
            true => Pause::Paused,
            false => Pause::Running,
        }
    }

    pub(crate) fn start(&self, preference: Preference) -> usize {
        match preference {
            Preference::Lower => self.lowest_from,
            Preference::Higher => self.highest_from,
        }
    }

    pub(crate) fn start_from(&mut self, preference: Preference, position: usize) {
        match preference {
            Preference::Lower => self.lowest_from = position,
            Preference::Higher => self.highest_from = position,
        }
    }

    pub(crate) fn admit_teams(&mut self, admitted: Vec<(Key<Team>, Admission)>) {
        self.teams.for_each(|team| {
            team.admission = Admission {
                space: Entrance::Closed,
                cpu: Entrance::Closed,
            };
        });
        for (key, admission) in admitted {
            if let Some(team) = self.teams.get_mut(key) {
                team.admission = admission;
            }
        }
    }

    fn team(&self, key: Key<Team>) -> &Team {
        self.teams.get(key).expect("servers only list live teams")
    }

    fn crew_of(&self, team: &Team) -> Crew<'_> {
        let members = team.servers.iter();
        members.map(|id| &self.servers[id].figures).collect()
    }

    pub(crate) fn server(&self, id: ServerId) -> &Server {
        &self.servers[&id]
    }

    pub(crate) fn servers(&self) -> &BTreeMap<ServerId, Server> {
        &self.servers
    }

    pub(crate) fn machines(&self) -> &BTreeMap<MachineId, Machine> {
        &self.machines
    }

    pub(crate) fn machine_team(&self, key: Key<MachineTeam>) -> &MachineTeam {
        self.machine_teams
            .get(key)
            .expect("machines only list live machine teams")
    }

    pub(crate) fn machine_team_count(&self) -> usize {
        self.machine_teams.count()
    }

    pub(crate) fn is_healthy(&self, id: &ServerId) -> bool {
        self.servers
            .get(id)
            .is_some_and(|server| server.standing == Standing::Healthy)
    }

    pub fn is_machine_healthy(&self, id: &MachineId) -> bool {
        let machine = self.machines.get(id);
        machine.is_some_and(|machine| machine.servers.iter().any(|id| self.is_healthy(id)))
    }

    pub(crate) fn is_team_of_healthy(&self, team: &MachineTeam) -> bool {
        team.machines.iter().all(|id| self.is_machine_healthy(id))
    }

    pub(crate) fn overlap(&self, servers: &[ServerId]) -> usize {
        let teams = servers.first().map(|id| self.servers[id].teams.iter());
        let shared = teams.into_iter().flatten().filter_map(|key| {
            let team = self.teams.get(*key)?;
            Some(
                servers
                    .iter()
                    .filter(|id| team.servers.contains(id))
                    .count(),
            )
        });
        shared.max().unwrap_or(0)
    }

    pub(crate) fn machine_overlap(&self, machines: &[MachineId]) -> usize {
        let teams = machines.first().map(|id| self.machines[id].teams.iter());
        let shared = teams.into_iter().flatten().map(|key| {
            let team = self.machine_team(*key);
            machines
                .iter()
                .filter(|id| team.machines.contains(id))
                .count()
        });
        shared.max().unwrap_or(0)
    }

    pub(crate) fn acceptable<'a>(
        &self,
        goals: &Goals,
        servers: &'a [ServerId],
    ) -> Option<&'a ServerId> {
        servers
            .first()
            .filter(|id| goals.accepts(&self.servers[id].locality))
    }

    pub(crate) fn teams(&self) -> impl Iterator<Item = &Team> {
        self.teams.iter()
    }

    fn healthy_servers(&self) -> impl Iterator<Item = &Server> {
        self.servers
            .values()
            .filter(|server| server.standing == Standing::Healthy)
    }

    fn healthy_machines(&self) -> impl Iterator<Item = &Machine> {
        self.machines
            .values()
            .filter(|machine| machine.servers.iter().any(|id| self.is_healthy(id)))
    }
}

impl Display for Roster {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        for (id, server) in &self.servers {
            let standing = server.standing as u8;
            write!(formatter, "server {id} {standing} ")?;
            let metrics = server.figures.metrics.unwrap_or_default();
            write!(formatter, "{} {} ", metrics.load, metrics.available)?;
            write!(formatter, "{} ", server.figures.data_in_flight)?;
            write!(formatter, "{} ", server.figures.read_in_flight)?;
            let cpu = server.figures.cpu.map_or(0, f64::to_bits);
            writeln!(formatter, "{cpu}")?;
        }
        for id in self.machines.keys() {
            writeln!(formatter, "machine {id}")?;
        }
        for key in self.machine_teams.keys() {
            writeln!(formatter, "machine team {}", u64::from(*key))?;
        }
        for key in self.teams.keys() {
            writeln!(formatter, "team {}", u64::from(*key))?;
        }
        Ok(())
    }
}

fn described(servers: &[ServerId]) -> String {
    match servers {
        [] => "[no items]".to_owned(),
        _ => {
            let names = servers.iter().map(|id| format!("{:016x}", id.high));
            names.collect::<Vec<_>>().join(",")
        }
    }
}

fn named(machines: &[MachineId]) -> String {
    match machines {
        [] => "[unset]".to_owned(),
        _ => machines.iter().map(|id| format!("{id} ")).collect(),
    }
}

fn first_largest(counts: impl Iterator<Item = usize>, floor: usize) -> Option<Pick> {
    counts.enumerate().filter(|(_, count)| *count > floor).fold(
        None,
        |best: Option<Pick>, (position, count)| {
            best.filter(|pick| pick.count >= count)
                .or(Some(Pick { position, count }))
        },
    )
}
