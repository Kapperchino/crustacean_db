use std::{cell::RefCell, rc::Rc};

use crustacean_runtime::host::Operation;
use crustacean_shard_movement::team::Team;
use crustacean_shard_teams::{
    figures::{Crew, Figures, InFlight},
    portrait::{Canvas, MachineSketch, Pose, ServerSketch, Sitter, StandingSketch, TeamSketch},
    roster::{Configuration, MachineId, ServerId, Standing},
    shelf::Key,
    tracker::Answer,
};
use futures::{
    FutureExt,
    future::{Either, select},
};

use super::{
    collection::{Collection, listed},
    resident::Resident,
    squad::Squad,
};
use crate::voice::Voice;

pub type Signal = Rc<dyn Fn() -> Operation<()>>;

#[derive(Default)]
struct Scene {
    servers: Vec<Rc<Resident>>,
    squads: Vec<Rc<Squad>>,
    machines: Vec<MachineId>,
    machine_teams: Vec<u64>,
}

pub struct Easel {
    collection: Rc<Collection>,
    signal: Signal,
    scene: RefCell<Scene>,
}

impl Easel {
    pub fn new(collection: &Rc<Collection>, signal: Signal) -> Self {
        Self {
            collection: collection.clone(),
            signal,
            scene: RefCell::default(),
        }
    }

    fn resident(&self, place: usize) -> Rc<Resident> {
        self.scene.borrow().servers[place].clone()
    }

    fn squad(&self, place: usize) -> Rc<Squad> {
        self.scene.borrow().squads[place].clone()
    }

    fn located(&self, place: usize) -> MachineId {
        self.scene.borrow().machines[place].clone()
    }

    fn figures(&self, squad: &Squad) -> Vec<Figures> {
        let residents = self.collection.residents.borrow();
        let members = squad.servers.iter().filter_map(|id| residents.get(id));
        members.map(|member| member.figures()).collect()
    }
}

impl Sitter for Easel {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.collection.voice
    }

    fn primary(&self) -> Answer {
        self.collection.primary()
    }

    fn pose(&self) -> Pose {
        self.collection.settings.pose
    }

    fn asked(&self) -> Operation<()> {
        let wanted = self.collection.portrait_wanted.next();
        let signalled = (self.signal)();
        async move {
            match select(wanted, signalled).await {
                Either::Left((asked, _)) | Either::Right((asked, _)) => asked,
            }
        }
        .boxed_local()
    }

    fn capture(&self) -> Canvas {
        let roster = self.collection.roster.borrow();
        let residents = self.collection.residents.borrow();
        let squads = self.collection.squads.borrow();
        let machines = residents.keys().filter_map(|id| roster.residence(*id));
        let mut machines: Vec<MachineId> = machines.cloned().collect();
        machines.sort();
        machines.dedup();
        let scene = Scene {
            servers: residents.values().cloned().collect(),
            squads: roster
                .team_keys()
                .iter()
                .filter_map(|key| squads.get(&u64::from(*key)).cloned())
                .collect(),
            machines,
            machine_teams: roster
                .machine_team_keys()
                .iter()
                .map(|key| u64::from(*key))
                .collect(),
        };
        let canvas = Canvas {
            team_size: self.collection.charter.team_size as i32,
            servers: scene.servers.len(),
            teams: scene.squads.len(),
            machines: scene.machines.len(),
            machine_teams: scene.machine_teams.len(),
        };
        self.scene.replace(scene);
        canvas
    }

    fn server(&self, place: usize) -> ServerSketch {
        let resident = self.resident(place);
        let figures = resident.figures();
        let metrics = figures.metrics.unwrap_or_default();
        let roster = self.collection.roster.borrow();
        ServerSketch {
            server: resident.id,
            teams: roster.teams_of(resident.id).len(),
            is_desired: Answer::from(self.collection.is_local(&resident)),
            data_in_flight: figures.data_in_flight,
            read_in_flight: figures.read_in_flight,
            is_paused: Answer::No,
            is_measured: Answer::from(figures.metrics.is_some()),
            available: metrics.available,
            capacity: metrics.capacity,
            load: metrics.load,
            has_statistics: Answer::from(figures.cpu.is_some()),
            cpu: figures.cpu.unwrap_or(0.0),
        }
    }

    fn server_machine(&self, place: usize) -> String {
        let roster = self.collection.roster.borrow();
        let machine = roster.residence(self.resident(place).id);
        machine.map(ToString::to_string).unwrap_or_default()
    }

    fn standing(&self, place: usize) -> StandingSketch {
        let resident = self.resident(place);
        let roster = self.collection.roster.borrow();
        let machine = roster.residence(resident.id);
        let health = resident.health.get();
        let sign = |read: fn(crustacean_shard_teams::vitals::Health) -> Answer| {
            health.map_or(Answer::No, read)
        };
        let failed = health.map_or(Answer::Yes, |health| health.failed);
        let misconfigured = sign(|health| health.misconfigured);
        StandingSketch {
            server: resident.id,
            has_machine: Answer::from(machine.is_some()),
            has_healthy_machine: Answer::from(
                machine.is_some_and(|machine| roster.is_machine_healthy(machine)),
            ),
            machine_teams: machine
                .map_or(-1, |machine| roster.machine_teams_on(machine).len() as i64),
            is_known: Answer::from(health.is_some()),
            is_unhealthy: health.map_or(Answer::Yes, |health| health.is_unhealthy()),
            is_wiggling: sign(|health| health.wiggling),
            is_failed: failed,
            is_undesired: sign(|health| health.undesired),
            is_misconfigured: misconfigured,
            is_initialized: Answer::from(health.is_some()),
            bars_recruits: Answer::from((failed, misconfigured) == (Answer::No, Answer::No)),
        }
    }

    fn locality(&self, place: usize) -> String {
        let store = self.resident(place).store();
        crustacean_native_database::listing::server_locality(&store.interface)
    }

    fn team(&self, place: usize) -> TeamSketch {
        let squad = self.squad(place);
        let figures = self.figures(&squad);
        let crew: Crew = figures.iter().collect();
        let team = Team::assembled(&squad.moved_ids(), self.collection.ground());
        let counted = InFlight::Counted(1.0);
        let residents = self.collection.residents.borrow();
        let members: Vec<&Rc<Resident>> = squad
            .servers
            .iter()
            .filter_map(|id| residents.get(id))
            .collect();
        TeamSketch {
            is_healthy: squad.is_healthy(),
            size: squad.servers.len(),
            data_in_flight: crew.data_in_flight(),
            load: crew.load(counted, &self.collection.settings.space, self.host()),
            read_load: crew.read_load(counted),
            cpu: crew.average_cpu(),
            read_in_flight: crew.read_in_flight(),
            available: crew.least_space(counted),
            available_ratio: crew.least_ratio(counted),
            is_optimal: Answer::from(members.iter().all(|member| member.is_optimal())),
            is_misconfigured: Answer::from(squad.condition.configuration() == Configuration::Wrong),
            priority: squad.condition.priority(),
            is_paused: Answer::No,
            shards: self.collection.ownership.borrow().shard_count(&team),
        }
    }

    fn team_name(&self, place: usize) -> String {
        self.squad(place).label()
    }

    fn team_members(&self, place: usize) -> String {
        listed(&self.squad(place).servers)
    }

    fn machine(&self, place: usize) -> MachineSketch {
        let machine = self.located(place);
        let roster = self.collection.roster.borrow();
        let residents = roster.residents(&machine);
        let is_healthy = |id: &ServerId| {
            let known = self.collection.residents.borrow();
            let known = known.get(id);
            known.is_some_and(|known| known.standing() == Standing::Healthy)
        };
        MachineSketch {
            is_found: Answer::Yes,
            servers: residents.len(),
            has_healthy_server: Answer::from(residents.iter().any(is_healthy)),
            teams: roster.machine_teams_on(&machine).len(),
        }
    }

    fn machine_name(&self, place: usize) -> String {
        self.located(place).to_string()
    }

    fn machine_servers(&self, place: usize) -> String {
        let machine = self.located(place);
        listed(self.collection.roster.borrow().residents(&machine))
    }

    fn machine_team(&self, place: usize) -> usize {
        let key = Key::from(self.scene.borrow().machine_teams[place]);
        self.collection.roster.borrow().lodgers(key).len()
    }

    fn machine_team_members(&self, place: usize) -> String {
        let key = Key::from(self.scene.borrow().machine_teams[place]);
        self.collection.roster.borrow().machines_in(key)
    }
}
