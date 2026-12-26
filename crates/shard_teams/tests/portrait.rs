mod bench;

use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bench::Bench;
use crustacean_runtime::{event::Value, fault::Fault, host::Operation};
use crustacean_shard_teams::{
    portrait::{
        Canvas, MachineSketch, Pose, ServerSketch, Sitter, StandingSketch, TeamSketch,
        print_portraits,
    },
    roster::ServerId,
    tracker::Answer,
};
use futures::{FutureExt, executor::block_on, future::ready};

const SERVER: ServerId = ServerId { high: 1, low: 2 };

#[derive(Clone)]
struct Studio {
    bench: Bench,
    asked: Rc<Cell<u32>>,
    interval: f64,
    is_known: Answer,
    is_measured: Answer,
    machines: Rc<RefCell<Vec<MachineSketch>>>,
}

impl Studio {
    fn asked(times: u32, interval: f64, is_known: Answer) -> Self {
        Self {
            bench: Bench::seeded(1),
            asked: Rc::new(Cell::new(times)),
            interval,
            is_known,
            is_measured: is_known,
            machines: Rc::default(),
        }
    }

    fn printed(self) -> Self {
        assert_eq!(
            block_on(print_portraits(self.clone())),
            Err(Fault::CANCELLED)
        );
        self
    }

    fn details(&self, kind: &str, name: &str) -> Vec<Value> {
        let events = self.bench.events.borrow();
        events
            .iter()
            .filter(|event| event.kind.to_bytes() == kind.as_bytes())
            .flat_map(|event| &event.details)
            .filter(|detail| detail.name.to_bytes() == name.as_bytes())
            .map(|detail| detail.value.clone())
            .collect()
    }
}

impl Sitter for Studio {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
    fn primary(&self) -> Answer {
        Answer::Yes
    }
    fn pose(&self) -> Pose {
        Pose {
            interval: self.interval,
            yield_every: 2,
            desired_per_server: 5,
            most_per_server: 25,
        }
    }
    fn asked(&self) -> Operation<()> {
        let left = self.asked.get();
        self.asked.set(left.saturating_sub(1));
        let answer = match left {
            0 => Err(Fault::CANCELLED),
            _ => Ok(()),
        };
        ready(answer).boxed_local()
    }
    fn capture(&self) -> Canvas {
        Canvas {
            team_size: 3,
            servers: 1,
            teams: 1,
            machines: self.machines.borrow().len(),
            machine_teams: 1,
        }
    }
    fn server(&self, _place: usize) -> ServerSketch {
        ServerSketch {
            server: SERVER,
            teams: 1,
            is_desired: Answer::Yes,
            data_in_flight: 0,
            read_in_flight: 0,
            is_paused: Answer::No,
            is_measured: self.is_measured,
            available: 7,
            capacity: 9,
            load: 3,
            has_statistics: self.is_measured,
            cpu: 1.5,
        }
    }
    fn server_machine(&self, _place: usize) -> String {
        "machine".to_owned()
    }
    fn standing(&self, _place: usize) -> StandingSketch {
        StandingSketch {
            server: SERVER,
            has_machine: Answer::Yes,
            has_healthy_machine: Answer::Yes,
            machine_teams: 1,
            is_known: self.is_known,
            is_unhealthy: Answer::No,
            is_wiggling: Answer::No,
            is_failed: Answer::No,
            is_undesired: Answer::No,
            is_misconfigured: Answer::No,
            is_initialized: Answer::Yes,
            bars_recruits: Answer::No,
        }
    }
    fn locality(&self, _place: usize) -> String {
        assert_eq!(self.is_known, Answer::Yes);
        "home".to_owned()
    }
    fn team(&self, _place: usize) -> TeamSketch {
        TeamSketch {
            is_healthy: Answer::Yes,
            size: 3,
            data_in_flight: 0,
            load: 1,
            read_load: 0.5,
            cpu: 2.0,
            read_in_flight: 0,
            available: 5,
            available_ratio: 0.5,
            is_optimal: Answer::Yes,
            is_misconfigured: Answer::No,
            priority: 140,
            is_paused: Answer::No,
            shards: 4,
        }
    }
    fn team_name(&self, _place: usize) -> String {
        "team".to_owned()
    }
    fn team_members(&self, _place: usize) -> String {
        "members".to_owned()
    }
    fn machine(&self, place: usize) -> MachineSketch {
        self.machines.borrow()[place]
    }
    fn machine_name(&self, _place: usize) -> String {
        "machine".to_owned()
    }
    fn machine_servers(&self, _place: usize) -> String {
        "servers".to_owned()
    }
    fn machine_team(&self, _place: usize) -> usize {
        2
    }
    fn machine_team_members(&self, _place: usize) -> String {
        "machines".to_owned()
    }
}

#[test]
fn a_request_within_the_interval_is_ignored() {
    let early = Studio::asked(3, 60.0, Answer::Yes).printed();
    assert!(early.bench.events.borrow().is_empty());
    let twice = Studio::asked(2, 0.0, Answer::Yes).printed();
    assert_eq!(
        twice.details("DDPrintSnapshotTeamsInfo", "Primary").len(),
        2
    );
}

#[test]
fn unmeasured_servers_show_placeholders() {
    let values = |answer| {
        let studio = Studio::asked(1, 0.0, answer).printed();
        [
            studio.details("ServerInfo", "LoadBytes"),
            studio.details("ServerInfo", "CpuUsage"),
            studio.details("ServerStatus", "Healthy"),
            studio.details("ServerInfo", "ServerID"),
        ]
    };
    let name = vec![Value::from("00000000000000010000000000000002".to_owned())];
    let known = [
        vec![Value::from(3i64)],
        vec![Value::from(1.5)],
        vec![Value::from(1i64)],
        name.clone(),
    ];
    assert_eq!(values(Answer::Yes), known);
    let unknown = [
        vec![Value::from(-1i64)],
        vec![Value::from(100.0)],
        vec![],
        name,
    ];
    assert_eq!(values(Answer::No), unknown);
}

#[test]
fn a_machine_without_a_known_healthy_server_keeps_the_last_verdict() {
    let machine = |servers, has_healthy_server| MachineSketch {
        is_found: Answer::Yes,
        servers,
        has_healthy_server,
        teams: 1,
    };
    let studio = Studio::asked(1, 0.0, Answer::Yes);
    studio.machines.replace(vec![
        machine(2, Answer::No),
        machine(1, Answer::Yes),
        machine(1, Answer::No),
        machine(0, Answer::No),
    ]);
    let verdicts = studio.printed().details("MachineInfo", "Healthy");
    assert_eq!(verdicts, [0i64, 1, 1, 0].map(Value::from));
}
