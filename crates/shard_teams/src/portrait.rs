use std::ffi::CStr;

use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

use crate::{roster::ServerId, tracker::Answer};

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Pose {
    pub interval: f64,
    pub yield_every: i32,
    pub desired_per_server: i32,
    pub most_per_server: i32,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Canvas {
    pub team_size: i32,
    pub servers: usize,
    pub teams: usize,
    pub machines: usize,
    pub machine_teams: usize,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ServerSketch {
    pub server: ServerId,
    pub teams: usize,
    pub is_desired: Answer,
    pub data_in_flight: i64,
    pub read_in_flight: i64,
    pub is_paused: Answer,
    pub is_measured: Answer,
    pub available: i64,
    pub capacity: i64,
    pub load: i64,
    pub has_statistics: Answer,
    pub cpu: f64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StandingSketch {
    pub server: ServerId,
    pub has_machine: Answer,
    pub has_healthy_machine: Answer,
    pub machine_teams: i64,
    pub is_known: Answer,
    pub is_unhealthy: Answer,
    pub is_wiggling: Answer,
    pub is_failed: Answer,
    pub is_undesired: Answer,
    pub is_misconfigured: Answer,
    pub is_initialized: Answer,
    pub bars_recruits: Answer,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TeamSketch {
    pub is_healthy: Answer,
    pub size: usize,
    pub data_in_flight: i64,
    pub load: i64,
    pub read_load: f64,
    pub cpu: f64,
    pub read_in_flight: i64,
    pub available: i64,
    pub available_ratio: f64,
    pub is_optimal: Answer,
    pub is_misconfigured: Answer,
    pub priority: i32,
    pub is_paused: Answer,
    pub shards: usize,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MachineSketch {
    pub is_found: Answer,
    pub servers: usize,
    pub has_healthy_server: Answer,
    pub teams: usize,
}

pub trait Sitter: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn primary(&self) -> Answer;
    fn pose(&self) -> Pose;
    fn asked(&self) -> Operation<()>;
    fn capture(&self) -> Canvas;
    fn server(&self, place: usize) -> ServerSketch;
    fn server_machine(&self, place: usize) -> String;
    fn standing(&self, place: usize) -> StandingSketch;
    fn locality(&self, place: usize) -> String;
    fn team(&self, place: usize) -> TeamSketch;
    fn team_name(&self, place: usize) -> String;
    fn team_members(&self, place: usize) -> String;
    fn machine(&self, place: usize) -> MachineSketch;
    fn machine_name(&self, place: usize) -> String;
    fn machine_servers(&self, place: usize) -> String;
    fn machine_team(&self, place: usize) -> usize;
    fn machine_team_members(&self, place: usize) -> String;
}

struct Painter<S> {
    sitter: S,
    printed: i32,
    machine_health: Answer,
}

fn measured(is_measured: Answer, figure: i64) -> i64 {
    match is_measured {
        Answer::Yes => figure,
        Answer::No => -1,
    }
}

fn opposite(answer: Answer) -> i64 {
    match answer {
        Answer::Yes => 0,
        Answer::No => 1,
    }
}

impl<S: Sitter> Painter<S> {
    fn print(&self, event: Event) {
        self.sitter.host().report(event);
    }

    fn sign(&self, event: Event) -> Event {
        event.detail(c"Primary", self.sitter.primary() as i64)
    }

    fn head(&self, kind: &'static CStr, size: usize) {
        self.print(self.sign(Event::info(kind).detail(c"Size", size)));
    }

    async fn print_row(&mut self, event: Event) -> Result<(), Fault> {
        self.print(event);
        self.printed += 1;
        let turn = match self.printed % self.sitter.pose().yield_every {
            0 => self.sitter.host().give_way(Priority::DEFAULT_YIELD),
            _ => None,
        };
        match turn {
            Some(turn) => turn.await,
            None => Ok(()),
        }
    }

    fn server(&self, place: usize) -> Event {
        let sketch = self.sitter.server(place);
        let figure = |figure| measured(sketch.is_measured, figure);
        let event = Event::info(c"ServerInfo")
            .detail(c"ServerInfoIndex", place)
            .detail(c"ServerID", sketch.server.to_string())
            .detail(c"ServerTeamOwned", sketch.teams)
            .detail(c"MachineID", self.sitter.server_machine(place));
        self.sign(event)
            .detail(c"IsInDesiredDC", sketch.is_desired as i64)
            .detail(c"DataInFlightToServer", sketch.data_in_flight)
            .detail(c"ReadInFlightToServer", sketch.read_in_flight)
            .detail(c"IsWigglePausedServer", sketch.is_paused as i64)
            .detail(c"SpaceBytesAvailable", figure(sketch.available))
            .detail(c"SpaceBytesCapacity", figure(sketch.capacity))
            .detail(c"LoadBytes", figure(sketch.load))
            .detail(
                c"CpuUsage",
                match sketch.has_statistics {
                    Answer::Yes => sketch.cpu,
                    Answer::No => 100.0,
                },
            )
    }

    fn standing(&self, place: usize) -> Event {
        let sketch = self.sitter.standing(place);
        let event = Event::info(c"ServerStatus")
            .detail(c"ServerUID", sketch.server.short())
            .detail(c"MachineIsValid", sketch.has_machine as i64)
            .detail(c"IsMachineHealthy", sketch.has_healthy_machine as i64)
            .detail(c"MachineTeamSize", sketch.machine_teams);
        let event = self.sign(event);
        match sketch.is_known {
            Answer::No => event,
            Answer::Yes => event
                .detail(c"Healthy", opposite(sketch.is_unhealthy))
                .detail(c"IsWiggling", sketch.is_wiggling as i64)
                .detail(c"IsFailed", sketch.is_failed as i64)
                .detail(c"IsUndesired", sketch.is_undesired as i64)
                .detail(c"IsWrongConfiguration", sketch.is_misconfigured as i64)
                .detail(c"Initialized", sketch.is_initialized as i64)
                .detail(c"ExcludeOnRecruit", sketch.bars_recruits as i64)
                .detail(c"IsUnhealthy", sketch.is_unhealthy as i64)
                .detail(c"Locality", self.sitter.locality(place)),
        }
    }

    fn team(&self, place: usize) -> Event {
        let sketch = self.sitter.team(place);
        let event = Event::info(c"ServerTeamInfo")
            .detail(c"TeamIndex", place)
            .detail(c"Healthy", sketch.is_healthy as i64)
            .detail(c"TeamSize", sketch.size)
            .detail(c"MemberIDs", self.sitter.team_members(place));
        self.sign(event)
            .detail(c"TeamID", self.sitter.team_name(place))
            .detail(c"InflightDataToTeam", sketch.data_in_flight)
            .detail(c"LoadBytes", sketch.load)
            .detail(c"ReadLoad", sketch.read_load)
            .detail(c"AverageCPU", sketch.cpu)
            .detail(c"ReadInFlightToTeam", sketch.read_in_flight)
            .detail(c"MinAvailableSpace", sketch.available)
            .detail(c"MinAvailableSpaceRatio", sketch.available_ratio)
            .detail(c"IsOptimal", sketch.is_optimal as i64)
            .detail(c"IsWrongConfiguration", sketch.is_misconfigured as i64)
            .detail(c"IsHealthy", sketch.is_healthy as i64)
            .detail(c"Priority", i64::from(sketch.priority))
            .detail(c"HasWigglePausedServer", sketch.is_paused as i64)
            .detail(c"Shards", sketch.shards)
    }

    fn machine(&mut self, place: usize) -> Event {
        let sketch = self.sitter.machine(place);
        self.machine_health = match (sketch.has_healthy_server, sketch.is_found, sketch.servers) {
            (Answer::Yes, _, _) => Answer::Yes,
            (Answer::No, Answer::No, _) | (Answer::No, Answer::Yes, 0) => Answer::No,
            (Answer::No, Answer::Yes, _) => self.machine_health,
        };
        self.sign(
            Event::info(c"MachineInfo")
                .detail(c"MachineInfoIndex", place)
                .detail(c"Healthy", self.machine_health as i64)
                .detail(c"MachineIDFound", sketch.is_found as i64)
                .detail(c"ZeroServersOnMachine", i64::from(sketch.servers == 0))
                .detail(
                    c"ZeroHealthyServersOnMachine",
                    opposite(sketch.has_healthy_server),
                )
                .detail(c"MachineID", self.sitter.machine_name(place))
                .detail(c"MachineTeamOwned", sketch.teams)
                .detail(c"ServerNumOnMachine", sketch.servers)
                .detail(c"ServersID", self.sitter.machine_servers(place)),
        )
    }

    fn machine_team(&self, place: usize) -> Event {
        self.sign(
            Event::info(c"MachineTeamInfo")
                .detail(c"TeamIndex", place)
                .detail(c"MachineIDs", self.sitter.machine_team_members(place))
                .detail(c"ServerTeams", self.sitter.machine_team(place)),
        )
    }

    fn open(&self) -> Canvas {
        let canvas = self.sitter.capture();
        let pose = self.sitter.pose();
        let speed = Event::info(c"DDPrintSnapshotTeamsInfo").detail(c"SnapshotSpeed", 0.0);
        self.print(self.sign(speed));
        self.print(
            self.sign(
                Event::info(c"DDConfig")
                    .detail(c"StorageTeamSize", i64::from(canvas.team_size))
                    .detail(c"DesiredTeamsPerServer", i64::from(pose.desired_per_server))
                    .detail(c"MaxTeamsPerServer", i64::from(pose.most_per_server)),
            ),
        );
        canvas
    }

    async fn paint(&mut self) -> Result<(), Fault> {
        self.printed = 0;
        let canvas = self.open();
        self.head(c"ServerInfo", canvas.servers);
        for place in 0..canvas.servers {
            self.print_row(self.server(place)).await?;
        }
        for place in 0..canvas.servers {
            self.print_row(self.standing(place)).await?;
        }
        self.head(c"ServerTeamInfo", canvas.teams);
        for place in 0..canvas.teams {
            self.print_row(self.team(place)).await?;
        }
        self.head(c"MachineInfo", canvas.machines);
        self.machine_health = Answer::No;
        for place in 0..canvas.machines {
            let row = self.machine(place);
            self.print_row(row).await?;
        }
        self.head(c"MachineTeamInfo", canvas.machine_teams);
        for place in 0..canvas.machine_teams {
            self.print_row(self.machine_team(place)).await?;
        }
        Ok(())
    }
}

pub async fn print_portraits(sitter: impl Sitter) -> Result<(), Fault> {
    let mut painter = Painter {
        sitter,
        printed: 0,
        machine_health: Answer::No,
    };
    let mut last = 0.0;
    loop {
        painter.sitter.asked().await?;
        let now = painter.sitter.host().now();
        if now - last >= painter.sitter.pose().interval {
            last = now;
            painter.paint().await?;
        }
    }
}
