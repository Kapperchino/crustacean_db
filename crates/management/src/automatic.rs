use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;

use crate::staff;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Duty {
    Unset,
    Storage,
    Transaction,
    Log,
    CommitProxy,
    GrvProxy,
    Resolution,
    Stateless,
    Tester,
    Other,
}

impl Duty {
    fn holds_logs(self) -> bool {
        matches!(self, Self::Transaction | Self::Log)
    }

    fn is_transactional(self) -> bool {
        matches!(
            self,
            Self::Transaction
                | Self::Log
                | Self::CommitProxy
                | Self::GrvProxy
                | Self::Resolution
                | Self::Stateless
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Origin {
    CommandLine,
    Automatic,
    Database,
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Class {
    pub duty: Duty,
    pub origin: Origin,
}

impl From<staff::Class> for Class {
    fn from(class: staff::Class) -> Self {
        let duty = match class.name() {
            "unset" => Duty::Unset,
            "storage" => Duty::Storage,
            "transaction" => Duty::Transaction,
            "log" => Duty::Log,
            "commit_proxy" => Duty::CommitProxy,
            "grv_proxy" => Duty::GrvProxy,
            "resolution" => Duty::Resolution,
            "stateless" => Duty::Stateless,
            "test" => Duty::Tester,
            _ => Duty::Other,
        };
        let origin = match class.source {
            staff::Class::COMMAND_LINE => Origin::CommandLine,
            staff::Class::AUTOMATIC => Origin::Automatic,
            staff::Class::DATABASE => Origin::Database,
            _ => Origin::Unknown,
        };
        Self { duty, origin }
    }
}

impl Class {
    const FREE: Self = Self {
        duty: Duty::Unset,
        origin: Origin::CommandLine,
    };

    fn released(self) -> Self {
        match self.origin {
            Origin::Automatic => Self::FREE,
            Origin::CommandLine | Origin::Database | Origin::Unknown => self,
        }
    }

    fn holds_storage(self) -> bool {
        self.duty == Duty::Storage || (self.duty == Duty::Unset && self.origin == Origin::Database)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Process {
    pub machine: Bytes,
    pub class: Class,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wish {
    Fixed(i32),
    Automatic(i32),
}

impl Wish {
    fn plan(self, desired: i32) -> Plan {
        match self {
            Self::Fixed(count) => Plan {
                old: count,
                automatic: count,
                desired,
            },
            Self::Automatic(count) => Plan {
                old: count,
                automatic: desired,
                desired,
            },
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Plan {
    pub old: i32,
    pub automatic: i32,
    pub desired: i32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Facts {
    pub replication: Bytes,
    pub machines: i32,
    pub datacenters: usize,
    pub processes: Vec<Process>,
    pub resolvers: Wish,
    pub commit_proxies: Wish,
    pub grv_proxies: Wish,
    pub logs: Wish,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Placement {
    Released(usize),
    Transaction(usize),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Extent {
    pub processes: i32,
    pub machines: i32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Suggestion {
    pub replication: Bytes,
    pub placements: Vec<Placement>,
    pub cluster: Extent,
    pub before: Extent,
    pub after: Extent,
    pub resolvers: Plan,
    pub commit_proxies: Plan,
    pub grv_proxies: Plan,
    pub logs: Plan,
}

struct Replication {
    suggested: Bytes,
    logs: i32,
}

impl Replication {
    fn read(name: &Bytes) -> Option<Self> {
        let kept = |logs| {
            Some(Self {
                suggested: name.clone(),
                logs,
            })
        };
        match &name[..] {
            b"single" => Some(Self {
                suggested: Bytes::from_static(b"double"),
                logs: 2,
            }),
            b"double" | b"fast_recovery_double" => kept(2),
            b"triple" | b"fast_recovery_triple" => kept(3),
            b"three_datacenter"
            | b"three_datacenter_fallback"
            | b"three_data_hall"
            | b"three_data_hall_fallback" => kept(4),
            _ => None,
        }
    }
}

struct Machine<'a> {
    name: &'a Bytes,
    members: Vec<usize>,
}

struct Floor<'a> {
    classes: Vec<Class>,
    machines: Vec<Machine<'a>>,
}

impl<'a> Floor<'a> {
    fn new(processes: &'a [Process]) -> Self {
        let classes = processes
            .iter()
            .map(|process| process.class.released())
            .collect::<Vec<_>>();
        let mut rooms = BTreeMap::<&Bytes, Vec<usize>>::new();
        processes
            .iter()
            .enumerate()
            .filter(|(index, _)| classes[*index].duty != Duty::Tester)
            .for_each(|(index, process)| rooms.entry(&process.machine).or_default().push(index));
        let mut machines = rooms
            .into_iter()
            .map(|(name, members)| Machine { name, members })
            .collect::<Vec<_>>();
        machines.sort_by_key(|machine| machine.members.len());
        Self { classes, machines }
    }

    fn classes(&self) -> impl Iterator<Item = Class> {
        self.machines
            .iter()
            .flat_map(|machine| &machine.members)
            .map(|member| self.classes[*member])
    }

    fn count(&self, fits: impl Fn(Class) -> bool) -> i32 {
        self.classes().filter(|class| fits(*class)).count() as i32
    }

    fn on_duty(&self, duty: Duty) -> i32 {
        self.count(|class| class.duty == duty)
    }

    fn holding(&self, fits: impl Fn(Class) -> bool) -> BTreeSet<&'a Bytes> {
        self.machines
            .iter()
            .filter(|machine| {
                machine
                    .members
                    .iter()
                    .any(|member| fits(self.classes[*member]))
            })
            .map(|machine| machine.name)
            .collect()
    }

    fn free(&self, machine: &Machine) -> Vec<usize> {
        machine
            .members
            .iter()
            .copied()
            .filter(|member| self.classes[*member] == Class::FREE)
            .collect()
    }
}

struct Need {
    logs: i32,
    processes: i32,
}

struct Crew<'a> {
    machines: BTreeSet<&'a Bytes>,
    processes: i32,
    joined: Vec<usize>,
}

impl<'a> Crew<'a> {
    fn suffices(&self, need: &Need) -> bool {
        self.machines.len() as i64 >= i64::from(need.logs) && self.processes >= need.processes
    }

    fn joined_by(mut self, name: &'a Bytes, members: Vec<usize>) -> Self {
        if !members.is_empty() {
            self.machines.insert(name);
        }
        self.processes += members.len() as i32;
        self.joined.extend(members);
        self
    }

    fn completed(self, floor: &Floor<'a>, stored: &BTreeSet<&'a Bytes>, need: &Need) -> Self {
        let (partial, untouched): (Vec<_>, Vec<_>) = floor
            .machines
            .iter()
            .filter(|machine| !stored.contains(machine.name))
            .partition(|machine| self.machines.contains(machine.name));
        let crew = partial.into_iter().fold(self, |crew, machine| {
            crew.joined_by(machine.name, floor.free(machine))
        });
        untouched
            .into_iter()
            .fold(crew, |crew, machine| match crew.suffices(need) {
                true => crew,
                false => crew.joined_by(machine.name, floor.free(machine)),
            })
    }
}

const FEWEST_PROCESSES: i32 = 10;

pub fn suggest(facts: &Facts) -> Option<Suggestion> {
    let floor = Floor::new(&facts.processes);
    let processes = floor.count(|_| true);
    Replication::read(&facts.replication)
        .filter(|_| facts.datacenters <= 1 && processes >= FEWEST_PROCESSES)
        .and_then(|replication| arrange(facts, &floor, replication, processes))
}

fn arrange(
    facts: &Facts,
    floor: &Floor,
    replication: Replication,
    processes: i32,
) -> Option<Suggestion> {
    let resolvers = facts.resolvers.plan(1);
    let commit_proxies = facts.commit_proxies.plan((processes / 15).clamp(1, 12));
    let grv_proxies = facts.grv_proxies.plan((processes / 20).clamp(1, 4));
    let logs = facts.logs.plan(
        (processes / 20)
            .min(12)
            .max(replication.logs + 1)
            .min(floor.machines.len() as i32),
    );
    let least_logs = logs.automatic.max(replication.logs);
    let need = Need {
        logs: least_logs,
        processes: least_logs
            + resolvers.automatic
            + commit_proxies.automatic
            + grv_proxies.automatic,
    };
    let present = Crew {
        machines: floor.holding(|class| class.duty.holds_logs()),
        processes: floor.count(|class| class.duty.holds_logs())
            + floor
                .on_duty(Duty::CommitProxy)
                .min(commit_proxies.automatic)
            + floor.on_duty(Duty::GrvProxy).min(grv_proxies.automatic)
            + floor.on_duty(Duty::Resolution).min(resolvers.automatic)
            + floor.on_duty(Duty::Stateless),
        joined: Vec::new(),
    };
    let crew = present.completed(floor, &floor.holding(Class::holds_storage), &need);
    (crew.suffices(&need) && 3 * crew.processes <= processes).then(|| Suggestion {
        replication: replication.suggested,
        placements: placements(&facts.processes, &crew),
        cluster: Extent {
            processes,
            machines: facts.machines,
        },
        before: before(&facts.processes),
        after: Extent {
            processes: crew.processes,
            machines: crew.machines.len() as i32,
        },
        resolvers,
        commit_proxies,
        grv_proxies,
        logs,
    })
}

fn placements(processes: &[Process], crew: &Crew) -> Vec<Placement> {
    let released = processes
        .iter()
        .enumerate()
        .filter(|(_, process)| process.class.origin == Origin::Automatic)
        .map(|(index, _)| Placement::Released(index));
    let joined = crew.joined.iter().copied().map(Placement::Transaction);
    released.chain(joined).collect()
}

fn before(processes: &[Process]) -> Extent {
    let transactional = processes
        .iter()
        .filter(|process| process.class.duty.is_transactional());
    let machines = processes
        .iter()
        .filter(|process| process.class.duty.holds_logs())
        .map(|process| &process.machine)
        .collect::<BTreeSet<_>>();
    Extent {
        processes: transactional.count() as i32,
        machines: machines.len() as i32,
    }
}
