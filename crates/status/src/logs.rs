use bytes::Bytes;
use crustacean_runtime::{codec::Coded, coded, fault::Fault};

use crate::json::{Array, Object};

const NOTHING_LOST: i32 = 0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reach {
    Reachable,
    Unreachable,
}

impl Coded for Reach {
    fn write(&self, output: &mut Vec<u8>) {
        (*self == Self::Reachable).write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        bool::read(input).map(|reachable| match reachable {
            true => Self::Reachable,
            false => Self::Unreachable,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Seat {
    pub address: Bytes,
    pub reach: Reach,
}

coded!(Seat { address, reach });

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Log {
    pub id: u64,
    pub seat: Option<Seat>,
}

coded!(Log { id, seat });

enum Health {
    Healthy,
    Failed,
}

impl Log {
    fn health(&self) -> Health {
        match self.seat {
            Some(Seat {
                reach: Reach::Reachable,
                ..
            }) => Health::Healthy,
            _ => Health::Failed,
        }
    }

    fn describe(&self) -> Object {
        Object::default()
            .with("id", format!("{:016x}", self.id))
            .with("healthy", matches!(self.health(), Health::Healthy))
            .with_some("address", self.seat.as_ref().map(|seat| &seat.address))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Main,
    Satellite,
    Remote,
}

impl Coded for Role {
    fn write(&self, output: &mut Vec<u8>) {
        (*self as i32).write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        match i32::read(input)? {
            0 => Ok(Self::Main),
            1 => Ok(Self::Satellite),
            2 => Ok(Self::Remote),
            _ => Err(Fault::violated("the role of a log set is known")),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogSet {
    pub logs: Vec<Log>,
    pub role: Role,
    pub copies: i32,
    pub anti_quorum: i32,
}

coded!(LogSet {
    logs,
    role,
    copies,
    anti_quorum
});

#[derive(Clone, Copy)]
struct Quorum {
    copies: i32,
    anti_quorum: i32,
    tolerance: i32,
}

impl LogSet {
    fn failed(&self) -> i32 {
        self.logs
            .iter()
            .filter(|log| matches!(log.health(), Health::Failed))
            .count() as i32
    }

    fn quorum(&self) -> Quorum {
        let tolerance = self.copies - 1 - self.failed();
        Quorum {
            copies: self.copies,
            anti_quorum: self.anti_quorum,
            tolerance: match self.role {
                Role::Remote => tolerance,
                Role::Main | Role::Satellite => tolerance - self.anti_quorum,
            },
        }
    }

    fn losses(&self) -> Option<i32> {
        match self.role {
            Role::Main => Some(self.quorum().tolerance),
            Role::Satellite => Some(self.quorum().tolerance + 1),
            Role::Remote => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Span {
    Current { begin: Option<i64> },
    Past { begin: i64, end: i64 },
}

impl Coded for Span {
    fn write(&self, output: &mut Vec<u8>) {
        match self {
            Self::Current { begin } => {
                true.write(output);
                begin.write(output);
            }
            Self::Past { begin, end } => {
                false.write(output);
                begin.write(output);
                end.write(output);
            }
        }
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        match bool::read(input)? {
            true => Ok(Self::Current {
                begin: Option::read(input)?,
            }),
            false => Ok(Self::Past {
                begin: i64::read(input)?,
                end: i64::read(input)?,
            }),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Generation {
    pub epoch: u64,
    pub span: Span,
    pub sets: Vec<LogSet>,
}

coded!(Generation { epoch, span, sets });

impl Generation {
    fn staffed(&self) -> impl Iterator<Item = &LogSet> {
        self.sets.iter().filter(|set| !set.logs.is_empty())
    }

    fn tolerance(&self) -> i32 {
        let local = || self.staffed().filter(|set| set.role != Role::Remote);
        let safe = local().filter(|set| set.quorum().tolerance >= 0).count();
        let least = local().filter_map(LogSet::losses).min();
        least.unwrap_or(NOTHING_LOST)
            + match safe {
                2.. => 1,
                _ => 0,
            }
    }

    fn quorum_of(&self, role: Role) -> Option<Quorum> {
        self.staffed()
            .filter(|set| set.role == role)
            .last()
            .map(LogSet::quorum)
    }

    fn describe(&self) -> Object {
        let satellite = self.quorum_of(Role::Satellite);
        let main = self.quorum_of(Role::Main);
        let remote = self.quorum_of(Role::Remote);
        let logs: Array = self
            .staffed()
            .flat_map(|set| &set.logs)
            .map(Log::describe)
            .collect();
        let object = Object::default()
            .with("log_interfaces", logs)
            .with("possibly_losing_data", self.tolerance() < 0)
            .with_some(
                "satellite_log_replication_factor",
                satellite.map(|quorum| quorum.copies),
            )
            .with_some(
                "satellite_log_write_anti_quorum",
                satellite.map(|quorum| quorum.anti_quorum),
            )
            .with_some(
                "satellite_log_fault_tolerance",
                satellite.map(|quorum| quorum.tolerance),
            )
            .with_some("log_replication_factor", main.map(|quorum| quorum.copies))
            .with_some(
                "log_write_anti_quorum",
                main.map(|quorum| quorum.anti_quorum),
            )
            .with_some("log_fault_tolerance", main.map(|quorum| quorum.tolerance))
            .with_some(
                "remote_log_replication_factor",
                remote.map(|quorum| quorum.copies),
            )
            .with_some(
                "remote_log_fault_tolerance",
                remote.map(|quorum| quorum.tolerance),
            )
            .with("epoch", self.epoch);
        match self.span {
            Span::Current { begin } => object
                .with("current", true)
                .with_some("begin_version", begin),
            Span::Past { begin, end } => object
                .with("current", false)
                .with("begin_version", begin)
                .with("end_version", end),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Logs {
    pub document: Array,
    pub tolerance: Option<i32>,
}

impl Logs {
    pub fn of(generations: &[Generation]) -> Self {
        Self {
            document: generations.iter().map(Generation::describe).collect(),
            tolerance: generations.iter().map(Generation::tolerance).min(),
        }
    }
}
