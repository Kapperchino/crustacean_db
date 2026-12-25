use crustacean_core::{tag::Locality, version::Version};
use crustacean_log_system::history::{Generation, History, LogFormat, LogSet, Reach, Status, Uid};

use crate::{log_system::placement::Located, memory::Items};

pub const UNKNOWN: i64 = -1;

pub fn known(version: i64) -> Option<Version> {
    Some(version)
        .filter(|version| *version != UNKNOWN)
        .map(Version)
}

pub fn reach(local: i32) -> Reach {
    match local {
        0 => Reach::Remote,
        _ => Reach::Local,
    }
}

#[repr(C)]
pub struct RawLogSet {
    placement: *const Located,
    start: i64,
    servers: Items<Uid>,
    routers: Items<Uid>,
    backups: Items<Uid>,
    format: u32,
    local: i32,
    locality: i8,
}

impl RawLogSet {
    pub unsafe fn view(&self) -> LogSet<'_> {
        LogSet {
            locality: Locality(self.locality),
            reach: reach(self.local),
            start: Version(self.start),
            format: LogFormat(self.format),
            placement: unsafe { self.placement.as_ref() }.map(|located| &located.placement),
            servers: unsafe { self.servers.as_slice() },
            routers: unsafe { self.routers.as_slice() },
            backups: unsafe { self.backups.as_slice() },
        }
    }
}

#[repr(C)]
pub struct RawGeneration {
    sets: Items<RawLogSet>,
    end: i64,
    router_tags: i32,
    transaction_state_tags: i32,
}

impl RawGeneration {
    pub unsafe fn view(&self) -> Generation<'_> {
        let sets = unsafe { self.sets.as_slice() }.iter();
        Generation {
            sets: sets.map(|set| unsafe { set.view() }).collect(),
            end: Version(self.end),
            router_tags: self.router_tags as usize,
            transaction_state_tags: self.transaction_state_tags as usize,
        }
    }
}

#[repr(C)]
pub struct RawHistory {
    current: RawGeneration,
    old: Items<RawGeneration>,
    recover_at: i64,
    recovered_at: i64,
    stopped: i32,
}

impl RawHistory {
    pub unsafe fn view(&self) -> History<'_> {
        let (current, old) = unsafe { (self.current.view(), self.old.as_slice()) };
        History {
            sets: current.sets,
            transaction_state_tags: current.transaction_state_tags,
            old: old.iter().map(|old| unsafe { old.view() }).collect(),
            status: match self.stopped {
                0 => Status::Running,
                _ => Status::Stopped,
            },
            recover_at: known(self.recover_at),
            recovered_at: known(self.recovered_at),
        }
    }
}
