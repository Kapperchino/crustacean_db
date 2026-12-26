use crustacean_exported::exported;
use crustacean_management::automatic::{
    Class, Duty, Extent, Facts, Origin, Placement, Plan, Process, Suggestion, Wish, suggest,
};

use crate::memory::{Collector, Items};

#[repr(C)]
pub struct RawProcess {
    machine: Items<u8>,
    duty: Duty,
    origin: Origin,
}

impl RawProcess {
    unsafe fn process(&self) -> Process {
        Process {
            machine: unsafe { self.machine.to_bytes() },
            class: Class {
                duty: self.duty,
                origin: self.origin,
            },
        }
    }
}

#[derive(Clone, Copy)]
#[repr(C)]
struct RawWish {
    is_fixed: i32,
    count: i32,
}

impl From<RawWish> for Wish {
    fn from(raw: RawWish) -> Self {
        match raw.is_fixed {
            0 => Self::Automatic(raw.count),
            _ => Self::Fixed(raw.count),
        }
    }
}

#[repr(C)]
pub struct RawFacts {
    replication: Items<u8>,
    machines: i32,
    datacenters: i32,
    processes: Items<RawProcess>,
    resolvers: RawWish,
    commit_proxies: RawWish,
    grv_proxies: RawWish,
    logs: RawWish,
}

impl RawFacts {
    unsafe fn facts(&self) -> Facts {
        let processes = unsafe { self.processes.as_slice() }.iter();
        Facts {
            replication: unsafe { self.replication.to_bytes() },
            machines: self.machines,
            datacenters: self.datacenters as usize,
            processes: processes
                .map(|process| unsafe { process.process() })
                .collect(),
            resolvers: self.resolvers.into(),
            commit_proxies: self.commit_proxies.into(),
            grv_proxies: self.grv_proxies.into(),
            logs: self.logs.into(),
        }
    }
}

#[repr(C)]
pub struct RawSuggestion {
    cluster: Extent,
    before: Extent,
    after: Extent,
    resolvers: Plan,
    commit_proxies: Plan,
    grv_proxies: Plan,
    logs: Plan,
}

impl From<&Suggestion> for RawSuggestion {
    fn from(suggestion: &Suggestion) -> Self {
        Self {
            cluster: suggestion.cluster,
            before: suggestion.before,
            after: suggestion.after,
            resolvers: suggestion.resolvers,
            commit_proxies: suggestion.commit_proxies,
            grv_proxies: suggestion.grv_proxies,
            logs: suggestion.logs,
        }
    }
}

#[repr(i32)]
enum PlacementKind {
    Released,
    Transaction,
}

#[repr(C)]
pub struct RawPlacement {
    kind: PlacementKind,
    index: i32,
}

impl From<Placement> for RawPlacement {
    fn from(placement: Placement) -> Self {
        let (kind, index) = match placement {
            Placement::Released(index) => (PlacementKind::Released, index),
            Placement::Transaction(index) => (PlacementKind::Transaction, index),
        };
        Self {
            kind,
            index: index as i32,
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_suggest(
    facts: &RawFacts,
    found: *mut RawSuggestion,
    replication: Collector<Items<u8>>,
    placements: Collector<RawPlacement>,
) -> i32 {
    let suggestion = suggest(&unsafe { facts.facts() });
    suggestion.iter().for_each(|suggestion| {
        unsafe { found.write(suggestion.into()) };
        replication.extend([Items::from(&suggestion.replication[..])]);
        placements.extend(
            suggestion
                .placements
                .iter()
                .copied()
                .map(RawPlacement::from),
        );
    });
    i32::from(suggestion.is_some())
}
