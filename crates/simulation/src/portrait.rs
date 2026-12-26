use std::ffi::c_void;

use crustacean_exported::exported;
use crustacean_runtime::host::Operation;
use crustacean_shard_teams::{
    portrait::{
        Canvas, MachineSketch, Pose, ServerSketch, Sitter, StandingSketch, TeamSketch,
        print_portraits,
    },
    tracker::Answer,
};

use crate::{
    flow::{RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::{Collector, Items, written},
};

type Context = *mut c_void;

#[repr(C)]
pub struct RawSitter {
    context: Context,
    distributor: [u64; 2],
    primary: Answer,
    pose: Pose,
    release: extern "C-unwind" fn(Context),
    asked: extern "C-unwind" fn(Context) -> *mut RawOperation,
    capture: extern "C-unwind" fn(Context) -> Canvas,
    server: extern "C-unwind" fn(Context, usize) -> ServerSketch,
    server_machine: extern "C-unwind" fn(Context, usize, Collector<Items<u8>>),
    standing: extern "C-unwind" fn(Context, usize) -> StandingSketch,
    locality: extern "C-unwind" fn(Context, usize, Collector<Items<u8>>),
    team: extern "C-unwind" fn(Context, usize) -> TeamSketch,
    team_name: extern "C-unwind" fn(Context, usize, Collector<Items<u8>>),
    team_members: extern "C-unwind" fn(Context, usize, Collector<Items<u8>>),
    machine: extern "C-unwind" fn(Context, usize) -> MachineSketch,
    machine_name: extern "C-unwind" fn(Context, usize, Collector<Items<u8>>),
    machine_servers: extern "C-unwind" fn(Context, usize, Collector<Items<u8>>),
    machine_team: extern "C-unwind" fn(Context, usize) -> usize,
    machine_team_members: extern "C-unwind" fn(Context, usize, Collector<Items<u8>>),
}

impl Drop for RawSitter {
    fn drop(&mut self) {
        (self.release)(self.context);
    }
}

struct FlowSitter {
    host: FlowHost,
    raw: RawSitter,
}

impl From<RawSitter> for FlowSitter {
    fn from(raw: RawSitter) -> Self {
        Self {
            host: FlowHost {
                id: raw.distributor,
            },
            raw,
        }
    }
}

impl Sitter for FlowSitter {
    type Host = FlowHost;

    fn primary(&self) -> Answer {
        self.raw.primary
    }

    fn pose(&self) -> Pose {
        self.raw.pose
    }

    fn server_machine(&self, place: usize) -> String {
        written(|text| (self.raw.server_machine)(self.raw.context, place, text))
    }

    fn locality(&self, place: usize) -> String {
        written(|text| (self.raw.locality)(self.raw.context, place, text))
    }

    fn team_name(&self, place: usize) -> String {
        written(|text| (self.raw.team_name)(self.raw.context, place, text))
    }

    fn team_members(&self, place: usize) -> String {
        written(|text| (self.raw.team_members)(self.raw.context, place, text))
    }

    fn machine_name(&self, place: usize) -> String {
        written(|text| (self.raw.machine_name)(self.raw.context, place, text))
    }

    fn machine_servers(&self, place: usize) -> String {
        written(|text| (self.raw.machine_servers)(self.raw.context, place, text))
    }

    fn machine_team_members(&self, place: usize) -> String {
        written(|text| (self.raw.machine_team_members)(self.raw.context, place, text))
    }

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn asked(&self) -> Operation<()> {
        finished((self.raw.asked)(self.raw.context))
    }

    fn capture(&self) -> Canvas {
        (self.raw.capture)(self.raw.context)
    }

    fn server(&self, place: usize) -> ServerSketch {
        (self.raw.server)(self.raw.context, place)
    }

    fn standing(&self, place: usize) -> StandingSketch {
        (self.raw.standing)(self.raw.context, place)
    }

    fn team(&self, place: usize) -> TeamSketch {
        (self.raw.team)(self.raw.context, place)
    }

    fn machine(&self, place: usize) -> MachineSketch {
        (self.raw.machine)(self.raw.context, place)
    }

    fn machine_team(&self, place: usize) -> usize {
        (self.raw.machine_team)(self.raw.context, place)
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_portrait_print(
    raw: RawSitter,
    completion: RawCompletion,
) -> u64 {
    completion.run(print_portraits(FlowSitter::from(raw)))
}
