use std::{ffi::c_void, rc::Rc};

use bytes::Bytes;
use crustacean_coordination::{
    campaign::{Acquaintance, Ambition, Campaign, CampaignSettings},
    codec::Coded,
    coordinators::Coordinators,
    generation::Generation,
    identity::Identity,
    leader::{Leader, Rank},
    movable::MovableState,
    register::{Register, Snapshot},
    state::{Lag, Slowness, StateSettings},
};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation, question::Question};
use futures::{FutureExt, TryFutureExt};

use crate::{
    coordination::{NOBODY, fresh_identity, normalized},
    flow::{Outcome, RawCompletion, RawOperation, Text, finished},
    host::FlowHost,
    identity::RawIdentity,
    memory::Items,
    message::asked,
    queue::shared,
    request::{RawRequest, questioned},
};

type State = MovableState<FlowCoordinators>;

#[repr(C)]
pub struct RawCoordinators {
    opaque: [u8; 0],
}

#[repr(C)]
pub struct RawAmbition {
    opaque: [u8; 0],
}

#[repr(C)]
struct RawRank {
    fitness: u8,
    excluded: u8,
    region: u8,
}

unsafe extern "C-unwind" {
    fn crustacean_coordinators_drop(coordinators: *mut RawCoordinators);
    fn crustacean_coordinators_count(coordinators: *mut RawCoordinators) -> usize;
    fn crustacean_coordinators_read(
        coordinators: *mut RawCoordinators,
        coordinator: usize,
        generation: Items<u8>,
        request: *mut *mut RawRequest,
    ) -> *mut RawOperation;
    fn crustacean_coordinators_write(
        coordinators: *mut RawCoordinators,
        coordinator: usize,
        generation: Items<u8>,
        value: Items<u8>,
        request: *mut *mut RawRequest,
    ) -> *mut RawOperation;
    fn crustacean_coordinators_stand(
        coordinators: *mut RawCoordinators,
        coordinator: usize,
        candidate: Items<u8>,
        known: RawIdentity,
        previous: RawIdentity,
    ) -> *mut RawOperation;
    fn crustacean_coordinators_pulse(
        coordinators: *mut RawCoordinators,
        coordinator: usize,
        leader: Items<u8>,
        previous: RawIdentity,
    ) -> *mut RawOperation;
    fn crustacean_coordinators_forward(
        coordinators: *mut RawCoordinators,
        coordinator: usize,
        connection: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_coordinators_address(
        coordinators: *mut RawCoordinators,
        coordinator: usize,
    ) -> *mut c_void;
    fn crustacean_coordinators_lock_configuration(
        coordinators: *mut RawCoordinators,
    ) -> *mut RawOperation;
    fn crustacean_coordinators_connection(coordinators: *mut RawCoordinators) -> *mut c_void;
    fn crustacean_coordinators_elsewhere(connection: Items<u8>) -> Outcome;

    fn crustacean_ambition_drop(ambition: *mut RawAmbition);
    fn crustacean_ambition_rank(ambition: *mut RawAmbition) -> RawRank;
    fn crustacean_ambition_next_rank(ambition: *mut RawAmbition) -> *mut RawOperation;
    fn crustacean_ambition_announce(ambition: *mut RawAmbition, leader: Items<u8>);
    fn crustacean_ambition_record_name(ambition: *mut RawAmbition) -> *mut c_void;
    fn crustacean_ambition_note_connected(ambition: *mut RawAmbition);
    fn crustacean_ambition_adopt(
        ambition: *mut RawAmbition,
        connection: Items<u8>,
    ) -> *mut RawOperation;
}

struct Handle(*mut RawCoordinators);

impl Drop for Handle {
    fn drop(&mut self) {
        unsafe { crustacean_coordinators_drop(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowCoordinators(Rc<Handle>);

impl FlowCoordinators {
    pub fn received(coordinators: *mut RawCoordinators) -> Self {
        Self(Rc::new(Handle(coordinators)))
    }
}

impl Coordinators for FlowCoordinators {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &NOBODY
    }

    fn fresh_identity(&self) -> Identity {
        fresh_identity()
    }

    fn count(&self) -> usize {
        unsafe { crustacean_coordinators_count(self.0.0) }
    }

    fn read(&self, coordinator: usize, generation: Generation) -> Question<Register> {
        let generation = generation.encoded();
        let generation = Items::from(generation.as_slice());
        questioned(|request| {
            asked(unsafe {
                crustacean_coordinators_read(self.0.0, coordinator, generation, request)
            })
            .map_ok(|Snapshot(register)| register)
            .boxed_local()
        })
    }

    fn write(
        &self,
        coordinator: usize,
        generation: Generation,
        value: &Bytes,
    ) -> Question<Generation> {
        let generation = generation.encoded();
        let generation = Items::from(generation.as_slice());
        let value = Items::from(value.as_ref());
        questioned(|request| {
            asked(unsafe {
                crustacean_coordinators_write(self.0.0, coordinator, generation, value, request)
            })
        })
    }

    fn stand(
        &self,
        coordinator: usize,
        candidate: &Leader,
        known: Identity,
        previous: Identity,
    ) -> Operation<Option<Leader>> {
        let candidate = candidate.encoded();
        asked(unsafe {
            crustacean_coordinators_stand(
                self.0.0,
                coordinator,
                Items::from(candidate.as_slice()),
                known.into(),
                previous.into(),
            )
        })
    }

    fn pulse(&self, coordinator: usize, leader: &Leader, previous: Identity) -> Operation<bool> {
        let leader = leader.encoded();
        let leader = Items::from(leader.as_slice());
        asked(unsafe {
            crustacean_coordinators_pulse(self.0.0, coordinator, leader, previous.into())
        })
    }

    fn forward(&self, coordinator: usize, connection: &Bytes) -> Operation<()> {
        let connection = Items::from(connection.as_ref());
        finished(unsafe { crustacean_coordinators_forward(self.0.0, coordinator, connection) })
    }

    fn address(&self, coordinator: usize) -> Bytes {
        Text::received(unsafe { crustacean_coordinators_address(self.0.0, coordinator) })
            .to_vec()
            .into()
    }

    fn lock_configuration(&self) -> Operation<()> {
        finished(unsafe { crustacean_coordinators_lock_configuration(self.0.0) })
    }

    fn connection(&self) -> Bytes {
        Text::received(unsafe { crustacean_coordinators_connection(self.0.0) })
            .to_vec()
            .into()
    }

    fn elsewhere(&self, connection: &Bytes) -> Result<Self, Fault> {
        let connection = Items::from(connection.as_ref());
        unsafe { crustacean_coordinators_elsewhere(connection) }
            .result()
            .map(|handle| Self::received(handle as *mut RawCoordinators))
    }

    fn normalized(&self, connection: &Bytes) -> Result<Bytes, Fault> {
        normalized(connection)
    }
}

struct FlowAmbition(*mut RawAmbition);

impl Drop for FlowAmbition {
    fn drop(&mut self) {
        unsafe { crustacean_ambition_drop(self.0) };
    }
}

impl Ambition for FlowAmbition {
    fn rank(&self) -> Rank {
        let rank = unsafe { crustacean_ambition_rank(self.0) };
        Rank::new(rank.fitness, rank.excluded, rank.region)
    }

    fn next_rank(&self) -> Operation<()> {
        finished(unsafe { crustacean_ambition_next_rank(self.0) })
    }

    fn announce(&self, leader: &Bytes) {
        unsafe { crustacean_ambition_announce(self.0, Items::from(leader.as_ref())) };
    }

    fn record_name(&self) -> Bytes {
        Text::received(unsafe { crustacean_ambition_record_name(self.0) })
            .to_vec()
            .into()
    }

    fn note_connected(&self) {
        unsafe { crustacean_ambition_note_connected(self.0) };
    }

    fn adopt(&self, connection: &Bytes) -> Operation<()> {
        finished(unsafe { crustacean_ambition_adopt(self.0, Items::from(connection.as_ref())) })
    }
}

#[repr(C)]
pub struct RawLag {
    longest: f64,
    constant: i32,
}

impl From<RawLag> for Lag {
    fn from(raw: RawLag) -> Self {
        Self {
            longest: raw.longest,
            slowness: match raw.constant {
                0 => Slowness::Occasional,
                _ => Slowness::Constant,
            },
        }
    }
}

#[repr(C)]
pub struct RawCampaignSettings {
    lag: RawLag,
    remote_wait: f64,
    unfit_wait: f64,
    polling: f64,
    heartbeat: f64,
    connected: i32,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_campaign_run(
    coordinators: *mut RawCoordinators,
    ambition: *mut RawAmbition,
    information: Items<u8>,
    raw: RawCampaignSettings,
    completion: RawCompletion,
) -> u64 {
    let settings = CampaignSettings {
        lag: raw.lag.into(),
        remote_wait: raw.remote_wait,
        unfit_wait: raw.unfit_wait,
        polling: raw.polling,
        heartbeat: raw.heartbeat,
    };
    let acquaintance = match raw.connected {
        0 => Acquaintance::Never,
        _ => Acquaintance::Connected,
    };
    let campaign = Campaign::new(
        FlowCoordinators::received(coordinators),
        FlowAmbition(ambition),
        settings,
        acquaintance,
    );
    completion.run(campaign.run(unsafe { information.to_bytes() }))
}

#[exported]
pub extern "C-unwind" fn crustacean_state_open(
    coordinators: *mut RawCoordinators,
    lag: RawLag,
    conflict_interval: f64,
) -> *const State {
    let settings = StateSettings {
        lag: lag.into(),
        conflict_interval,
    };
    Rc::into_raw(MovableState::new(
        FlowCoordinators::received(coordinators),
        settings,
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_state_close(state: *const State) {
    unsafe { Rc::from_raw(state) }.state().close();
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_state_read(
    state: *const State,
    completion: RawCompletion,
) -> u64 {
    completion.run(unsafe { shared(state) }.read())
}

#[exported]
pub extern "C-unwind" fn crustacean_state_conflict(
    state: &State,
    completion: RawCompletion,
) -> u64 {
    completion.run(state.state().clone().conflict())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_state_replace(
    state: &State,
    value: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    completion.run(state.replace(unsafe { value.to_bytes() }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_state_relocate(
    state: *const State,
    connection: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let connection = unsafe { connection.to_bytes() };
    completion.run(unsafe { shared(state) }.relocate(connection))
}
