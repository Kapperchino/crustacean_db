use std::{ffi::c_void, rc::Rc};

use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_log_system::{
    catching_up::{Laggards, track_recovery},
    contact::{Correspondent, answered},
    delivery::{
        Audience, Connection, LocalSet, Parcel, Push, Speed, Tally, Tolerance, measure,
        sample_connection,
    },
    history::Uid,
    liveness::{Assembly, Majority, confirm},
    popped::popped_transaction_state,
    rejoining::{Joiner, Reunion, welcome_back},
    vigilance::{Duty, Garrison, Muster, Post, Presence, Watched, report_loss, track_failures},
};
use crustacean_runtime::{
    event::Event,
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Delivery, RawCompletion, RawOperation, Text, finished, started},
    host::FlowHost,
    log_system::placement::Located,
    memory::{Collector, Items, amount, collected, flagged},
};

type RawLock = c_void;
type RawLocked = c_void;
type RawPopped = c_void;
type RawAssembly = c_void;
type RawReunion = c_void;
type RawLaggards = c_void;
type RawRound = c_void;
type RawTracked = c_void;
type RawSystem = c_void;
type RawSurvey = c_void;
type RawPush = c_void;
type RawPushed = c_void;

#[repr(C)]
struct RawState {
    id: Uid,
    present: i32,
}

#[repr(C)]
struct RawPost {
    backup: i32,
    present: i32,
}

#[repr(C)]
struct RawTally {
    slow: i32,
    fast: i32,
}

#[repr(C)]
pub struct RawTolerance {
    longest_latency: f64,
    pause_between_resets: f64,
    sampling: f64,
    slow_replies: f64,
    slow_ratio: f64,
}

#[repr(C)]
pub struct RawPlace {
    generation: usize,
    popped: *mut RawPopped,
}

unsafe extern "C-unwind" {
    fn crustacean_logwatch_lock_close(lock: *mut RawLock);
    fn crustacean_logwatch_lock_state(lock: *mut RawLock) -> RawState;
    fn crustacean_logwatch_lock_ask(lock: *mut RawLock) -> *mut RawOperation;
    fn crustacean_logwatch_lock_change(lock: *mut RawLock) -> *mut RawOperation;
    fn crustacean_logwatch_lock_end(result: *const RawLocked) -> i64;
    fn crustacean_logwatch_lock_record(lock: *mut RawLock, result: *const RawLocked);
    fn crustacean_logwatch_lock_drop(result: *mut RawLocked);
    fn crustacean_logwatch_popped_close(popped: *mut RawPopped);
    fn crustacean_logwatch_popped_ask(popped: *mut RawPopped) -> *mut RawOperation;
    fn crustacean_logwatch_popped_change(popped: *mut RawPopped) -> *mut RawOperation;
    fn crustacean_logwatch_assembly_close(assembly: *mut RawAssembly);
    fn crustacean_logwatch_assembly_size(assembly: *mut RawAssembly) -> usize;
    fn crustacean_logwatch_assembly_call(
        assembly: *mut RawAssembly,
        member: usize,
    ) -> *mut RawOperation;
    fn crustacean_logwatch_assembly_placement(assembly: *mut RawAssembly) -> *mut c_void;
    fn crustacean_logwatch_reunion_close(reunion: *mut RawReunion);
    fn crustacean_logwatch_reunion_members(reunion: *mut RawReunion, collector: Collector<Uid>);
    fn crustacean_logwatch_reunion_arrival(reunion: *mut RawReunion) -> *mut RawOperation;
    fn crustacean_logwatch_reunion_joiner(reunion: *mut RawReunion) -> Uid;
    fn crustacean_logwatch_reunion_address(reunion: *mut RawReunion) -> *mut c_void;
    fn crustacean_logwatch_reunion_welcome(reunion: *mut RawReunion, place: usize);
    fn crustacean_logwatch_reunion_turn_away(reunion: *mut RawReunion);
    fn crustacean_logwatch_laggards_close(laggards: *mut RawLaggards);
    fn crustacean_logwatch_laggards_ids(laggards: *mut RawLaggards, collector: Collector<Uid>);
    fn crustacean_logwatch_laggards_recovered(laggards: *mut RawLaggards) -> i64;
    fn crustacean_logwatch_round_open(recovered: i64) -> *mut RawRound;
    fn crustacean_logwatch_round_close(round: *mut RawRound);
    fn crustacean_logwatch_laggards_ask(
        laggards: *mut RawLaggards,
        round: *const RawRound,
        server: usize,
    ) -> *mut RawOperation;
    fn crustacean_logwatch_laggards_publish(laggards: *mut RawLaggards, recovered: i64);
    fn crustacean_logwatch_tracked_close(tracked: *mut RawTracked);
    fn crustacean_logwatch_tracked_present(tracked: *mut RawTracked) -> i32;
    fn crustacean_logwatch_tracked_track(tracked: *mut RawTracked) -> *mut RawOperation;
    fn crustacean_logwatch_tracked_give_up(tracked: *mut RawTracked);
    fn crustacean_logwatch_tracked_change(tracked: *mut RawTracked) -> *mut RawOperation;
    fn crustacean_logwatch_survey_open(
        system: *const RawSystem,
        collector: Collector<RawPost>,
    ) -> *mut RawSurvey;
    fn crustacean_logwatch_survey_close(survey: *mut RawSurvey);
    fn crustacean_logwatch_survey_loss(survey: *mut RawSurvey, place: usize) -> *mut RawOperation;
    fn crustacean_logwatch_survey_occupation(
        survey: *mut RawSurvey,
        place: usize,
    ) -> *mut RawOperation;
    fn crustacean_logwatch_remote_recovery(system: *const RawSystem) -> *mut RawOperation;
    fn crustacean_logwatch_recovery_written(system: *const RawSystem) -> *mut RawOperation;
    fn crustacean_logwatch_backup_change(system: *const RawSystem) -> *mut RawOperation;
    fn crustacean_logwatch_push_close(push: *mut RawPush);
    fn crustacean_logwatch_push_acknowledgement(push: *mut RawPush) -> *mut RawOperation;
    fn crustacean_logwatch_push_last_reset(push: *mut RawPush) -> f64;
    fn crustacean_logwatch_push_sample_connection(push: *mut RawPush);
    fn crustacean_logwatch_push_count(push: *mut RawPush, slow: i32);
    fn crustacean_logwatch_push_clear(push: *mut RawPush);
    fn crustacean_logwatch_push_tally(push: *mut RawPush) -> RawTally;
    fn crustacean_logwatch_push_peer(push: *mut RawPush) -> *mut c_void;
    fn crustacean_logwatch_push_reset(push: *mut RawPush);
    fn crustacean_logwatch_push_sample(push: *mut RawPush, seconds: f64);
    fn crustacean_logwatch_pushed_close(pushed: *mut RawPushed);
    fn crustacean_logwatch_pushed_written(pushed: *mut RawPushed) -> *mut RawOperation;
    fn crustacean_logwatch_pushed_earliest(pushed: *mut RawPushed) -> i64;
}

struct FlowLocked(*mut RawLocked);

impl Drop for FlowLocked {
    fn drop(&mut self) {
        unsafe { crustacean_logwatch_lock_drop(self.0) };
    }
}

impl Delivery for FlowLocked {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        std::mem::ManuallyDrop::new(self).0 as u64
    }
}

struct FlowLock(*mut RawLock);

impl Drop for FlowLock {
    fn drop(&mut self) {
        unsafe { crustacean_logwatch_lock_close(self.0) };
    }
}

impl Correspondent for FlowLock {
    type Reply = FlowLocked;

    fn ask(&self) -> Operation<FlowLocked> {
        started(unsafe { crustacean_logwatch_lock_ask(self.0) })
            .map_ok(|locked| FlowLocked(locked as *mut RawLocked))
            .boxed_local()
    }

    fn change(&self) -> Operation<()> {
        finished(unsafe { crustacean_logwatch_lock_change(self.0) })
    }
}

async fn lock(host: FlowHost, log: FlowLock) -> Result<FlowLocked, Fault> {
    let state = unsafe { crustacean_logwatch_lock_state(log.0) };
    host.report(
        Event::info(c"TLogLockStarted")
            .detail(c"TLog", state.id.abbreviated())
            .detail(c"InfPresent", i64::from(state.present)),
    );
    let locked = answered(&log).await?;
    let state = unsafe { crustacean_logwatch_lock_state(log.0) };
    host.report(
        Event::info(c"TLogLocked")
            .detail(c"TLog", state.id.abbreviated())
            .detail(c"End", unsafe { crustacean_logwatch_lock_end(locked.0) }),
    );
    unsafe { crustacean_logwatch_lock_record(log.0, locked.0) };
    Ok(locked)
}

#[exported]
pub extern "C-unwind" fn crustacean_logwatch_lock(
    lock_of: *mut RawLock,
    id: Uid,
    completion: RawCompletion,
) -> u64 {
    completion.run(lock(FlowHost { id: id.0 }, FlowLock(lock_of)))
}

struct FlowPopped(*mut RawPopped);

impl Drop for FlowPopped {
    fn drop(&mut self) {
        unsafe { crustacean_logwatch_popped_close(self.0) };
    }
}

impl Correspondent for FlowPopped {
    type Reply = Version;

    fn ask(&self) -> Operation<Version> {
        started(unsafe { crustacean_logwatch_popped_ask(self.0) })
            .map_ok(|version| Version(version as i64))
            .boxed_local()
    }

    fn change(&self) -> Operation<()> {
        finished(unsafe { crustacean_logwatch_popped_change(self.0) })
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_logwatch_popped(
    places: Items<RawPlace>,
    longest_wait: f64,
    id: Uid,
    completion: RawCompletion,
) -> u64 {
    let places = unsafe { places.as_slice() };
    let generations = places
        .chunk_by(|one, next| one.generation == next.generation)
        .map(|servers| {
            let servers = servers.iter().map(|server| FlowPopped(server.popped));
            servers
                .map(|server| Eventual::launch(async move { answered(&server).await }))
                .collect()
        })
        .collect();
    completion.run(async move {
        let host = FlowHost { id: id.0 };
        popped_transaction_state(&host, generations, longest_wait)
            .await
            .map(|version| version.0)
    })
}

struct FlowAssembly(*mut RawAssembly);

impl Drop for FlowAssembly {
    fn drop(&mut self) {
        unsafe { crustacean_logwatch_assembly_close(self.0) };
    }
}

impl Assembly for FlowAssembly {
    fn calls(&self) -> Vec<Option<Operation<()>>> {
        (0..unsafe { crustacean_logwatch_assembly_size(self.0) })
            .map(|member| {
                let call = unsafe { crustacean_logwatch_assembly_call(self.0, member) };
                (!call.is_null()).then(|| finished(call))
            })
            .collect()
    }

    fn suffices(&self, present: &[usize]) -> bool {
        let placement = unsafe { crustacean_logwatch_assembly_placement(self.0) };
        unsafe { &mut *placement.cast::<Located>() }.is_enough(present)
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_logwatch_confirm(
    assembly: *mut RawAssembly,
    replication: i32,
    anti_quorum: i32,
    completion: RawCompletion,
) -> u64 {
    let majority = Majority {
        replication: amount(replication),
        anti_quorum: amount(anti_quorum),
    };
    completion.run(confirm(FlowAssembly(assembly), majority))
}

struct FlowReunion {
    host: FlowHost,
    raw: Rc<Lobby>,
}

struct Lobby(*mut RawReunion);

impl Drop for Lobby {
    fn drop(&mut self) {
        unsafe { crustacean_logwatch_reunion_close(self.0) };
    }
}

impl Reunion for FlowReunion {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn members(&self) -> Vec<Uid> {
        collected(|ids| unsafe { crustacean_logwatch_reunion_members(self.raw.0, ids) })
    }

    fn joiner(&self) -> Operation<Joiner> {
        let raw = self.raw.0;
        finished(unsafe { crustacean_logwatch_reunion_arrival(raw) })
            .map_ok(move |()| {
                let address = unsafe { crustacean_logwatch_reunion_address(raw) };
                Joiner {
                    id: unsafe { crustacean_logwatch_reunion_joiner(raw) },
                    address: String::from_utf8_lossy(&Text::received(address).to_vec())
                        .into_owned(),
                }
            })
            .boxed_local()
    }

    fn welcome(&self, place: usize) {
        unsafe { crustacean_logwatch_reunion_welcome(self.raw.0, place) };
    }

    fn turn_away(&self) {
        unsafe { crustacean_logwatch_reunion_turn_away(self.raw.0) };
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_logwatch_reunite(
    reunion: *mut RawReunion,
    patience: f64,
    id: Uid,
    completion: RawCompletion,
) -> u64 {
    let reunion = FlowReunion {
        host: FlowHost { id: id.0 },
        raw: Rc::new(Lobby(reunion)),
    };
    completion.run(welcome_back(reunion, patience))
}

struct FlowRound(*mut RawRound);

impl Drop for FlowRound {
    fn drop(&mut self) {
        unsafe { crustacean_logwatch_round_close(self.0) };
    }
}

struct FlowLaggards(*mut RawLaggards);

impl Drop for FlowLaggards {
    fn drop(&mut self) {
        unsafe { crustacean_logwatch_laggards_close(self.0) };
    }
}

impl Laggards for FlowLaggards {
    type Host = FlowHost;
    type Round = FlowRound;

    fn host(&self) -> &FlowHost {
        const { &FlowHost { id: [0; 2] } }
    }

    fn servers(&self) -> Vec<Uid> {
        collected(|ids| unsafe { crustacean_logwatch_laggards_ids(self.0, ids) })
    }

    fn recovered(&self) -> Version {
        Version(unsafe { crustacean_logwatch_laggards_recovered(self.0) })
    }

    fn open_round(&self, recovered: Version) -> FlowRound {
        FlowRound(unsafe { crustacean_logwatch_round_open(recovered.0) })
    }

    fn ask(&self, round: &FlowRound, server: usize) -> Operation<Version> {
        started(unsafe { crustacean_logwatch_laggards_ask(self.0, round.0, server) })
            .map_ok(|version| Version(version as i64))
            .boxed_local()
    }

    fn publish(&self, recovered: Version) {
        unsafe { crustacean_logwatch_laggards_publish(self.0, recovered.0) };
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_logwatch_track_recovery(
    laggards: *mut RawLaggards,
    completion: RawCompletion,
) -> u64 {
    completion.run(track_recovery(FlowLaggards(laggards)))
}

struct FlowTracked(*mut RawTracked);

impl Drop for FlowTracked {
    fn drop(&mut self) {
        unsafe { crustacean_logwatch_tracked_close(self.0) };
    }
}

fn presence(present: i32) -> Presence {
    flagged(present, Presence::Present, Presence::Absent)
}

impl Watched for FlowTracked {
    fn presence(&self) -> Presence {
        presence(unsafe { crustacean_logwatch_tracked_present(self.0) })
    }

    fn track(&self) -> Operation<()> {
        finished(unsafe { crustacean_logwatch_tracked_track(self.0) })
    }

    fn give_up(&self) {
        unsafe { crustacean_logwatch_tracked_give_up(self.0) };
    }

    fn change(&self) -> Operation<()> {
        finished(unsafe { crustacean_logwatch_tracked_change(self.0) })
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_logwatch_track_failure(
    tracked: *mut RawTracked,
    completion: RawCompletion,
) -> u64 {
    completion.run(track_failures(FlowTracked(tracked)))
}

impl From<RawPost> for Post {
    fn from(raw: RawPost) -> Self {
        Self {
            duty: flagged(raw.backup, Duty::Backup, Duty::Log),
            presence: presence(raw.present),
        }
    }
}

struct FlowMuster {
    posts: Vec<Post>,
    survey: *mut RawSurvey,
}

impl Drop for FlowMuster {
    fn drop(&mut self) {
        unsafe { crustacean_logwatch_survey_close(self.survey) };
    }
}

impl Muster for FlowMuster {
    fn posts(&self) -> &[Post] {
        &self.posts
    }

    fn loss(&self, post: usize) -> Operation<()> {
        finished(unsafe { crustacean_logwatch_survey_loss(self.survey, post) })
    }

    fn occupation(&self, post: usize) -> Operation<()> {
        finished(unsafe { crustacean_logwatch_survey_occupation(self.survey, post) })
    }
}

struct FlowGarrison(*const RawSystem);

impl Garrison for FlowGarrison {
    type Muster = FlowMuster;

    fn muster(&self) -> FlowMuster {
        let mut survey = std::ptr::null_mut();
        let posts = collected(|posts| {
            survey = unsafe { crustacean_logwatch_survey_open(self.0, posts) };
        });
        FlowMuster { posts, survey }
    }

    fn reorganisation(&self) -> Vec<Operation<()>> {
        let changes = unsafe {
            [
                crustacean_logwatch_remote_recovery(self.0),
                crustacean_logwatch_recovery_written(self.0),
                crustacean_logwatch_backup_change(self.0),
            ]
        };
        let changes = changes.into_iter().filter(|change| !change.is_null());
        changes.map(finished).collect()
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_logwatch_report_loss(
    system: *const RawSystem,
    completion: RawCompletion,
) -> u64 {
    completion.run(report_loss(FlowGarrison(system)))
}

impl From<RawTolerance> for Tolerance {
    fn from(raw: RawTolerance) -> Self {
        Self {
            longest_latency: raw.longest_latency,
            pause_between_resets: raw.pause_between_resets,
            sampling: raw.sampling,
            slow_replies: raw.slow_replies,
            slow_ratio: raw.slow_ratio,
        }
    }
}

struct FlowPush(*mut RawPush);

impl Drop for FlowPush {
    fn drop(&mut self) {
        unsafe { crustacean_logwatch_push_close(self.0) };
    }
}

impl Connection for FlowPush {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        const { &FlowHost { id: [0; 2] } }
    }

    fn last_reset(&self) -> f64 {
        unsafe { crustacean_logwatch_push_last_reset(self.0) }
    }

    fn begin_sampling_when_idle(&self) {
        unsafe { crustacean_logwatch_push_sample_connection(self.0) };
    }

    fn count(&self, speed: Speed) {
        unsafe { crustacean_logwatch_push_count(self.0, i32::from(speed == Speed::Slow)) };
    }

    fn clear(&self) {
        unsafe { crustacean_logwatch_push_clear(self.0) };
    }

    fn tally(&self) -> Tally {
        let RawTally { slow, fast } = unsafe { crustacean_logwatch_push_tally(self.0) };
        Tally { slow, fast }
    }

    fn peer(&self) -> String {
        let peer = Text::received(unsafe { crustacean_logwatch_push_peer(self.0) });
        String::from_utf8_lossy(&peer.to_vec()).into_owned()
    }

    fn reset(&self) {
        unsafe { crustacean_logwatch_push_reset(self.0) };
    }
}

impl Push for FlowPush {
    fn acknowledgement(&self) -> Operation<Version> {
        started(unsafe { crustacean_logwatch_push_acknowledgement(self.0) })
            .map_ok(|version| Version(version as i64))
            .boxed_local()
    }

    fn sample(&self, seconds: f64) {
        unsafe { crustacean_logwatch_push_sample(self.0, seconds) };
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_logwatch_measure(
    push: *mut RawPush,
    tolerance: RawTolerance,
    completion: RawCompletion,
) -> u64 {
    let measured = measure(FlowPush(push), tolerance.into());
    completion.run(measured.map_ok(|version| version.0))
}

#[exported]
pub extern "C-unwind" fn crustacean_logwatch_sample(
    push: *mut RawPush,
    tolerance: RawTolerance,
    completion: RawCompletion,
) -> u64 {
    completion.run(sample_connection(FlowPush(push), tolerance.into()))
}

struct FlowPushed(*mut RawPushed);

impl Drop for FlowPushed {
    fn drop(&mut self) {
        unsafe { crustacean_logwatch_pushed_close(self.0) };
    }
}

async fn conclude(pushed: FlowPushed) -> Result<i64, Fault> {
    finished(unsafe { crustacean_logwatch_pushed_written(pushed.0) }).await?;
    Ok(unsafe { crustacean_logwatch_pushed_earliest(pushed.0) })
}

#[exported]
pub extern "C-unwind" fn crustacean_logwatch_conclude(
    pushed: *mut RawPushed,
    completion: RawCompletion,
) -> u64 {
    completion.run(conclude(FlowPushed(pushed)))
}

#[repr(C)]
pub struct RawVersionAt {
    place: u16,
    version: i64,
}

type Visit = extern "C-unwind" fn(*mut c_void, i32, i64, Items<u16>);

#[exported]
pub unsafe extern "C-unwind" fn crustacean_logwatch_parcels(
    sets: Items<usize>,
    previous: i64,
    chosen: *const Items<RawVersionAt>,
    context: *mut c_void,
    visit: Visit,
) {
    let sets = unsafe { sets.as_slice() }.iter();
    let sets: Vec<LocalSet> = sets.map(|servers| LocalSet { servers: *servers }).collect();
    let audience = match unsafe { chosen.as_ref() } {
        None => Audience::Everyone(Version(previous)),
        Some(chosen) => {
            let chosen = unsafe { chosen.as_slice() }.iter();
            Audience::Chosen(chosen.map(|at| (at.place, Version(at.version))).collect())
        }
    };
    audience.parcels(&sets).into_iter().for_each(|parcel| {
        let (sent, parcel) = parcel.map_or_else(
            || {
                (
                    0,
                    Parcel {
                        previous: Version(0),
                        places: Vec::new(),
                    },
                )
            },
            |parcel| (1, parcel),
        );
        visit(
            context,
            sent,
            parcel.previous.0,
            Items::from(parcel.places.as_slice()),
        );
    });
}
