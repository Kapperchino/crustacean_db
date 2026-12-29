use std::ffi::c_void;

use crustacean_core::{tag::Locality, version::Version};
use crustacean_exported::exported;
use crustacean_log_system::{
    durability::Durable,
    ending::Recruiter,
    founding::{
        Assignment, BackupWorkers, Blueprint, Bridgehead, Cradle, Depot, Horizon, Locks, Order,
        Outpost, Regions, RemoteLogs, Satellites, Tempo, Workforce, found_epoch, found_remote,
        route_old_generations,
    },
    history::Uid,
};
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    log_system::durability::RawReply,
    memory::{Collector, Items, amount, collected, flagged},
};

type RawCradle = c_void;
type RawOutpost = c_void;
type RawDepot = c_void;

#[repr(C)]
struct RawOrder {
    logs: usize,
    desired_routers: i32,
    several_regions: i32,
    backup_workers: i32,
    satellites: i32,
}

#[repr(C)]
struct RawBlueprint {
    router_tags: usize,
    log_sets: usize,
    sharing: Items<i8>,
}

#[repr(C)]
struct RawHorizon {
    start: i64,
    epoch_end: i64,
    old_router_tags: i32,
    locality: i8,
}

#[repr(C)]
struct RawWorkforce {
    logs: usize,
    routers: usize,
}

#[repr(C)]
struct RawBridgehead {
    start: i64,
    local_start: i64,
    router_tags: i32,
}

struct Point(Version);

impl From<i64> for Point {
    fn from(version: i64) -> Self {
        Self(Version(version))
    }
}

unsafe extern "C-unwind" {
    fn crustacean_cradle_close(cradle: *mut RawCradle);
    fn crustacean_cradle_create(cradle: *mut RawCradle);
    fn crustacean_cradle_order(cradle: *mut RawCradle) -> RawOrder;
    fn crustacean_cradle_lay_out(cradle: *mut RawCradle, blueprint: RawBlueprint) -> Outcome;
    fn crustacean_cradle_stale_lock(cradle: *mut RawCradle) -> i64;
    fn crustacean_cradle_durable(cradle: *mut RawCradle, lock: usize) -> RawReply;
    fn crustacean_cradle_durable_change(cradle: *mut RawCradle, lock: usize) -> *mut RawOperation;
    fn crustacean_cradle_start_after(cradle: *mut RawCradle, lock: usize, known_committed: i64);
    fn crustacean_cradle_expect_stall(cradle: *mut RawCradle) -> *mut RawOperation;
    fn crustacean_cradle_horizon(cradle: *mut RawCradle) -> RawHorizon;
    fn crustacean_cradle_recruit_old_routers(cradle: *mut RawCradle);
    fn crustacean_cradle_note_unreachable_region(cradle: *mut RawCradle);
    fn crustacean_cradle_announce_change(cradle: *mut RawCradle);
    fn crustacean_cradle_recover_points(cradle: *mut RawCradle, points: Collector<i64>);
    fn crustacean_cradle_choose_primary_tags(cradle: *mut RawCradle) -> Outcome;
    fn crustacean_cradle_recruit_primary(cradle: *mut RawCradle, points: Items<Version>);
    fn crustacean_cradle_recruit_satellites(
        cradle: *mut RawCradle,
        points: Items<Version>,
    ) -> Outcome;
    fn crustacean_cradle_satellites(cradle: *mut RawCradle) -> *mut RawOperation;
    fn crustacean_cradle_seat_satellites(cradle: *mut RawCradle) -> Outcome;
    fn crustacean_cradle_primary(cradle: *mut RawCradle) -> *mut RawOperation;
    fn crustacean_cradle_seat_primary(cradle: *mut RawCradle) -> Outcome;
    fn crustacean_cradle_hurries() -> i32;
    fn crustacean_cradle_track_primary(cradle: *mut RawCradle);
    fn crustacean_cradle_found_remote(cradle: *mut RawCradle, points: Items<Version>) -> i32;
    fn crustacean_cradle_remote_recovery(cradle: *mut RawCradle) -> *mut RawOperation;
    fn crustacean_cradle_stay_alone(cradle: *mut RawCradle);
    fn crustacean_cradle_hand_over(cradle: *mut RawCradle) -> u64;
    fn crustacean_outpost_close(outpost: *mut RawOutpost);
    fn crustacean_outpost_workers(outpost: *mut RawOutpost) -> *mut RawOperation;
    fn crustacean_outpost_workforce(outpost: *mut RawOutpost) -> RawWorkforce;
    fn crustacean_outpost_lay_out(outpost: *mut RawOutpost);
    fn crustacean_outpost_lock(outpost: *mut RawOutpost) -> i64;
    fn crustacean_outpost_durable(outpost: *mut RawOutpost, lock: usize) -> RawReply;
    fn crustacean_outpost_durable_change(
        outpost: *mut RawOutpost,
        lock: usize,
    ) -> *mut RawOperation;
    fn crustacean_outpost_start_after(outpost: *mut RawOutpost, lock: usize, known_committed: i64);
    fn crustacean_outpost_recruit(outpost: *mut RawOutpost) -> Outcome;
    fn crustacean_outpost_bridgehead(outpost: *mut RawOutpost) -> RawBridgehead;
    fn crustacean_outpost_recruits(outpost: *mut RawOutpost) -> *mut RawOperation;
    fn crustacean_outpost_seat(outpost: *mut RawOutpost) -> Outcome;
    fn crustacean_depot_close(depot: *mut RawDepot);
    fn crustacean_depot_routes(depot: *mut RawDepot) -> i32;
    fn crustacean_depot_idle(depot: *mut RawDepot) -> Outcome;
    fn crustacean_depot_recruit(depot: *mut RawDepot);
    fn crustacean_depot_recruits(depot: *mut RawDepot) -> *mut RawOperation;
    fn crustacean_depot_seat(depot: *mut RawDepot);
    fn crustacean_depot_announce_change(depot: *mut RawDepot);
    fn crustacean_depot_loss(depot: *mut RawDepot) -> *mut RawOperation;
}

struct FlowCradle {
    host: FlowHost,
    raw: *mut RawCradle,
}

impl Drop for FlowCradle {
    fn drop(&mut self) {
        unsafe { crustacean_cradle_close(self.raw) };
    }
}

impl Locks for FlowCradle {
    fn durable(&self, lock: usize) -> Option<Durable> {
        unsafe { crustacean_cradle_durable(self.raw, lock) }.into()
    }

    fn durable_change(&self, lock: usize) -> Operation<()> {
        finished(unsafe { crustacean_cradle_durable_change(self.raw, lock) })
    }

    fn start_after(&self, lock: usize, known_committed: Version) {
        unsafe { crustacean_cradle_start_after(self.raw, lock, known_committed.0) };
    }
}

impl Cradle for FlowCradle {
    type Host = FlowHost;
    type Stall = Operation<()>;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn create(&self) {
        unsafe { crustacean_cradle_create(self.raw) };
    }

    fn order(&self) -> Order {
        let raw = unsafe { crustacean_cradle_order(self.raw) };
        Order {
            logs: raw.logs,
            desired_routers: amount(raw.desired_routers),
            regions: flagged(raw.several_regions, Regions::Several, Regions::One),
            backups: flagged(
                raw.backup_workers,
                BackupWorkers::Enabled,
                BackupWorkers::Disabled,
            ),
            satellites: flagged(raw.satellites, Satellites::Wanted, Satellites::None),
        }
    }

    fn lay_out(&self, blueprint: &Blueprint) -> Result<(), Fault> {
        let sharing: Vec<i8> = blueprint.sharing.iter().map(|shared| shared.0).collect();
        let raw = RawBlueprint {
            router_tags: blueprint.router_tags,
            log_sets: blueprint.log_sets,
            sharing: Items::from(sharing.as_slice()),
        };
        unsafe { crustacean_cradle_lay_out(self.raw, raw) }.finished()
    }

    fn stale_lock(&self) -> Option<usize> {
        usize::try_from(unsafe { crustacean_cradle_stale_lock(self.raw) }).ok()
    }

    fn expect_stall(&self) -> Operation<()> {
        finished(unsafe { crustacean_cradle_expect_stall(self.raw) })
    }

    fn horizon(&self) -> Horizon {
        let raw = unsafe { crustacean_cradle_horizon(self.raw) };
        Horizon {
            start: Version(raw.start),
            epoch_end: Version(raw.epoch_end),
            locality: Locality(raw.locality),
            old_router_tags: amount(raw.old_router_tags),
        }
    }

    fn recruit_old_routers(&self) {
        unsafe { crustacean_cradle_recruit_old_routers(self.raw) };
    }

    fn note_unreachable_region(&self) {
        unsafe { crustacean_cradle_note_unreachable_region(self.raw) };
    }

    fn announce_change(&self) {
        unsafe { crustacean_cradle_announce_change(self.raw) };
    }

    fn old_recover_points(&self) -> Vec<Version> {
        collected(|points| unsafe { crustacean_cradle_recover_points(self.raw, points) })
            .into_iter()
            .map(|Point(version)| version)
            .collect()
    }

    fn choose_primary_tags(&self) -> Result<(), Fault> {
        unsafe { crustacean_cradle_choose_primary_tags(self.raw) }.finished()
    }

    fn recruit_primary(&self, points: &[Version]) {
        unsafe { crustacean_cradle_recruit_primary(self.raw, points.into()) };
    }

    fn recruit_satellites(&self, points: &[Version]) -> Result<(), Fault> {
        unsafe { crustacean_cradle_recruit_satellites(self.raw, points.into()) }.finished()
    }

    fn satellites(&self) -> Operation<()> {
        finished(unsafe { crustacean_cradle_satellites(self.raw) })
    }

    fn seat_satellites(&self) -> Result<(), Fault> {
        unsafe { crustacean_cradle_seat_satellites(self.raw) }.finished()
    }

    fn primary(&self) -> Operation<()> {
        finished(unsafe { crustacean_cradle_primary(self.raw) })
    }

    fn seat_primary(&self) -> Result<(), Fault> {
        unsafe { crustacean_cradle_seat_primary(self.raw) }.finished()
    }

    fn tempo(&self) -> Tempo {
        flagged(
            unsafe { crustacean_cradle_hurries() },
            Tempo::Hurried,
            Tempo::Usual,
        )
    }

    fn track_primary(&self) {
        unsafe { crustacean_cradle_track_primary(self.raw) };
    }

    fn found_remote(&self, points: &[Version]) -> RemoteLogs {
        let copies = unsafe { crustacean_cradle_found_remote(self.raw, points.into()) };
        flagged(copies, RemoteLogs::CopyFirst, RemoteLogs::CopyLater)
    }

    fn remote_recovery(&self) -> Operation<()> {
        finished(unsafe { crustacean_cradle_remote_recovery(self.raw) })
    }

    fn stay_alone(&self) {
        unsafe { crustacean_cradle_stay_alone(self.raw) };
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_epoch_found(
    cradle: *mut RawCradle,
    id: Uid,
    completion: RawCompletion,
) -> u64 {
    let cradle = FlowCradle {
        host: FlowHost { id: id.0 },
        raw: cradle,
    };
    completion.run(async move {
        found_epoch(&cradle).await?;
        Ok(unsafe { crustacean_cradle_hand_over(cradle.raw) })
    })
}

struct FlowOutpost {
    host: FlowHost,
    raw: *mut RawOutpost,
}

impl Drop for FlowOutpost {
    fn drop(&mut self) {
        unsafe { crustacean_outpost_close(self.raw) };
    }
}

impl Locks for FlowOutpost {
    fn durable(&self, lock: usize) -> Option<Durable> {
        unsafe { crustacean_outpost_durable(self.raw, lock) }.into()
    }

    fn durable_change(&self, lock: usize) -> Operation<()> {
        finished(unsafe { crustacean_outpost_durable_change(self.raw, lock) })
    }

    fn start_after(&self, lock: usize, known_committed: Version) {
        unsafe { crustacean_outpost_start_after(self.raw, lock, known_committed.0) };
    }
}

impl Outpost for FlowOutpost {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn workers(&self) -> Operation<()> {
        finished(unsafe { crustacean_outpost_workers(self.raw) })
    }

    fn workforce(&self) -> Workforce {
        let RawWorkforce { logs, routers } = unsafe { crustacean_outpost_workforce(self.raw) };
        Workforce { logs, routers }
    }

    fn lay_out(&self) {
        unsafe { crustacean_outpost_lay_out(self.raw) };
    }

    fn lock(&self) -> Option<usize> {
        usize::try_from(unsafe { crustacean_outpost_lock(self.raw) }).ok()
    }

    fn recruit(&self) -> Result<(), Fault> {
        unsafe { crustacean_outpost_recruit(self.raw) }.finished()
    }

    fn bridgehead(&self) -> Bridgehead {
        let raw = unsafe { crustacean_outpost_bridgehead(self.raw) };
        Bridgehead {
            start: Version(raw.start),
            local_start: Version(raw.local_start),
            router_tags: amount(raw.router_tags),
        }
    }

    fn recruits(&self) -> Operation<()> {
        finished(unsafe { crustacean_outpost_recruits(self.raw) })
    }

    fn seat(&self) -> Result<(), Fault> {
        unsafe { crustacean_outpost_seat(self.raw) }.finished()
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_epoch_found_remote(
    outpost: *mut RawOutpost,
    completion: RawCompletion,
) -> u64 {
    completion.run(found_remote(FlowOutpost {
        host: FlowHost { id: [0; 2] },
        raw: outpost,
    }))
}

struct FlowDepot {
    recruiter: Recruiter,
    raw: *mut RawDepot,
}

impl Drop for FlowDepot {
    fn drop(&mut self) {
        unsafe { crustacean_depot_close(self.raw) };
    }
}

impl Depot for FlowDepot {
    fn recruiter(&self) -> Recruiter {
        self.recruiter
    }

    fn assignment(&self) -> Assignment {
        let routes = unsafe { crustacean_depot_routes(self.raw) };
        flagged(routes, Assignment::Routing, Assignment::Nothing)
    }

    fn close(&self) -> Result<(), Fault> {
        unsafe { crustacean_depot_idle(self.raw) }.finished()
    }

    fn recruit(&self) {
        unsafe { crustacean_depot_recruit(self.raw) };
    }

    fn recruits(&self) -> Operation<()> {
        finished(unsafe { crustacean_depot_recruits(self.raw) })
    }

    fn seat(&self) {
        unsafe { crustacean_depot_seat(self.raw) };
    }

    fn announce_change(&self) {
        unsafe { crustacean_depot_announce_change(self.raw) };
    }

    fn loss(&self) -> Operation<()> {
        finished(unsafe { crustacean_depot_loss(self.raw) })
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_epoch_route(
    depot: *mut RawDepot,
    remote: i32,
    completion: RawCompletion,
) -> u64 {
    completion.run(route_old_generations(FlowDepot {
        recruiter: flagged(remote, Recruiter::Remote, Recruiter::Primary),
        raw: depot,
    }))
}
