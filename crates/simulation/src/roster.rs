use crustacean_exported::exported;
use std::{
    cell::RefCell,
    collections::{BTreeSet, HashMap},
    ffi::c_void,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_runtime::event::{Event, Severity};
use crustacean_runtime::host::Host;
use crustacean_shard_teams::{
    builder::{Builder, Built, Shortage, Side, Yard},
    membership::{Newcomer, Rank, TwinGoal},
    policy::Policy,
    roster::{
        Census, Goals, Inspection, LastBuild, MachineId, MachineTeamGoal, Pick, Roster, ServerId,
        Standing, Wanted,
    },
    tracker::Answer,
};

use crate::{
    condition::condition, figures::RawFigures, host::FlowHost, memory::Items,
    placement::RawAttribute, tenancy::machines,
};

pub type Owner = *const c_void;

thread_local! {
    static ROSTERS: RefCell<HashMap<Owner, Rc<RefCell<Roster>>>> = RefCell::default();
}

pub fn standing(unhealthy: i32) -> Standing {
    match unhealthy {
        0 => Standing::Healthy,
        _ => Standing::Unhealthy,
    }
}

pub fn position(position: Option<usize>) -> i64 {
    position.map_or(-1, |position| position as i64)
}

pub fn side(primary: i32) -> Side {
    match primary {
        0 => Side::Remote,
        _ => Side::Primary,
    }
}

pub fn roster(owner: Owner) -> Rc<RefCell<Roster>> {
    ROSTERS.with_borrow(|rosters| rosters.get(&owner).cloned().unwrap_or_default())
}

#[repr(C)]
pub struct RawGoals {
    policy: Items<u8>,
    team_size: usize,
    desired_per_server: usize,
    most_per_server: usize,
    attempts: usize,
    overlap_penalty: i64,
    extra_when_stuck: usize,
    machine_teams_as_server_teams: i32,
    needs_locality: i32,
}

impl RawGoals {
    pub unsafe fn goals(&self) -> Goals {
        let mut policy = unsafe { self.policy.to_bytes() };
        let policy = Policy::decode(&mut policy).expect("the policy is known");
        Goals {
            team_size: self.team_size,
            desired_per_server: self.desired_per_server,
            most_per_server: self.most_per_server,
            attempts: self.attempts,
            overlap_penalty: self.overlap_penalty,
            extra_when_stuck: self.extra_when_stuck,
            machine_teams: match self.machine_teams_as_server_teams {
                0 => MachineTeamGoal::AsDesired,
                _ => MachineTeamGoal::AsManyAsServerTeams,
            },
            needed: match self.needs_locality {
                0 => BTreeSet::new(),
                _ => policy.attributes(),
            },
            policy,
        }
    }
}

#[repr(C)]
pub struct RawPick {
    position: i64,
    count: usize,
}

impl RawPick {
    pub fn pick(&self) -> Option<Pick> {
        let position = usize::try_from(self.position).ok()?;
        Some(Pick {
            position,
            count: self.count,
        })
    }
}

impl From<Option<Pick>> for RawPick {
    fn from(pick: Option<Pick>) -> Self {
        Self {
            position: position(pick.map(|pick| pick.position)),
            count: pick.map_or(0, |pick| pick.count),
        }
    }
}

#[repr(C)]
pub struct RawYard {
    collection: *mut c_void,
    side: i32,
    raise_machine_team: extern "C-unwind" fn(*mut c_void, Items<Items<u8>>),
    raise_team: extern "C-unwind" fn(*mut c_void, Items<ServerId>),
    survey_machines: extern "C-unwind" fn(*mut c_void),
    found_no_server: extern "C-unwind" fn(*mut c_void),
    fell_short: extern "C-unwind" fn(*mut c_void, i32),
}

impl RawYard {
    fn build<T>(
        &self,
        owner: Owner,
        goals: Goals,
        work: impl FnOnce(&Builder<'_, FlowHost, Self>) -> T,
    ) -> T {
        work(&Builder {
            roster: &roster(owner),
            goals,
            side: side(self.side),
            host: &FlowHost { id: [0, 0] },
            yard: self,
        })
    }
}

impl Yard for RawYard {
    fn raise_machine_team(&self, machines: &[MachineId]) {
        let machines: Vec<_> = machines
            .iter()
            .map(|MachineId(id)| Items::from(id.as_ref()))
            .collect();
        let machines = Items::from(machines.as_slice());
        (self.raise_machine_team)(self.collection, machines);
    }

    fn raise_team(&self, servers: &[ServerId]) {
        (self.raise_team)(self.collection, Items::from(servers));
    }

    fn survey_machines(&self) {
        (self.survey_machines)(self.collection);
    }

    fn found_no_server(&self) {
        (self.found_no_server)(self.collection);
    }

    fn fell_short(&self, shortage: Shortage) {
        (self.fell_short)(self.collection, shortage as i32);
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_roster_open(owner: Owner) {
    ROSTERS.with_borrow_mut(|rosters| rosters.insert(owner, Rc::default()));
}

#[exported]
pub extern "C-unwind" fn crustacean_roster_forget(owner: Owner, id: ServerId) {
    let _ = ROSTERS.try_with(|rosters| {
        let rosters = rosters.borrow();
        let roster = rosters.get(&owner);
        roster.map(|roster| roster.borrow_mut().forget(id))
    });
}

#[exported]
pub extern "C-unwind" fn crustacean_roster_close(owner: Owner) {
    ROSTERS.with_borrow_mut(|rosters| rosters.remove(&owner));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_roster_admit(
    owner: Owner,
    id: ServerId,
    site: Items<RawAttribute>,
) {
    let locality = unsafe { RawAttribute::locality(&site) };
    roster(owner).borrow_mut().admit(id, locality);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_roster_relocate(
    owner: Owner,
    id: ServerId,
    site: Items<RawAttribute>,
) {
    let locality = unsafe { RawAttribute::locality(&site) };
    roster(owner).borrow_mut().relocate(id, locality);
}

#[exported]
pub extern "C-unwind" fn crustacean_roster_assess(owner: Owner, id: ServerId, unhealthy: i32) {
    roster(owner).borrow_mut().assess(id, standing(unhealthy));
}

#[exported]
pub extern "C-unwind" fn crustacean_roster_redraw(owner: Owner) {
    roster(owner).borrow_mut().redraw();
}

#[exported]
pub extern "C-unwind" fn crustacean_roster_house(owner: Owner, id: ServerId) {
    roster(owner).borrow_mut().house(id);
}

#[exported]
pub extern "C-unwind" fn crustacean_roster_leave(owner: Owner, id: ServerId) {
    roster(owner).borrow_mut().leave(id);
}

#[exported]
pub extern "C-unwind" fn crustacean_roster_remove_server(owner: Owner, id: ServerId) {
    roster(owner).borrow_mut().remove_server(id);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_roster_remove_machine(
    owner: Owner,
    machine: Items<u8>,
    list: *mut c_void,
    add: extern "C-unwind" fn(*mut c_void, usize),
) {
    let machine = MachineId(unsafe { machine.to_bytes() });
    let positions = roster(owner).borrow_mut().remove_machine(&machine);
    positions
        .into_iter()
        .for_each(|position| add(list, position));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_roster_raise_machine_team(
    owner: Owner,
    team: u64,
    members: Items<Items<u8>>,
) {
    let members = unsafe { machines(&members) };
    roster(owner)
        .borrow_mut()
        .raise_machine_team(team.into(), members);
}

#[exported]
pub extern "C-unwind" fn crustacean_roster_remove_machine_team(owner: Owner, team: u64) -> i64 {
    position(roster(owner).borrow_mut().remove_machine_team(team.into()))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_roster_raise_team(
    owner: Owner,
    team: u64,
    servers: Items<ServerId>,
) {
    let servers = unsafe { servers.as_slice() }.to_vec();
    roster(owner)
        .borrow_mut()
        .raise_team(team.into(), servers, condition(team));
}

#[exported]
pub extern "C-unwind" fn crustacean_roster_measure(
    owner: Owner,
    id: ServerId,
    figures: RawFigures,
) {
    roster(owner).borrow_mut().measure(id, figures.into());
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_roster_team_within(
    owner: Owner,
    servers: Items<ServerId>,
    healthy: i32,
) -> u64 {
    let wanted = match healthy {
        0 => Wanted::Any,
        _ => Wanted::Healthy,
    };
    let servers = unsafe { servers.as_slice() };
    let team = roster(owner).borrow().team_within(servers, wanted);
    team.map_or(0, u64::from)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_roster_team_of(
    owner: Owner,
    servers: Items<ServerId>,
) -> u64 {
    let team = roster(owner)
        .borrow()
        .team_of(unsafe { servers.as_slice() });
    team.map_or(0, u64::from)
}

#[exported]
pub extern "C-unwind" fn crustacean_roster_random_team_without(
    owner: Owner,
    excluded: ServerId,
    members: *mut c_void,
    add: extern "C-unwind" fn(*mut c_void, ServerId),
) {
    let host = FlowHost {
        id: [excluded.high, excluded.low],
    };
    let team = roster(owner).borrow().random_team_without(excluded, &host);
    team.into_iter().for_each(|id| add(members, id));
}

#[exported]
pub extern "C-unwind" fn crustacean_roster_settle(owner: Owner, team: u64, machine_team: u64) {
    roster(owner)
        .borrow_mut()
        .settle(team.into(), machine_team.into());
}

#[exported]
pub extern "C-unwind" fn crustacean_roster_part(owner: Owner, removed: ServerId) {
    roster(owner).borrow_mut().part(removed);
}

#[exported]
pub extern "C-unwind" fn crustacean_roster_remove_team(owner: Owner, team: u64) -> i64 {
    position(roster(owner).borrow_mut().remove_team(team.into()))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_roster_satisfies(
    owner: Owner,
    goals: RawGoals,
    servers: Items<ServerId>,
) -> i32 {
    let (goals, servers) = unsafe { (goals.goals(), servers.as_slice()) };
    let host = FlowHost { id: [0, 0] };
    let satisfied = roster(owner).borrow_mut().satisfies(&goals, &host, servers);
    i32::from(satisfied)
}

#[exported]
pub extern "C-unwind" fn crustacean_roster_census(owner: Owner) -> Census {
    roster(owner).borrow().census()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_roster_fall_behind(
    owner: Owner,
    zone: Items<u8>,
    team_size: usize,
) -> Answer {
    let (roster, zone) = (roster(owner), unsafe { zone.to_bytes() });
    let lagging = &mut roster.borrow_mut().lagging;
    lagging.add(zone);
    lagging.outnumber_a_team(team_size)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_roster_catch_up(
    owner: Owner,
    zone: Items<u8>,
    team_size: usize,
) -> Answer {
    let (roster, zone) = (roster(owner), unsafe { zone.to_bytes() });
    let lagging = &mut roster.borrow_mut().lagging;
    lagging.remove(&zone);
    lagging.outnumber_a_team(team_size)
}

#[exported]
pub extern "C-unwind" fn crustacean_team_rank(newcomer: Newcomer) -> Rank {
    newcomer.rank()
}

#[exported]
pub extern "C-unwind" fn crustacean_twin_goal(goal: TwinGoal) -> i32 {
    goal.here()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_roster_healthy_machine_teams(
    owner: Owner,
    goals: RawGoals,
) -> usize {
    let goals = unsafe { goals.goals() };
    roster(owner).borrow().healthy_machine_teams(&goals)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_roster_lacks_teams(
    owner: Owner,
    goals: RawGoals,
) -> i32 {
    let goals = unsafe { goals.goals() };
    i32::from(roster(owner).borrow().lacks_teams(&goals))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_roster_raise_machine_teams(
    owner: Owner,
    goals: RawGoals,
    yard: RawYard,
    wanted: usize,
) -> usize {
    let goals = unsafe { goals.goals() };
    yard.build(owner, goals, |builder| builder.raise_machine_teams(wanted))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_roster_raise_teams(
    owner: Owner,
    goals: RawGoals,
    yard: RawYard,
    wanted: usize,
) -> Built {
    let goals = unsafe { goals.goals() };
    yard.build(owner, goals, |builder| builder.raise_teams(wanted))
}

#[exported]
pub extern "C-unwind" fn crustacean_roster_emptiest_machine_team(
    owner: Owner,
    chance: f64,
) -> RawPick {
    let inspection = match chance > 0.0 {
        true => Inspection::Chance(chance),
        false => Inspection::Never,
    };
    let host = FlowHost { id: [0, 0] };
    let pick = roster(owner)
        .borrow()
        .emptiest_machine_team(inspection, &host);
    pick.into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_roster_most_shared_machine_team(
    owner: Owner,
    goals: RawGoals,
) -> RawPick {
    let goals = unsafe { goals.goals() };
    roster(owner)
        .borrow()
        .most_shared_machine_team(&goals)
        .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_roster_most_shared_team(
    owner: Owner,
    goals: RawGoals,
) -> RawPick {
    let goals = unsafe { goals.goals() };
    roster(owner).borrow().most_shared_team(&goals).into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_roster_report_quality(
    owner: Owner,
    goals: RawGoals,
    distributor: ServerId,
    lenient: i32,
) {
    let goals = unsafe { goals.goals() };
    let last_build = match lenient {
        0 => LastBuild::Succeeded,
        _ => LastBuild::Failed,
    };
    let host = FlowHost {
        id: [distributor.high, distributor.low],
    };
    roster(owner)
        .borrow()
        .report_quality(&goals, last_build, &host);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_roster_verify(owner: Owner, expected: Items<u8>) {
    let expected: Bytes = unsafe { expected.to_bytes() };
    let actual = roster(owner).borrow().to_string();
    if actual.as_bytes() != expected {
        let difference = actual
            .lines()
            .zip(String::from_utf8_lossy(&expected).lines())
            .find(|(actual, expected)| actual != expected)
            .map(|(actual, expected)| format!("{actual} | {expected}"));
        FlowHost { id: [0, 0] }.report(
            Event::new(Severity::Error, c"RosterDiffers")
                .detail(c"First", difference.unwrap_or_default()),
        );
    }
}
