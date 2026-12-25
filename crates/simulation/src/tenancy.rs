use crustacean_exported::exported;
use std::ffi::c_void;

use crustacean_shard_teams::roster::{MachineId, MachineSize, ServerId};

use crate::{
    memory::Items,
    roster::{Owner, position, roster},
};

type Visitor<T> = extern "C-unwind" fn(*mut c_void, T);

pub unsafe fn machines(machines: &Items<Items<u8>>) -> Vec<MachineId> {
    let machines = unsafe { machines.as_slice() }.iter();
    let machines = machines.map(|machine| MachineId(unsafe { machine.to_bytes() }));
    machines.collect()
}

#[exported]
pub extern "C-unwind" fn crustacean_roster_teams_of(
    owner: Owner,
    id: ServerId,
    list: *mut c_void,
    add: Visitor<u64>,
) {
    let teams = roster(owner).borrow().teams_of(id).to_vec();
    teams.into_iter().for_each(|team| add(list, team.into()));
}

#[exported]
pub extern "C-unwind" fn crustacean_roster_first_lodger(owner: Owner, home: u64) -> u64 {
    let team = roster(owner).borrow().first_lodger(home.into());
    team.map_or(0, u64::from)
}

#[exported]
pub extern "C-unwind" fn crustacean_roster_lodger_count(owner: Owner, home: u64) -> usize {
    roster(owner).borrow().lodgers(home.into()).len()
}

#[exported]
pub extern "C-unwind" fn crustacean_roster_residence(
    owner: Owner,
    id: ServerId,
    list: *mut c_void,
    add: Visitor<Items<u8>>,
) {
    let machine = roster(owner).borrow().residence(id).cloned();
    machine
        .into_iter()
        .for_each(|MachineId(name)| add(list, Items::from(name.as_ref())));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_roster_residents(
    owner: Owner,
    machine: Items<u8>,
    list: *mut c_void,
    add: Visitor<ServerId>,
) {
    let machine = MachineId(unsafe { machine.to_bytes() });
    let servers = roster(owner).borrow().residents(&machine).to_vec();
    servers.into_iter().for_each(|id| add(list, id));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_roster_machine_size(
    owner: Owner,
    machine: Items<u8>,
) -> MachineSize {
    let machine = MachineId(unsafe { machine.to_bytes() });
    roster(owner).borrow().machine_size(&machine)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_roster_machine_healthy(
    owner: Owner,
    machine: Items<u8>,
) -> i32 {
    let machine = MachineId(unsafe { machine.to_bytes() });
    i32::from(roster(owner).borrow().is_machine_healthy(&machine))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_roster_machine_team_of(
    owner: Owner,
    sorted: Items<Items<u8>>,
) -> u64 {
    let sorted = unsafe { machines(&sorted) };
    let team = roster(owner).borrow().machine_team_of(&sorted);
    team.map_or(0, u64::from)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_roster_housed(
    owner: Owner,
    servers: Items<ServerId>,
) -> i32 {
    let servers = unsafe { servers.as_slice() };
    i32::from(roster(owner).borrow().is_housed(servers))
}

#[exported]
pub extern "C-unwind" fn crustacean_roster_first_team_with(
    owner: Owner,
    id: ServerId,
    from: usize,
) -> i64 {
    position(roster(owner).borrow().first_team_with(id, from))
}
