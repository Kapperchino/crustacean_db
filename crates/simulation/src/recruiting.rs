use crustacean_exported::exported;
use std::ffi::c_void;

use crustacean_shard_teams::{
    recruiting::{Address, Assignment, Audit, Exclusions, Held, Resident, Twins},
    tracker::Answer,
};

use crate::memory::Items;

#[repr(C)]
pub struct Register {
    list: *mut c_void,
    crowded: extern "C-unwind" fn(*mut c_void, Address, usize),
    exclude: extern "C-unwind" fn(*mut c_void, Address),
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_recruiting_exclusions(
    residents: Items<Resident>,
    barred: Items<Address>,
    register: Register,
) {
    let exclusions = unsafe { Exclusions::new(residents.as_slice(), barred.as_slice()) };
    for crowd in exclusions.crowded {
        (register.crowded)(register.list, crowd.address, crowd.ignored);
    }
    for address in exclusions.addresses {
        (register.exclude)(register.list, address);
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_twins_need_audit(twins: Twins) -> Answer {
    twins.needs_audit()
}

#[exported]
pub extern "C-unwind" fn crustacean_twins_need_audit_when_unhealthy(twins: Twins) -> Answer {
    twins.needs_audit_when_unhealthy()
}

#[exported]
pub extern "C-unwind" fn crustacean_twins_assign(
    twins: Twins,
    team_exists: Answer,
    held: Held,
) -> Assignment {
    twins.assign(team_exists, held)
}

#[exported]
pub extern "C-unwind" fn crustacean_twins_audit(twins: Twins) -> Audit {
    twins.audit()
}
