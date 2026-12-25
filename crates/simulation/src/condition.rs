use crustacean_exported::exported;
use std::{cell::RefCell, collections::HashMap, rc::Rc};

use crustacean_shard_teams::{condition::Condition, roster::Configuration};

use crate::roster::standing;

thread_local! {
    static CONDITIONS: RefCell<HashMap<u64, Rc<Condition>>> = RefCell::default();
}

pub fn condition(team: u64) -> Rc<Condition> {
    CONDITIONS.with_borrow(|teams| teams[&team].clone())
}

#[exported]
pub extern "C-unwind" fn crustacean_team_open(team: u64, priority: i32) {
    let condition = Rc::new(Condition::healthy(priority));
    CONDITIONS.with_borrow_mut(|teams| teams.insert(team, condition));
}

#[exported]
pub extern "C-unwind" fn crustacean_team_close(team: u64) {
    let _ = CONDITIONS.try_with(|teams| teams.borrow_mut().remove(&team));
}

#[exported]
pub extern "C-unwind" fn crustacean_team_unhealthy(team: u64) -> i32 {
    condition(team).standing() as i32
}

#[exported]
pub extern "C-unwind" fn crustacean_team_assess(team: u64, unhealthy: i32) {
    condition(team).assess(standing(unhealthy));
}

#[exported]
pub extern "C-unwind" fn crustacean_team_configuration(team: u64) -> Configuration {
    condition(team).configuration()
}

#[exported]
pub extern "C-unwind" fn crustacean_team_configure(team: u64, configuration: Configuration) {
    condition(team).configure(configuration);
}

#[exported]
pub extern "C-unwind" fn crustacean_team_priority(team: u64) -> i32 {
    condition(team).priority()
}

#[exported]
pub extern "C-unwind" fn crustacean_team_prioritize(team: u64, priority: i32) {
    condition(team).prioritize(priority);
}
