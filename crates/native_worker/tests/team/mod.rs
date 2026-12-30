#![allow(dead_code)]

use crate::town::{Program, Town, eventually};

pub const ZONE: &str = "--locality-zoneid";

pub fn seeded(program: Program, configuration: &str) -> (Town, usize) {
    let mut town = Town::gathering("stateless", &[]);
    town.join(Program::Original, "log");
    let storage = town.join(program, "storage");
    town.create(configuration);
    alone(&town, &[storage]);
    (town, storage)
}

pub fn paired(programs: [Program; 2]) -> (Town, [usize; 2]) {
    paired_with(programs, &[])
}

pub fn paired_with(programs: [Program; 2], knobs: &[&str]) -> (Town, [usize; 2]) {
    let mut town = Town::gathering("stateless", &[ZONE, "north"]);
    ["north", "south"].iter().for_each(|zone| {
        town.join_with(Program::Original, "log", &[ZONE, zone]);
    });
    let [one, other] = programs;
    let storage = [
        town.join_with(one, "storage", &[&[ZONE, "east"], knobs].concat()),
        town.join_with(other, "storage", &[&[ZONE, "west"], knobs].concat()),
    ];
    town.create("double ssd-redwood-1");
    alone(&town, &storage);
    (town, storage)
}

pub fn alone(town: &Town, storage: &[usize]) {
    eventually(60, "storage in its places and nowhere else", || {
        let status = town.status();
        let members = 0..town.members.len();
        let serving = members.filter(|member| town.roles(&status, *member).contains("storage"));
        (serving.collect::<Vec<_>>() == storage).then_some(())
    });
}

pub fn healthy(town: &Town) {
    eventually(400, "a healthy database", || {
        let status = town.status();
        let is_healthy = status.pointer("/cluster/data/state/healthy")?.as_bool()?;
        is_healthy.then_some(())
    });
}
