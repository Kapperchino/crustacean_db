mod check;
mod load;
mod team;
#[allow(dead_code)]
mod town;

use std::{thread, time::Duration};

use check::{Damage, Verdict, await_disk, checked, damage, weighed};
use fastrand::Rng;
use load::{LIGHT, Load, progress, verified};
use team::{alone, paired, seeded};
use town::Program;

const REDWOOD: &str = "single ssd-redwood-1";

fn compared(tampering: Option<Damage>) -> Verdict {
    let (mut town, storage) = paired([Program::Original, Program::Native]);
    let mut load = Load::begin(&town.folder, LIGHT);
    progress(&mut town, &storage, &load, 0, 2_000);
    let rows = verified(&mut town, &storage, &load);
    load.finish();
    let stored = weighed(&town);
    let damaged = tampering.map(|tampering| {
        let [_, native] = storage;
        await_disk(&town, native);
        town.strike(&[native]);
        let key = damage(&town, native, tampering);
        town.resume(native);
        alone(&town, &storage);
        key
    });
    let verdict = checked(&town);
    println!(
        "{rows} rows, {stored} bytes, damaged {damaged:?}, the original compared {} bytes of both \
         copies and complained {} times",
        verdict.bytes,
        verdict.complaints.len()
    );
    assert!(verdict.bytes >= 2 * stored);
    verdict
}

fn killed(program: Program, victims: impl Fn(usize) -> Vec<usize>, rounds: usize) {
    let (mut town, storage) = seeded(program, REDWOOD);
    let mut chance = Rng::with_seed(rounds as u64);
    let mut load = Load::begin(&town.folder, LIGHT);
    (0..rounds).for_each(|round| {
        let before = load.commits();
        progress(&mut town, &[storage], &load, before, 200);
        thread::sleep(Duration::from_millis(chance.u64(..1500)));
        let struck = victims(storage);
        town.strike(&struck);
        load.hold();
        struck.iter().for_each(|member| town.resume(*member));
        let rows = verified(&mut town, &[storage], &load);
        println!(
            "{program:?} round {round}: {rows} rows, {} commits",
            load.commits()
        );
        alone(&town, &[storage]);
        load.release();
    });
    load.finish();
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn a_database_lives_in_one_storage_server() {
    let (town, storage) = seeded(Program::Native, REDWOOD);
    let written = town.console("writemode on; set apple red; set pear green; clear apple");
    println!("{written}");
    let read = town.console("get apple; get pear; getrange a z");
    assert!(read.contains("`apple': not found"), "{read}");
    assert!(read.contains("`pear' is `green'"), "{read}");
    alone(&town, &[storage]);
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn a_killed_storage_server_keeps_every_commit() {
    killed(Program::Native, |storage| vec![storage], 8);
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn a_cluster_killed_at_once_keeps_every_commit() {
    killed(Program::Native, |storage| (0..=storage).collect(), 6);
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn a_lost_commit_does_not_go_unnoticed() {
    let (mut town, storage) = seeded(Program::Native, REDWOOD);
    let mut load = Load::begin(&town.folder, LIGHT);
    progress(&mut town, &[storage], &load, 0, 500);
    let rows = verified(&mut town, &[storage], &load);
    load.finish();
    await_disk(&town, storage);
    town.strike(&[storage]);
    let lost = damage(&town, storage, Damage::LostRow);
    town.resume(storage);
    alone(&town, &[storage]);
    let complaint = load.verification().join().unwrap().unwrap_err();
    println!("{rows} rows before, {lost} removed: {complaint}");
    assert!(complaint.contains("lost commits"), "{complaint}");
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn the_original_finds_two_equal_copies() {
    let Verdict { complaints, .. } = compared(None);
    assert!(complaints.is_empty(), "{complaints:?}");
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn the_original_notices_a_changed_value_on_the_native_server() {
    let Verdict { complaints, .. } = compared(Some(Damage::ChangedValue));
    let is_told = complaints
        .iter()
        .any(|complaint| complaint.contains("ConsistencyCheck_DataInconsistent"));
    assert!(is_told, "{complaints:?}");
}
