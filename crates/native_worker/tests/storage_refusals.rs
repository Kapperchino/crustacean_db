#[allow(dead_code)]
mod town;

use std::{
    process::{Command, Output},
    time::Instant,
};

use town::{Program, Town, eventually};

const REMEDY: &str = "configure ssd-redwood-1";
const ISSUE: &str = "storage_engine_is_not_redwood";

fn refusal(arguments: &[&str]) -> String {
    let folder = std::env::temp_dir().join(format!("crustacean-refusal-{}", town::free_port()));
    std::fs::create_dir_all(&folder).unwrap();
    std::fs::write(folder.join("fdb.cluster"), "town:hall@127.0.0.1:1").unwrap();
    let Output { status, stderr, .. } = Command::new(env!("CARGO_BIN_EXE_crustacean-worker"))
        .current_dir(&folder)
        .args([
            "-p",
            "127.0.0.1:1",
            "-C",
            "fdb.cluster",
            "-d",
            "data",
            "-L",
            ".",
        ])
        .args(arguments)
        .output()
        .unwrap();
    let has_data = folder.join("data").exists();
    std::fs::remove_dir_all(&folder).unwrap();
    assert_eq!(status.code(), Some(1));
    assert!(!has_data);
    String::from_utf8(stderr).unwrap()
}

#[test]
fn storage_is_refused_without_the_option_and_the_command_is_named() {
    let message = refusal(&["-c", "storage"]);
    assert!(message.contains("--unproven-storage redwood"), "{message}");
    assert!(message.contains(REMEDY), "{message}");
}

#[test]
fn storage_needs_other_processes_and_says_which() {
    let message = refusal(&["-c", "storage", "--unproven-storage", "redwood"]);
    assert!(message.contains("--elsewhere stateless,log"), "{message}");
}

#[test]
fn a_storage_cache_is_refused_with_a_message() {
    let message = refusal(&["-c", "storage_cache", "--unproven-storage", "redwood"]);
    assert!(message.contains("`storage_cache'"), "{message}");
}

fn told(town: &Town, member: usize) -> bool {
    town.output(member).contains(REMEDY) && town.output(member).contains("ERROR")
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn a_cluster_of_another_engine_recruits_elsewhere() {
    let mut town = Town::configured(&["stateless", "log", "storage"], &[], "single ssd");
    town.keeps("before", "1");
    let native = town.join(Program::Native, "storage");
    let joined = Instant::now();
    eventually(60, "the refusal", || told(&town, native).then_some(()));
    println!("refused {:?} after the start", joined.elapsed());
    town.keeps("refused", "1");
    eventually(30, "the issue in the status", || {
        let listed = town.listed(&town.status(), native)?;
        listed.to_string().contains(ISSUE).then_some(())
    });
    let original = town.join(Program::Original, "storage");
    let joined = Instant::now();
    eventually(90, "a storage server elsewhere", || {
        let status = town.status();
        town.roles(&status, original)
            .contains("storage")
            .then_some(())
    });
    println!("recruited elsewhere {:?} after its start", joined.elapsed());
    town.keeps("after", "1");
    let refusals = town.events_of(native, "RecruitmentRefused");
    println!("{} refusals", refusals.len());
    assert!(!refusals.is_empty());
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn a_new_database_of_another_engine_gets_its_storage_elsewhere() {
    let mut town = Town::gathering("unset", &[]);
    let native = town.join(Program::Native, "storage");
    let began = Instant::now();
    town.create("single ssd");
    town.keeps("alive", "1");
    println!("usable {:?} after its creation began", began.elapsed());
    println!(
        "{} refusals, {}",
        town.events_of(native, "RecruitmentRefused").len(),
        told(&town, native)
    );
}
