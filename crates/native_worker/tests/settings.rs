mod bench;
mod estate;
mod examiner;
#[allow(dead_code)]
mod load;
mod town;

use std::{
    thread::sleep,
    time::{Duration, Instant},
};

use bench::with_database;
use crustacean_backup::database::{Database, Dialect, Transaction};
use estate::{PROGRAMS, quarters, successor_with};
use town::{Program, Town, eventually};

const USUAL: &[&str] = &[];
const CAPPED: &[&str] = &[
    "--knob_ratekeeper_max_rate",
    "321",
    "--knob_ratekeeper_batch_max_rate",
    "123",
];
const LAZY: &[&str] = &[
    "--knob_start_transaction_batch_interval_min",
    "0.1",
    "--knob_start_transaction_batch_interval_max",
    "0.1",
];
const TALKATIVE: &[&str] = &[
    "--knob_dd_queue_logging_interval",
    "1",
    "--knob_desired_teams_per_server",
    "2",
];
const VERSIONS: usize = 20;
const WATCHED: f64 = 20.0;

fn staffed(program: Program, class: &'static str, role: &str, knobs: &[&str]) -> (Town, usize) {
    let mut town = Town::found(&["unset"]);
    let member = town.join_with(program, class, knobs);
    eventually(90, "the role on its process", || {
        let status = town.status();
        let is_recovered = status.pointer("/cluster/recovery_state/name")? == "fully_recovered";
        (is_recovered && town.roles(&status, member).contains(role)).then_some(())
    });
    (town, member)
}

fn limits(program: Program, knobs: &[&str]) -> [f64; 2] {
    let (town, _) = staffed(program, "ratekeeper", "ratekeeper", knobs);
    sleep(Duration::from_secs(5));
    eventually(30, "the limits", || {
        let status = town.status();
        let limit = |name: &str| status.pointer(&format!("/cluster/qos/{name}"))?.as_f64();
        let usual = limit("transactions_per_second_limit")?;
        Some([usual, limit("batch_transactions_per_second_limit")?])
    })
}

#[test]
#[ignore = "needs the original programs"]
fn a_ratekeeper_keeps_to_the_rates_it_is_given() {
    PROGRAMS.iter().for_each(|program| {
        let [usual, capped] = [USUAL, CAPPED].map(|knobs| limits(*program, knobs));
        println!("{program:?}: usual {usual:?}, capped {capped:?}");
        assert!(usual.iter().all(|limit| *limit > 1_000.0));
        assert_eq!(capped, [321.0, 123.0]);
    });
}

fn patience(program: Program, knobs: &[&str]) -> f64 {
    let (town, _) = staffed(program, "grv_proxy", "grv_proxy", knobs);
    with_database(&town, async |database| {
        let began = Instant::now();
        for _ in 0..VERSIONS {
            let transaction = database.begin(Dialect::Native);
            transaction.read_version().await.unwrap();
        }
        began.elapsed().as_secs_f64() / VERSIONS as f64
    })
}

#[test]
#[ignore = "needs the original programs"]
fn a_grv_proxy_waits_as_long_as_it_is_told() {
    PROGRAMS.iter().for_each(|program| {
        let [usual, lazy] = [USUAL, LAZY].map(|knobs| patience(*program, knobs));
        println!("{program:?}: {usual:.4} s usually, {lazy:.4} s for a read version");
        assert!(usual < 0.05);
        assert!((0.05..0.3).contains(&lazy));
    });
}

fn habits(program: Program, knobs: &[&str]) -> (usize, String) {
    let mut town = quarters();
    let member = successor_with(&mut town, program, knobs);
    let goal = eventually(120, "a portrait of the teams", || {
        let mut portraits = town.events_of(member, "TeamCollectionInfo");
        portraits.pop()?.get("DesiredTeams").cloned()
    });
    let moment = |event: &town::Event| event["Time"].parse::<f64>().unwrap();
    sleep(Duration::from_secs_f64(WATCHED));
    let reports = town.events_of(member, "MovingData");
    let last = moment(reports.last().unwrap());
    let recent = reports
        .iter()
        .filter(|event| moment(event) > last - WATCHED);
    (recent.count(), goal)
}

#[test]
#[ignore = "needs the original programs"]
fn a_distributor_obeys_its_settings() {
    PROGRAMS.iter().for_each(|program| {
        let [usual, talkative] = [USUAL, TALKATIVE].map(|knobs| habits(*program, knobs));
        println!("{program:?}: usually {usual:?}, told otherwise {talkative:?}");
        assert!((3..=5).contains(&usual.0));
        assert_eq!(usual.1, "20");
        assert!((17..=21).contains(&talkative.0));
        assert_eq!(talkative.1, "8");
    });
}
