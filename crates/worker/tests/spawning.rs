mod bench;

use std::{
    fs::{create_dir_all, read_to_string, remove_dir_all, write},
    path::PathBuf,
    process::id,
};

use bench::Bench;
use bytes::Bytes;
use crustacean_core::address::Address;
use crustacean_runtime::{event::Length, host::Setting};
use crustacean_wire::uid::Uid;
use crustacean_worker::{
    copying::Copy,
    spawning::{Limits, Pace, Patience, Program, run},
    storage_versions::StorageVersions,
};
use futures::FutureExt;

const LIMITS: Limits = Limits {
    patience: Patience::Endless,
    output: 1024,
};
const APART: Pace = Pace::Yielding { longest_delay: 4.5 };

fn program<const N: usize>(words: [&'static str; N]) -> Program {
    let words = words.map(|word| Bytes::from_static(word.as_bytes()));
    Program {
        path: words[0].clone(),
        words: words.into(),
    }
}

fn code<const N: usize>(bench: &Bench, words: [&'static str; N], limits: Limits) -> i32 {
    let program = program(words);
    let running = run(bench, &program, limits, APART);
    running.now_or_never().unwrap().unwrap()
}

fn folder(name: &str) -> PathBuf {
    let folder = std::env::temp_dir().join(format!("crustacean-{name}-{}", id()));
    drop(remove_dir_all(&folder));
    create_dir_all(&folder).unwrap();
    folder
}

fn copy(folder: &str, payload: &'static str) -> Copy {
    Copy {
        payload: Bytes::from_static(payload.as_bytes()),
        id: "77".into(),
        folder: folder.into(),
        role: "storage".into(),
        version: "7.3.63".into(),
    }
}

#[test]
fn a_finished_program_shows_its_output() {
    let bench = Bench::new(Setting::Real);
    let script = "echo one; echo two >&2; echo $0-$1";
    let words = ["/bin/sh", "-c", script, "name", "word"];
    assert_eq!(code(&bench, words, LIMITS), 0);
    assert_eq!(bench.kinds(), ["SpawnProcessCommandStatus"]);
    let expected = [
        "Output=one\ntwo\nname-word",
        "Cmd=/bin/sh",
        "Args=/bin/sh -c echo one; echo two >&2; echo $0-$1 name word",
        "Errno=0",
    ];
    assert_eq!(bench.details(0), expected);
}

#[test]
fn a_failed_program_tells_its_code() {
    let bench = Bench::new(Setting::Simulated);
    assert_eq!(code(&bench, ["/bin/sh", "-c", "exit 7"], LIMITS), 7);
    let kinds = ["SnapDelaySpawnProcess", "SpawnProcessFailure"];
    assert_eq!(bench.kinds(), kinds);
    assert_eq!(*bench.pauses.borrow(), [3.5]);
    let expected = [
        "Reason=Command failed",
        "Cmd=/bin/sh",
        "Args=/bin/sh -c exit 7",
        "Errno=7",
    ];
    assert_eq!(bench.details(1), expected);
    assert_eq!(code(&bench, ["/bin/sh", "-c", "kill -9 $$"], LIMITS), -1);
    assert_eq!(code(&bench, ["/no/such/program"], LIMITS), 1);
    assert_eq!(code(&bench, ["sh", "-c", "exit 0"], LIMITS), 1);
}

#[test]
fn an_endless_program_is_given_up() {
    let bench = Bench::new(Setting::Real);
    let limits = Limits {
        patience: Patience::Seconds(0.35),
        ..LIMITS
    };
    assert_eq!(code(&bench, ["/bin/sleep", "3"], limits), -1);
    assert_eq!(*bench.pauses.borrow(), [0.1; 4]);
    assert_eq!(bench.details(0)[0], "Reason=Command failed, timeout");
}

#[test]
fn long_output_is_kept_up_to_the_limit() {
    let bench = Bench::new(Setting::Real);
    let script = "i=0; while [ $i -lt 100 ]; do printf 0123456789; i=$((i+1)); done";
    assert_eq!(code(&bench, ["/bin/sh", "-c", script], LIMITS), 0);
    let length = bench.reports.borrow()[0].length;
    assert_eq!(length, Length::DetailsUpTo(1000));
    assert_eq!(bench.details(0)[0].len(), "Output=".len() + 999);
    let tight = Limits {
        output: 600,
        ..LIMITS
    };
    assert_eq!(code(&bench, ["/bin/sh", "-c", script], tight), 0);
    assert_eq!(bench.details(1)[0].len(), "Output=".len() + 599);
}

#[test]
fn a_simulated_copy_copies_the_folder() {
    let bench = Bench::new(Setting::Simulated);
    let from = folder("copy");
    write(from.join("file"), "content").unwrap();
    let path = from.to_str().unwrap();
    let made = copy(path, "ignored").made(&bench, LIMITS).now_or_never();
    assert_eq!(made, Some(Ok(0)));
    let to = PathBuf::from(format!("{path}-snap-77-storage"));
    assert_eq!(read_to_string(to.join("file")).unwrap(), "content");
    assert_eq!(*bench.pauses.borrow(), [9.0]);
    let again = copy(path, "ignored").made(&bench, LIMITS).now_or_never();
    assert_eq!(again, Some(Ok(1)));
    let folders = [from, to];
    folders
        .iter()
        .for_each(|folder| remove_dir_all(folder).unwrap());
}

#[test]
fn a_real_copy_runs_the_given_command() {
    let cases = [
        ("/bin/echo a  b ", "a  b"),
        ("/bin/echo a", "a"),
        ("/bin/echo", ""),
    ];
    for (payload, words) in cases {
        let bench = Bench::new(Setting::Real);
        let made = copy("/data", payload).made(&bench, LIMITS).now_or_never();
        assert_eq!(made, Some(Ok(0)));
        let output = format!("{words} --path /data --version 7.3.63 --role storage --uid 77");
        assert_eq!(
            bench.details(0)[0],
            format!("Output={}", output.trim_start())
        );
        assert!(bench.pauses.borrow().iter().all(|seconds| *seconds == 0.1));
    }
}

#[test]
fn versions_are_told_per_address() {
    let [here, there] = ["1.2.3.4:5", "1.2.3.4:6"].map(|text| text.parse::<Address>().unwrap());
    let server = Uid {
        first: 1,
        second: 2,
    };
    let mut versions = StorageVersions::default();
    versions.of(here, server).latest = 20;
    versions.of(here, server).durable = 10;
    let bench = Bench::new(Setting::Real);
    bench.reports.replace(versions.described(here));
    let expected = ["UID=0000000000000001", "Version=20", "DurableVersion=10"];
    assert_eq!(bench.details(0), expected);
    assert!(versions.described(there).is_empty());
}
