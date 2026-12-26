use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
};

use bytes::Bytes;
use crustacean_backup::tool::{
    choices::Choice,
    console::{Console, Terminal},
    front::{Errand, Exit, Front},
    manual::{Manual, Release},
    program::{Action, BackupAction, Program, RestoreAction},
    settings::{Audience, Named},
};
use crustacean_core::key::KeyRange;
use crustacean_options::Argument;
use crustacean_runtime::fault::Fault;

const VERSIONS_PER_DAY: i64 = 86_400_000_000;

#[derive(Default)]
struct Screen {
    said: RefCell<String>,
    complained: RefCell<String>,
}

impl Console for Screen {
    fn say(&self, line: &str) {
        self.said.borrow_mut().push_str(line);
    }

    fn complain(&self, line: &str) {
        self.complained.borrow_mut().push_str(line);
    }

    fn reason(&self, fault: Fault) -> String {
        format!("code {}", fault.code.0)
    }
}

impl Terminal for Screen {
    fn read(&self, path: &str) -> Result<Vec<u8>, Fault> {
        match path {
            "keys" => Ok(b"c d; e f".into()),
            _ => Err(Fault::CANCELLED),
        }
    }
}

struct Told {
    outcome: Result<Errand, Exit>,
    said: String,
    complained: String,
}

fn manual() -> Manual {
    Manual {
        release: Release {
            package: "7.3".into(),
            version: "7.3.63".into(),
            source: "abc".into(),
            protocol: 0xfdb,
            build: "{}".into(),
        },
        cluster_file: "/etc/fdb.cluster".into(),
        time_format: "YYYY/MM/DD".into(),
        interval_seconds: 864_000,
        url_forms: vec!["file://</path>".into()],
    }
}

fn call(words: &[&str]) -> Told {
    let (screen, manual) = (Screen::default(), manual());
    let front = Front {
        terminal: &screen,
        manual: &manual,
        versions_per_second: 1_000_000,
    };
    let words: Vec<String> = words.iter().map(|word| word.to_string()).collect();
    let outcome = front.receive(&words[0], &words[1..]);
    Told {
        outcome,
        said: screen.said.take(),
        complained: screen.complained.take(),
    }
}

fn accepted(words: &[&str]) -> Errand {
    call(words).outcome.expect("the call is accepted")
}

fn range(begin: &'static [u8], end: &'static [u8]) -> KeyRange {
    KeyRange::new(Bytes::from_static(begin), Bytes::from_static(end)).unwrap()
}

#[test]
fn offers_the_same_options_as_upstream() {
    for line in include_str!("option_tables.txt").lines() {
        let words: Vec<_> = line.split(' ').collect();
        let action = Program::at(words[0]).unwrap().action(words[1]);
        let offered: BTreeSet<String> = action
            .spellings()
            .map(|spelling| {
                let mark = match spelling.argument {
                    Argument::None => ':',
                    Argument::Separate => '=',
                };
                format!("{}{mark}{:?}", spelling.text, spelling.choice)
            })
            .collect();
        let expected: BTreeSet<String> = words[2..].iter().map(|word| word.to_string()).collect();
        assert_eq!(offered, expected, "{} {}", words[0], words[1]);
    }
}

#[test]
fn recognises_programs_and_actions() {
    assert_eq!(Program::at("/bin/FDBBackup.debug"), Some(Program::Backup));
    assert_eq!(Program::at("fdbcli"), None);
    let backup = Program::Backup.action("StArT");
    assert_eq!(backup, Action::Backup(BackupAction::Start));
    assert_eq!(Program::Restore.action("Start"), Action::None);
    let restore = Program::Restore.action("start");
    assert_eq!(restore, Action::Restore(RestoreAction::Start));
}

#[test]
fn gathers_settings() {
    let errand = accepted(&[
        "fdbbackup",
        "start",
        "-C",
        "one",
        "-C",
        "two",
        "-d",
        "/data",
        "-w",
        "-s",
        "60",
        "-k",
        "a b;c",
        "--keys-file",
        "keys",
        "--knob_min-trace",
        "5",
        "--logdir",
        "logs",
        "--memory",
        "2GiB",
        "--proxy",
        "host.name:80",
    ]);
    let settings = errand.settings;
    assert_eq!(settings.text(Choice::ClusterFile), Some("two"));
    assert_eq!(settings.text(Choice::Container), Some("file:///data"));
    assert_eq!(settings.text(Choice::TraceDirectory), Some("logs"));
    assert!(settings.has(Choice::Trace) && settings.has(Choice::Wait));
    assert!(!settings.has(Choice::DryRun));
    let numbers = BTreeMap::from([(Choice::Interval, 60), (Choice::Memory, 2 << 30)]);
    assert_eq!(settings.numbers, numbers);
    let ranges = [range(b"a", b"b"), range(b"c", b"d")];
    let from_file = [range(b"c", b"d"), range(b"e", b"f")];
    assert_eq!(settings.keys, [ranges, from_file].concat());
    let knob = Named {
        name: "min_trace".into(),
        value: "5".into(),
    };
    assert_eq!(settings.knobs, [knob]);
    assert_eq!(settings.proxy.unwrap().text(), "host.name:80");
}

#[test]
fn counts_days_as_versions_before_now() {
    let expire = accepted(&["fdbbackup", "expire", "--delete-before-days", "3"]);
    let before = expire.settings.number(Choice::ExpireBeforeVersion);
    assert_eq!(before, Some(-3 * VERSIONS_PER_DAY));
    let dump = accepted(&["fdbbackup", "dump", "--begin", "1.5days", "--end", "9"]);
    let begin = dump.settings.number(Choice::DumpBegin);
    assert_eq!(begin, Some(-VERSIONS_PER_DAY * 3 / 2));
    assert_eq!(dump.settings.number(Choice::DumpEnd), Some(9));
}

#[test]
fn refuses_mistakes() {
    let teaser = "Try `fdbrestore --help' for more information.\n";
    for (words, reason) in [
        (["--bogus", "x"], "ERROR: unknown option `--bogus'\n"),
        (["-r", "-w"], "ERROR: invalid argument to option `-r'\n"),
        (["-w=1", "x"], "ERROR: argument given for option `-w'\n"),
        (
            ["-k", "b a"],
            "ERROR: Invalid key range `b a' reported error code 2005\n",
        ),
        (
            ["-k", "a b c"],
            "ERROR: Invalid key range identified with 3 keys",
        ),
        (["-k", r"\xff"], ""),
        (["--keys-file", "none"], ""),
        (
            ["--add-prefix", r"a\q"],
            "Invalid hex string at: 1\nERROR: Could not parse add prefix\n",
        ),
        (
            ["-m", "5XB"],
            "ERROR: Could not parse memory limit from `5XB'\n",
        ),
        (["-v", "b"], "ERROR: Could not parse database version `b'\n"),
    ] {
        let told = call(&["fdbrestore", "start", words[0], words[1]]);
        assert_eq!(told.outcome, Err(Exit::Failure), "{words:?}");
        assert_eq!(told.complained, format!("{reason}{teaser}"), "{words:?}");
    }
    let both = call(&["fdbrestore", "start", "--user-data", "--system-metadata"]);
    assert_eq!(both.outcome, Err(Exit::Failure));
    let proxy = call(&["fdbrestore", "start", "--proxy", "nowhere"]);
    let reason = "ERROR: Proxy format should be either IP:port or host:port\n";
    assert_eq!(proxy.complained, reason);
}

#[test]
fn explains_itself() {
    let nothing = call(&["fdbdr"]);
    assert_eq!(nothing.outcome, Err(Exit::Failure));
    assert_eq!(
        nothing.said,
        manual().usage(Program::Replica, Audience::Everyone)
    );
    let help = call(&["fdbbackup", "start", "--dev-help", "--bogus"]);
    assert_eq!(help.outcome, Err(Exit::Success));
    assert!(help.said.contains("--deep"));
    let version = call(&["fdbbackup", "-v"]);
    let details = "FoundationDB 7.3 (v7.3.63)\nsource version abc\nprotocol fdb\n";
    assert_eq!(version.said, details);
    let places = [
        "{package}",
        "{urls}",
        "{tls}",
        "{time_format}",
        "{interval}",
    ];
    for program in Program::EVERY {
        let usage = manual().usage(program, Audience::Developers);
        assert!(places.iter().all(|place| !usage.contains(place)));
    }
    let stranger = call(&["fdbcli", "--help"]);
    assert_eq!(stranger.outcome, Err(Exit::Failure));
}

#[test]
fn chooses_ranges() {
    let screen = Screen::default();
    let chosen = |words: &[&str]| {
        let errand = accepted(words);
        errand.settings.ranges(errand.program, &screen)
    };
    let everything = chosen(&["fdbbackup", "start"]).unwrap();
    assert_eq!(everything.len(), 5);
    assert_eq!(everything[0], range(b"", b"\xff"));
    let restored = chosen(&["fdbrestore", "start", "--user-data"]).unwrap();
    assert_eq!(restored, [range(b"", b"\xff")]);
    let system = chosen(&["fdbrestore", "start", "--system-metadata"]).unwrap();
    assert_eq!(system, everything[1..]);
    assert_eq!(chosen(&["fastrestore_tool", "start"]), Ok(vec![]));
    assert!(chosen(&["fastrestore_tool", "start", "--user-data"]).is_err());
    assert!(chosen(&["fdbrestore", "start", "--user-data", "-k", "a"]).is_err());
}
