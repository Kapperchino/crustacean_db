use std::{
    env, fs,
    net::TcpListener,
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    thread,
    time::Duration,
};

const ON_A_FULL_DISK: [&str; 4] = [
    "--knob_min_available_space",
    "1000000",
    "--knob_min_available_space_ratio",
    "0.0001",
];

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Native,
    Original,
    Server,
}

struct Member {
    kind: Kind,
    port: u16,
    process: Child,
}

struct Town {
    folder: PathBuf,
    members: Vec<Member>,
}

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

fn program(name: &str) -> String {
    env::var(name).unwrap()
}

fn place(port: u16) -> String {
    format!("127.0.0.1:{port}")
}

impl Kind {
    fn class(self) -> &'static str {
        match self {
            Self::Native | Self::Original => "coordinator",
            Self::Server => "unset",
        }
    }

    fn start(self, folder: &Path, port: u16) -> Child {
        let data = format!("data-{port}");
        let mut command = match self {
            Self::Native => {
                let mut command = Command::new(env!("CARGO_BIN_EXE_crustacean-coordinator"));
                command.args(["fdb.cluster", &place(port), &data]);
                command
            }
            Self::Original | Self::Server => {
                let mut command = Command::new(program("CRUSTACEAN_REFERENCE_SERVER"));
                command.args(["-p", &place(port), "-C", "fdb.cluster"]);
                command.args(["-d", &data, "-L", "."]);
                command.args(["-c", self.class()]);
                command.args(ON_A_FULL_DISK);
                command
            }
        };
        command
            .current_dir(folder)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap()
    }
}

impl Town {
    fn found(coordinators: &[Kind], servers: usize) -> Self {
        let kinds = coordinators.iter().copied();
        let others = (0..servers).map(|_| Kind::Server);
        let kinds: Vec<Kind> = kinds.chain(others).collect();
        let ports: Vec<u16> = kinds.iter().map(|_| free_port()).collect();
        let folder = env::temp_dir().join(format!("crustacean-town-{}", ports[0]));
        fs::create_dir_all(&folder).unwrap();
        let first = ports[..coordinators.len()].iter().map(|port| place(*port));
        let connection = format!("town:hall@{}", first.collect::<Vec<_>>().join(","));
        fs::write(folder.join("fdb.cluster"), connection).unwrap();
        let members = kinds.into_iter().zip(ports).map(|(kind, port)| Member {
            kind,
            port,
            process: kind.start(&folder, port),
        });
        let town = Self {
            members: members.collect(),
            folder,
        };
        let created = town.console("configure new single memory");
        assert!(created.contains("Database created"), "{created}");
        town
    }

    fn console(&self, commands: &str) -> String {
        self.console_within(40, commands)
    }

    fn console_within(&self, seconds: u32, commands: &str) -> String {
        let Output { stdout, stderr, .. } = Command::new(program("CRUSTACEAN_REFERENCE_CONSOLE"))
            .current_dir(&self.folder)
            .args(["-C", "fdb.cluster", "--timeout", &seconds.to_string()])
            .args(["--exec", commands])
            .output()
            .unwrap();
        String::from_utf8([stdout, stderr].concat()).unwrap()
    }

    fn stop(&mut self, member: usize) {
        self.members[member].process.kill().unwrap();
        self.members[member].process.wait().unwrap();
    }

    fn resume(&mut self, member: usize) {
        let Member { kind, port, .. } = self.members[member];
        self.members[member].process = kind.start(&self.folder, port);
    }

    fn keeps(&self, key: &str, value: &str) {
        let stored = self.console(&format!("writemode on; set {key} {value}; get {key}"));
        let expected = format!("`{key}' is `{value}'");
        assert!(stored.contains(&expected), "{stored}");
    }

    fn turns(&self, value: u32) {
        let knob = format!("begin; setknob max_metric_size {value}; commit change");
        let turned = self.console(&knob);
        assert!(turned.contains("Committed"), "{turned}");
        self.shows(value);
    }

    fn shows(&self, value: u32) {
        let shown = self.console("getknob max_metric_size");
        let expected = format!("`max_metric_size' is `{value}'");
        assert!(shown.contains(&expected), "{shown}");
    }
}

impl Drop for Town {
    fn drop(&mut self) {
        self.members.iter_mut().for_each(|member| {
            member.process.kill().unwrap_or_default();
            member.process.wait().map(drop).unwrap_or_default();
        });
        if env::var("CRUSTACEAN_KEEP").is_err() {
            fs::remove_dir_all(&self.folder).unwrap_or_default();
        }
    }
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn an_original_cluster_lives_with_a_native_coordinator() {
    let mut town = Town::found(&[Kind::Native], 1);
    town.keeps("hello", "world");
    town.turns(1_000);
    town.stop(0);
    thread::sleep(Duration::from_secs(2));
    town.resume(0);
    town.shows(1_000);
    town.keeps("hello", "again");
    town.stop(1);
    town.resume(1);
    town.keeps("hello", "still");
    town.turns(2_000);
}

fn contents(town: &Town) -> String {
    let rows = town.console("getrange row row~ 100");
    let settings = town.console("option on READ_SYSTEM_KEYS; getrange \\xff/conf/ \\xff/conf0 100");
    let knob = town.console("getknob max_metric_size");
    [rows, settings, knob].concat()
}

fn restarts_of(coordinator: Kind) -> Vec<String> {
    let mut town = Town::found(&[coordinator], 2);
    let rows: String = (10..30)
        .map(|row| format!("; set row{row} value{row}"))
        .collect();
    town.console(&format!("writemode on{rows}"));
    let configured = town.console("configure logs=2 commit_proxies=2 perpetual_storage_wiggle=0");
    town.turns(1_000);
    let before = contents(&town);
    town.stop(0);
    let silent = town.console_within(5, "get row10");
    town.resume(0);
    let after_restart = contents(&town);
    town.keeps("later", "written");
    (0..3).for_each(|member| town.stop(member));
    (0..3).for_each(|member| town.resume(member));
    let after_everything = contents(&town);
    let later = town.console("get later");
    town.keeps("later", "changed");
    assert!(before.contains("`row29' is `value29'"), "{before}");
    assert!(before.contains("`\\xff/conf/logs' is `2'"), "{before}");
    assert!(before.contains("`max_metric_size' is `1000'"), "{before}");
    assert_eq!(before, after_restart);
    assert_eq!(before, after_everything);
    vec![configured, before, silent, later]
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn data_and_configuration_survive_a_restart_of_the_coordinator() {
    assert_eq!(restarts_of(Kind::Native), restarts_of(Kind::Original));
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_majority_of_native_coordinators_is_enough() {
    let mut town = Town::found(&[Kind::Native; 3], 1);
    town.turns(1_000);
    town.stop(1);
    town.keeps("hello", "world");
    town.turns(2_000);
    town.resume(1);
    town.stop(0);
    town.keeps("hello", "again");
    town.shows(2_000);
    town.turns(3_000);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn coordination_moves_between_native_and_original_coordinators() {
    for (from, to) in [
        (Kind::Native, Kind::Original),
        (Kind::Original, Kind::Native),
    ] {
        let mut town = Town::found(&[from], 1);
        town.turns(1_000);
        let port = free_port();
        let process = to.start(&town.folder, port);
        town.members.push(Member {
            kind: to,
            port,
            process,
        });
        let moved = town.console(&format!("coordinators {}", place(port)));
        assert!(moved.contains("Coordination state changed"), "{moved}");
        town.keeps("hello", "world");
        town.shows(1_000);
        town.stop(0);
        town.keeps("hello", "again");
        town.turns(2_000);
    }
}
