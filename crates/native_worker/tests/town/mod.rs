#![allow(dead_code)]

use std::{
    collections::{BTreeMap, BTreeSet},
    env, fs,
    net::TcpListener,
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Output, Stdio},
    thread,
    time::{Duration, Instant},
};

use serde_json::Value;

const STEP: Duration = Duration::from_millis(250);
const SCARCE_DISK: [&str; 4] = [
    "--knob_min_available_space_ratio",
    "0.0001",
    "--knob_min_available_space",
    "1000000",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Program {
    Native,
    Original,
}

pub struct Member {
    pub program: Program,
    pub class: &'static str,
    pub port: u16,
    pub knobs: Vec<String>,
    process: Child,
}

pub struct Town {
    pub folder: PathBuf,
    pub members: Vec<Member>,
}

pub type Event = BTreeMap<String, String>;

const PORTS: std::ops::Range<u16> = 12_000..47_000;

pub fn free_port() -> u16 {
    let mut candidates = std::iter::repeat_with(|| fastrand::u16(PORTS));
    let is_free = |port: &u16| TcpListener::bind(("127.0.0.1", *port)).is_ok();
    candidates.find(is_free).unwrap()
}

fn program(name: &str) -> String {
    env::var(name).unwrap()
}

pub fn place(port: u16) -> String {
    let manner = match env::var("FDB_TLS_CERTIFICATE_FILE") {
        Ok(_) => ":tls",
        Err(_) => "",
    };
    format!("127.0.0.1:{port}{manner}")
}

fn unescaped(text: &str) -> String {
    text.replace("&quot;", "\"")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&amp;", "&")
}

fn parsed(line: &str) -> Option<Event> {
    let fields = line.trim().strip_prefix("<Event ")?.strip_suffix("/>")?;
    let parts = fields.split("\" ");
    let fields = parts.filter_map(|part| part.split_once('='));
    let fields = fields.map(|(name, value)| (name, value.trim_matches('"')));
    Some(
        fields
            .map(|(name, value)| (name.trim().to_owned(), unescaped(value)))
            .collect(),
    )
}

pub fn eventually<T>(seconds: u64, what: &str, mut attempt: impl FnMut() -> Option<T>) -> T {
    let began = Instant::now();
    let mut found = attempt();
    while found.is_none() {
        assert!(began.elapsed().as_secs() < seconds, "waited for {what}");
        thread::sleep(STEP);
        found = attempt();
    }
    found.unwrap()
}

pub fn eventually_seen<S: std::fmt::Debug, T>(
    seconds: u64,
    what: &str,
    mut look: impl FnMut() -> S,
    judge: impl Fn(S) -> Result<T, S>,
) -> T {
    let began = Instant::now();
    let mut found = judge(look());
    while let Err(seen) = &found {
        let is_late = began.elapsed().as_secs() >= seconds;
        assert!(!is_late, "waited for {what}, last seen: {seen:?}");
        thread::sleep(STEP);
        found = judge(look());
    }
    found.unwrap_or_else(|_| unreachable!())
}

impl Program {
    fn assurances(self, class: &str) -> &'static [&'static str] {
        match self {
            Self::Native => match class {
                "coordinator" => &[],
                "cluster_controller" => {
                    &["--elsewhere", "unset", "--unproven-controller", "elections"]
                }
                "master" => &["--elsewhere", "data_distributor"],
                "data_distributor" => &["--elsewhere", "unset", "--unproven-distributor", "move"],
                "storage" => &[
                    "--elsewhere",
                    "stateless,log,unset",
                    "--unproven-storage",
                    "redwood",
                ],
                _ => &["--elsewhere", "unset"],
            },
            Self::Original => &[],
        }
    }

    fn start(self, folder: &Path, port: u16, class: &str, knobs: &[String]) -> Child {
        let path = match self {
            Self::Native => env!("CARGO_BIN_EXE_crustacean-worker").to_owned(),
            Self::Original => program("CRUSTACEAN_REFERENCE_SERVER"),
        };
        let cluster_file = folder.join(format!("cluster-{port}"));
        if !cluster_file.exists() {
            fs::copy(folder.join("fdb.cluster"), &cluster_file).unwrap();
        }
        let output = fs::File::create(folder.join(format!("output-{port}"))).unwrap();
        Command::new(path)
            .current_dir(folder)
            .args(["-p", &place(port), "-d", &format!("data-{port}")])
            .args(["-C", &format!("cluster-{port}"), "-L", ".", "-c", class])
            .args(SCARCE_DISK)
            .args(self.assurances(class))
            .args(knobs)
            .stdout(output.try_clone().unwrap())
            .stderr(output)
            .stdin(Stdio::null())
            .spawn()
            .unwrap()
    }
}

impl Town {
    pub fn found(classes: &[&'static str]) -> Self {
        Self::found_with(classes, &[])
    }

    pub fn found_with(classes: &[&'static str], knobs: &[&str]) -> Self {
        Self::configured(classes, knobs, "single memory")
    }

    pub fn configured(classes: &[&'static str], knobs: &[&str], configuration: &str) -> Self {
        let mut town = Self::gathering(classes[0], knobs);
        classes[1..].iter().for_each(|class| {
            town.join(Program::Original, class);
        });
        town.create(configuration);
        town
    }

    pub fn create(&self, configuration: &str) {
        let created = self.console(&format!("configure new {configuration}"));
        assert!(created.contains("Database created"), "{created}");
    }

    pub fn gathering(class: &'static str, knobs: &[&str]) -> Self {
        let port = free_port();
        let folder = env::temp_dir().join(format!("crustacean-roles-{port}"));
        fs::create_dir_all(&folder).unwrap();
        let connection = format!("town:hall@{}", place(port));
        fs::write(folder.join("fdb.cluster"), connection).unwrap();
        let mut town = Self {
            folder,
            members: Vec::new(),
        };
        town.settle(Program::Original, class, port, knobs);
        town
    }

    fn settle(&mut self, program: Program, class: &'static str, port: u16, knobs: &[&str]) {
        let knobs: Vec<String> = knobs.iter().map(|knob| knob.to_string()).collect();
        self.members.push(Member {
            process: program.start(&self.folder, port, class, &knobs),
            program,
            class,
            port,
            knobs,
        });
    }

    pub fn join_at(&mut self, program: Program, class: &'static str, port: u16) -> usize {
        self.settle(program, class, port, &[]);
        self.members.len() - 1
    }

    pub fn join_at_with(
        &mut self,
        program: Program,
        class: &'static str,
        port: u16,
        knobs: &[&str],
    ) -> usize {
        self.settle(program, class, port, knobs);
        self.members.len() - 1
    }

    pub fn join(&mut self, program: Program, class: &'static str) -> usize {
        self.join_with(program, class, &[])
    }

    pub fn join_with(&mut self, program: Program, class: &'static str, knobs: &[&str]) -> usize {
        self.settle(program, class, free_port(), knobs);
        self.members.len() - 1
    }

    pub fn console(&self, commands: &str) -> String {
        let Output { stdout, stderr, .. } = Command::new(program("CRUSTACEAN_REFERENCE_CONSOLE"))
            .current_dir(&self.folder)
            .args(["-C", "fdb.cluster", "--timeout", "60", "--exec", commands])
            .output()
            .unwrap();
        String::from_utf8([stdout, stderr].concat()).unwrap()
    }

    pub fn status(&self) -> Value {
        let text = self.console("status json");
        let document = text.find('{').map(|at| &text[at..]);
        serde_json::from_str(document.unwrap_or("null")).unwrap_or(Value::Null)
    }

    pub fn listed(&self, status: &Value, member: usize) -> Option<Value> {
        let place = place(self.members[member].port);
        let processes = status.pointer("/cluster/processes")?.as_object()?;
        let mut processes = processes.values();
        processes
            .find(|process| process["address"] == place.as_str())
            .cloned()
    }

    pub fn roles(&self, status: &Value, member: usize) -> BTreeSet<String> {
        let listed = self.listed(status, member);
        let roles = listed.and_then(|process| process["roles"].as_array().cloned());
        let names = roles.into_iter().flatten();
        names
            .filter_map(|role| role["role"].as_str().map(str::to_owned))
            .collect()
    }

    pub fn stop(&mut self, member: usize) {
        self.members[member].process.kill().unwrap();
        self.members[member].process.wait().unwrap();
    }

    pub fn twin(&self, change: impl FnOnce(&Path), programs: &[Program]) -> Self {
        let folder = env::temp_dir().join(format!("crustacean-twin-{}", free_port()));
        let copied = Command::new("cp")
            .args(["-Rc", &format!("{}/", self.folder.display())])
            .arg(&folder)
            .status();
        assert!(copied.unwrap().success());
        let files = fs::read_dir(&folder).unwrap().flatten();
        let traces = files.filter(|file| file.file_name().to_string_lossy().starts_with("trace."));
        traces.for_each(|trace| fs::remove_file(trace.path()).unwrap());
        change(&folder);
        let members = self.members.iter().zip(programs);
        let members = members.map(|(member, program)| Member {
            process: program.start(&folder, member.port, member.class, &member.knobs),
            program: *program,
            class: member.class,
            port: member.port,
            knobs: member.knobs.clone(),
        });
        let members = members.collect();
        Self { folder, members }
    }

    pub fn keep_copy(&self) -> PathBuf {
        let copy = self.folder.with_extension("copy");
        let copied = Command::new("cp")
            .args(["-Rc", &format!("{}/", self.folder.display())])
            .arg(&copy)
            .status();
        assert!(copied.unwrap().success());
        copy
    }

    pub fn go_back_to(&self, copy: &Path) {
        fs::remove_dir_all(&self.folder).unwrap();
        fs::rename(copy, &self.folder).unwrap();
    }

    pub fn strike(&mut self, members: &[usize]) {
        let processes = members
            .iter()
            .map(|member| self.process_id(*member).to_string());
        let struck = Command::new("kill").arg("-9").args(processes).status();
        assert!(struck.unwrap().success());
        members.iter().for_each(|member| {
            self.members[*member].process.wait().unwrap();
        });
    }

    pub fn resume(&mut self, member: usize) {
        let Member {
            program,
            class,
            port,
            ..
        } = self.members[member];
        let process = program.start(&self.folder, port, class, &self.members[member].knobs);
        self.members[member].process = process;
    }

    pub fn retune(&mut self, member: usize, knobs: &[&str]) {
        self.strike(&[member]);
        let knobs = knobs.iter().map(|knob| (*knob).to_owned());
        self.members[member].knobs.extend(knobs);
        self.resume(member);
    }

    pub fn signal(&self, member: usize, signal: &str) {
        let process = self.process_id(member).to_string();
        let sent = Command::new("kill").args([signal, &process]).status();
        assert!(sent.unwrap().success());
    }

    pub fn process_id(&self, member: usize) -> u32 {
        self.members[member].process.id()
    }

    pub fn resident_bytes(&self, member: usize) -> usize {
        let process = self.process_id(member).to_string();
        let told = Command::new("ps")
            .args(["-o", "rss=", "-p", &process])
            .output();
        let told = told.unwrap().stdout;
        let kilobytes: usize = String::from_utf8(told).unwrap().trim().parse().unwrap();
        kilobytes << 10
    }

    pub fn ended(&mut self, member: usize) -> Option<ExitStatus> {
        self.members[member].process.try_wait().unwrap()
    }

    pub fn output(&self, member: usize) -> String {
        let port = self.members[member].port;
        fs::read_to_string(self.folder.join(format!("output-{port}"))).unwrap()
    }

    pub fn events(&self, member: usize) -> Vec<Event> {
        let marked = format!(".{}.", self.members[member].port);
        let files = fs::read_dir(&self.folder).unwrap().flatten();
        let traces = files.map(|file| file.path()).filter(|path| {
            let name = path.file_name().unwrap().to_string_lossy();
            name.starts_with("trace.") && name.contains(&marked)
        });
        let mut traces: Vec<PathBuf> = traces.collect();
        traces.sort();
        let texts = traces.iter().map(|path| fs::read(path).unwrap());
        texts
            .flat_map(|text| {
                let text = String::from_utf8_lossy(&text).into_owned();
                text.lines().filter_map(parsed).collect::<Vec<_>>()
            })
            .collect()
    }

    pub fn events_of(&self, member: usize, kind: &str) -> Vec<Event> {
        let mut events = self.events(member);
        events.retain(|event| event.get("Type").is_some_and(|name| name == kind));
        events
    }

    pub fn trace(&self, member: usize) -> String {
        let marked = format!(".{}.", self.members[member].port);
        let files = fs::read_dir(&self.folder).unwrap().flatten();
        let traces = files.map(|file| file.path()).filter(|path| {
            let name = path.file_name().unwrap().to_string_lossy();
            name.starts_with("trace.") && name.contains(&marked)
        });
        let texts = traces.map(|path| fs::read(path).unwrap());
        String::from_utf8_lossy(&texts.collect::<Vec<_>>().concat()).into_owned()
    }

    pub fn mood(&self) -> String {
        let told = ["RkUpdate", "RkSSListFetchTimeout", "MasterRecoveryState"].map(|kind| {
            let members = 0..self.members.len();
            let latest = members.filter_map(|member| self.events_of(member, kind).pop());
            let latest = latest.max_by(|left, right| left["Time"].cmp(&right["Time"]));
            let details = ["Time", "TPSLimit", "Reason", "Status"].iter();
            let details = details.filter_map(|name| {
                let value = latest.as_ref()?.get(*name)?;
                Some(format!("{name}={value}"))
            });
            format!("{kind} {}", details.collect::<Vec<_>>().join(" "))
        });
        format!("{}, files in {}", told.join("; "), self.folder.display())
    }

    pub fn portrait(&mut self, member: usize) -> String {
        let ended = self.ended(member);
        let status = self.status();
        let messages = status.pointer("/cluster/messages").cloned();
        format!(
            "{:?} in {}: ended {ended:?}, said {:?}, listed as {:?}, cluster says {messages:?}",
            self.members[member].program,
            self.folder.display(),
            self.output(member),
            self.listed(&status, member),
        )
    }

    pub fn keeps(&self, key: &str, value: &str) {
        let stored = self.console(&format!("writemode on; set {key} {value}; get {key}"));
        let expected = format!("`{key}' is `{value}'");
        assert!(stored.contains(&expected), "{stored}");
    }
}

impl Drop for Town {
    fn drop(&mut self) {
        self.members.iter_mut().for_each(|member| {
            member.process.kill().unwrap_or_default();
            member.process.wait().map(drop).unwrap_or_default();
        });
        if env::var("CRUSTACEAN_KEEP").is_err() && !thread::panicking() {
            fs::remove_dir_all(&self.folder).unwrap_or_default();
        }
    }
}
