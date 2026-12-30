use std::{
    env, fs,
    net::TcpListener,
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    rc::Rc,
};

use crustacean_core::address::{Address, Contact};
use crustacean_knobs::book::Knobs;
use crustacean_native_database::{
    database::{NativeDatabase, Preferences},
    record::Record,
};
use crustacean_native_network::station::{Native, NativeNetwork};
use crustacean_reactor::{
    journal::Journal,
    reactor::{Pace, Reactor},
};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
};
use crustacean_tls::settings::Settings;
use crustacean_transport::station::Role;

const ON_A_FULL_DISK: [&str; 4] = [
    "--knob_min_available_space",
    "1000000",
    "--knob_min_available_space_ratio",
    "0.0001",
];

pub struct Town {
    folder: PathBuf,
    ports: Vec<u16>,
    servers: Vec<Child>,
}

struct Alarms;

impl Journal for Alarms {
    fn notices(&self, severity: Severity) -> bool {
        matches!(severity, Severity::Alarm | Severity::Error)
            || env::var("CRUSTACEAN_EVENTS").is_ok()
    }

    fn write(&self, _time: f64, event: Event) {
        if self.notices(event.severity) {
            println!("{event:?}");
        }
    }

    fn flush(&self, _time: f64) {}
}

fn program(name: &str) -> String {
    env::var(name).unwrap()
}

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

fn nowhere() -> Contact {
    Contact {
        primary: "127.0.0.1:1".parse::<Address>().unwrap(),
        secondary: None,
    }
}

fn serve(folder: &Path, port: u16) -> Child {
    Command::new(program("CRUSTACEAN_REFERENCE_SERVER"))
        .current_dir(folder)
        .args(["-p", &format!("127.0.0.1:{port}"), "-C", "fdb.cluster"])
        .args(["-d", &format!("data-{port}"), "-L", "."])
        .args(["-i", &format!("machine{port}")])
        .args(ON_A_FULL_DISK)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap()
}

impl Town {
    pub fn found() -> Self {
        Self::of(1, "single")
    }

    pub fn of(processes: usize, redundancy: &str) -> Self {
        let ports: Vec<u16> = (0..processes).map(|_| free_port()).collect();
        let first = ports[0];
        let folder = env::temp_dir().join(format!("crustacean-client-{first}"));
        fs::create_dir_all(&folder).unwrap();
        let connection = format!("town:hall@127.0.0.1:{first}");
        fs::write(folder.join("fdb.cluster"), connection).unwrap();
        let servers = ports.iter().map(|port| serve(&folder, *port)).collect();
        let town = Self {
            folder,
            ports,
            servers,
        };
        let created = town.console(&format!("configure new {redundancy} memory"));
        assert!(created.contains("Database created"), "{created}");
        town
    }

    pub fn ports(&self) -> &[u16] {
        &self.ports
    }

    pub fn stop(&mut self, process: usize) {
        self.servers[process].kill().unwrap();
        self.servers[process].wait().unwrap();
    }

    pub fn resume(&mut self, process: usize) {
        self.servers[process] = serve(&self.folder, self.ports[process]);
    }

    pub fn copy_of_file(&self) -> PathBuf {
        let copy = self.folder.join("client.cluster");
        fs::copy(self.file(), &copy).unwrap();
        copy
    }

    pub fn file(&self) -> PathBuf {
        self.folder.join("fdb.cluster")
    }

    pub fn console(&self, commands: &str) -> String {
        let Output { stdout, stderr, .. } = Command::new(program("CRUSTACEAN_REFERENCE_CONSOLE"))
            .current_dir(&self.folder)
            .args(["-C", "fdb.cluster", "--timeout", "60", "--exec", commands])
            .output()
            .unwrap();
        String::from_utf8([stdout, stderr].concat()).unwrap()
    }

    pub fn visitor(&self) -> Visitor {
        self.visitor_with(self.file())
    }

    pub fn visitor_with(&self, file: PathBuf) -> Visitor {
        Visitor {
            file,
            api_version: Preferences::default().api_version,
        }
    }

    pub fn visitor_of(&self, api_version: i32) -> Visitor {
        Visitor {
            file: self.file(),
            api_version,
        }
    }

    pub fn visit(&self, work: impl AsyncFnOnce(NativeDatabase) -> Result<(), Fault> + 'static) {
        self.visitor().visit(work);
    }
}

pub struct Visitor {
    file: PathBuf,
    api_version: i32,
}

impl Visitor {
    pub fn visit(&self, work: impl AsyncFnOnce(NativeDatabase) -> Result<(), Fault> + 'static) {
        let reactor = Reactor::new(Pace::default(), Alarms).unwrap();
        let network: NativeNetwork = Native::open(
            reactor.clone(),
            Role::Client,
            nowhere(),
            &Knobs::default(),
            Settings::default(),
        );
        let record = Rc::new(Record::open(self.file.clone()).unwrap());
        let preferences = Preferences {
            api_version: self.api_version,
            ..Preferences::default()
        };
        let database = NativeDatabase::with(&network, record, preferences);
        let visited = database.clone();
        let outcome = reactor
            .block_on(async move { work(visited).await })
            .unwrap();
        database.close();
        network.station().close();
        outcome.unwrap();
    }
}

impl Drop for Town {
    fn drop(&mut self) {
        self.servers.iter_mut().for_each(|server| {
            server.kill().unwrap_or_default();
            server.wait().map(drop).unwrap_or_default();
        });
        if env::var("CRUSTACEAN_KEEP").is_err() {
            fs::remove_dir_all(&self.folder).unwrap_or_default();
        }
    }
}
