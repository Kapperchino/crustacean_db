use std::{
    cell::RefCell,
    path::PathBuf,
    rc::Rc,
    sync::Mutex,
    time::{SystemTime, UNIX_EPOCH},
};

use crustacean_core::address::Address;
use crustacean_event_log::{
    format::Format,
    log::{EventLog, Settings as LogSettings},
};
use crustacean_native_client::client_settings::{
    Aspect, Cluster as Acquaintance, Setting, TraceLog, TraceStep,
};
use crustacean_native_database::client_log::{Client, DESCRIPTION, Rank, own_address};
use crustacean_native_network::cluster::Cluster;
use crustacean_reactor::journal::Journal;
use crustacean_runtime::event::{Event, Severity};

use crate::{convert::lock, network};

const ROLL: usize = 10 << 20;
const LIMIT: u64 = 100 << 20;
const REAL_TIME: &[u8] = b"realtime";

static SETTINGS: Mutex<Settings> = Mutex::new(Settings::new());
static EARLY: Mutex<Option<Notebook>> = Mutex::new(None);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Clock {
    SinceStart,
    RealTime,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Opening {
    WithDatabase,
    AtSetup,
}

#[derive(Clone)]
struct Settings {
    directory: Option<PathBuf>,
    group: Option<String>,
    format: Format,
    identifier: Option<String>,
    partial_suffix: String,
    roll_bytes: usize,
    most_bytes: u64,
    clock: Clock,
    opening: Opening,
    rank: Rank,
}

struct Notebook {
    log: EventLog,
    clock: Clock,
}

pub fn configure(setting: &Setting<'_>) {
    lock(&SETTINGS).apply(setting);
}

impl Settings {
    const fn new() -> Self {
        Self {
            directory: None,
            group: None,
            format: Format::Xml,
            identifier: None,
            partial_suffix: String::new(),
            roll_bytes: ROLL,
            most_bytes: LIMIT,
            clock: Clock::SinceStart,
            opening: Opening::WithDatabase,
            rank: Rank::Primary,
        }
    }

    fn apply(&mut self, setting: &Setting<'_>) {
        let text = || String::from_utf8_lossy(setting.text).into_owned();
        match setting.aspect {
            Aspect::TraceDirectory => {
                self.directory = Some(match setting.text {
                    b"" => PathBuf::from("."),
                    _ => PathBuf::from(text()),
                });
            }
            Aspect::TraceLogGroup => self.group = Some(text()),
            Aspect::TraceFormat => self.format = text().parse().unwrap_or(self.format),
            Aspect::TraceIdentifier => self.identifier = Some(text()).filter(|it| !it.is_empty()),
            Aspect::TraceSuffix => self.partial_suffix = text(),
            Aspect::TraceRollSize => self.roll_bytes = setting.number as usize,
            Aspect::TraceLogsSize => self.most_bytes = setting.number as u64,
            Aspect::TraceClock => {
                self.clock = match setting.text.eq_ignore_ascii_case(REAL_TIME) {
                    true => Clock::RealTime,
                    false => Clock::SinceStart,
                }
            }
            Aspect::TraceFromSetup => self.opening = Opening::AtSetup,
            Aspect::SecondaryClient => self.rank = Rank::External,
            _ => {}
        }
    }

    fn open(&self, address: Option<Address>) -> Option<Notebook> {
        let directory = self.directory.clone()?;
        let opened = EventLog::open(LogSettings {
            directory,
            base: "trace".to_owned(),
            address,
            identifier: self.identifier.clone(),
            group: self.group.clone().unwrap_or_else(|| "default".to_owned()),
            format: self.format,
            least_severity: Severity::Info,
            roll_bytes: self.roll_bytes,
            most_bytes: self.most_bytes,
            partial_suffix: self.partial_suffix.clone(),
        });
        let log = opened
            .inspect_err(|error| eprintln!("could not open the trace log: {error}"))
            .ok()?;
        let client = Client {
            rank: self.rank,
            api_version: network::api_version(),
        };
        log.annotate_all(DESCRIPTION, client.description());
        Some(Notebook {
            log,
            clock: self.clock,
        })
    }
}

impl Notebook {
    fn time(&self, since_start: f64) -> f64 {
        match self.clock {
            Clock::SinceStart => since_start,
            Clock::RealTime => real_time(),
        }
    }
}

fn real_time() -> f64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.unwrap_or_default().as_secs_f64()
}

fn client() -> Client {
    Client {
        rank: lock(&SETTINGS).rank,
        api_version: network::api_version(),
    }
}

pub fn set_up() {
    let settings = lock(&SETTINGS).clone();
    let notebook = match settings.opening {
        Opening::AtSetup => settings.open(None),
        Opening::WithDatabase => None,
    };
    notebook.iter().for_each(|Notebook { log, .. }| {
        log.write(real_time(), client().started());
        log.flush(real_time());
    });
    *lock(&EARLY) = notebook;
}

pub fn give_up() {
    let notebook = lock(&EARLY).take();
    drop(notebook);
}

#[derive(Clone)]
pub struct Diary(Rc<RefCell<Option<Notebook>>>);

impl Diary {
    pub fn taken_over() -> Self {
        Self(Rc::new(RefCell::new(lock(&EARLY).take())))
    }

    fn log(&self, settings: &Settings) -> TraceLog {
        let notebook = self.0.borrow();
        let is_located = notebook.as_ref().map(|it| it.log.address().is_some());
        match (&settings.directory, is_located) {
            (None, _) => TraceLog::Unwanted,
            (Some(_), None) => TraceLog::Closed,
            (Some(_), Some(false)) => TraceLog::WithoutAddress,
            (Some(_), Some(true)) => TraceLog::Complete,
        }
    }

    pub fn begin(&self, cluster: &Cluster) -> Option<Event> {
        let settings = lock(&SETTINGS).clone();
        match TraceStep::next(self.log(&settings), Acquaintance::Known) {
            TraceStep::Nothing => None,
            TraceStep::AddAddress => {
                let address = own_address(cluster);
                self.0.borrow().iter().for_each(|it| it.log.locate(address));
                Some(client().started())
            }
            TraceStep::Open => {
                self.0.replace(settings.open(Some(own_address(cluster))));
                Some(client().started())
            }
        }
    }

    pub fn join(&self, group: &str) {
        self.0.borrow().iter().for_each(|it| it.log.join(group));
    }

    pub fn finish(&self) {
        let notebook = self.0.take();
        drop(notebook);
    }
}

impl Journal for Diary {
    fn notices(&self, severity: Severity) -> bool {
        let notebook = self.0.borrow();
        notebook.as_ref().is_some_and(|it| it.log.notices(severity))
    }

    fn write(&self, time: f64, event: Event) {
        if let Some(notebook) = self.0.borrow().as_ref() {
            notebook.log.write(notebook.time(time), event);
        }
    }

    fn flush(&self, time: f64) {
        if let Some(notebook) = self.0.borrow().as_ref() {
            notebook.log.flush(notebook.time(time));
        }
    }
}
