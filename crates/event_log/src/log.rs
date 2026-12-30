use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    io,
    path::PathBuf,
    process,
    time::{SystemTime, UNIX_EPOCH},
};

use crustacean_core::{address::Address, error::ErrorCode};
use crustacean_reactor::journal::Journal;
use crustacean_runtime::{
    event::{Detail, Event, Length, Repetition, Reporter, Severity},
    fault::{Fault, Origin},
};

use crate::{
    calendar::spelled as date,
    fields::{Field, Fields, spelled},
    format::Format,
    suppression::{Permission, Suppression},
    writer::{Place, Writer},
};

const LONGEST_FIELD: usize = 495;
const LONGEST_EVENT: usize = 4_000;

#[derive(Clone, Debug)]
pub struct Settings {
    pub directory: PathBuf,
    pub base: String,
    pub address: Option<Address>,
    pub identifier: Option<String>,
    pub group: String,
    pub format: Format,
    pub least_severity: Severity,
    pub roll_bytes: usize,
    pub most_bytes: u64,
    pub partial_suffix: String,
}

impl Settings {
    fn process(&self) -> String {
        let host = self.address.map_or("0.0.0.0".to_owned(), |address| {
            address.ip.to_string().replace(':', "_")
        });
        let own = match (&self.identifier, self.address) {
            (Some(identifier), _) => identifier.clone(),
            (None, Some(address)) => address.port.to_string(),
            (None, None) => process::id().to_string(),
        };
        format!("{}.{host}.{own}", self.base)
    }

    fn place(&self, unix_seconds: i64) -> Place {
        let marks: String = std::iter::repeat_with(fastrand::alphanumeric)
            .take(6)
            .collect();
        Place {
            directory: self.directory.clone(),
            process: self.process(),
            opening: format!("{unix_seconds}.{marks}"),
            partial_suffix: self.partial_suffix.clone(),
            most_bytes: self.most_bytes,
        }
    }
}

struct Limits {
    field: usize,
    event: usize,
}

impl From<Length> for Limits {
    fn from(length: Length) -> Self {
        let limit = |limit: i32| usize::try_from(limit).unwrap_or(usize::MAX);
        match length {
            Length::Usual => Self {
                field: LONGEST_FIELD,
                event: LONGEST_EVENT,
            },
            Length::UpTo(event) => Self {
                field: LONGEST_FIELD,
                event: limit(event),
            },
            Length::DetailsUpTo(field) => Self {
                field: limit(field),
                event: LONGEST_EVENT,
            },
            Length::AnyWithDetailsUpTo(field) => Self {
                field: match field {
                    0 => LONGEST_FIELD,
                    field => limit(field),
                },
                event: usize::MAX,
            },
            Length::LongDetails => Self {
                field: usize::MAX,
                event: LONGEST_EVENT,
            },
            Length::Unlimited => Self {
                field: usize::MAX,
                event: usize::MAX,
            },
        }
    }
}

fn level(severity: Severity) -> i64 {
    match severity {
        Severity::Verbose => 0,
        Severity::Sample => 1,
        Severity::Debug => 5,
        Severity::Info => 10,
        Severity::Warning => 20,
        Severity::Alarm => 30,
        Severity::Error => 40,
    }
}

fn quiet_seconds(repetition: Repetition) -> Option<f64> {
    match repetition {
        Repetition::Every => None,
        Repetition::TwicePerSecond => Some(0.5),
        Repetition::OncePerSecond => Some(1.0),
        Repetition::OncePerTwoSeconds => Some(2.0),
        Repetition::OncePerFiveSeconds => Some(5.0),
        Repetition::OncePerTenSeconds => Some(10.0),
        Repetition::OncePerThirtySeconds => Some(30.0),
        Repetition::OncePerMinute => Some(60.0),
        Repetition::OncePer(duration) => Some(duration.as_secs_f64()),
    }
}

fn error_kind(fault: Option<Fault>) -> &'static str {
    match fault.map(|fault| fault.code) {
        Some(ErrorCode::IO_ERROR | ErrorCode::IO_TIMEOUT) => "DiskIssue",
        _ => "Unset",
    }
}

#[derive(Clone, Copy)]
struct Moment {
    time: f64,
    unix_seconds: i64,
}

impl Moment {
    fn at(time: f64) -> Self {
        let since = SystemTime::now().duration_since(UNIX_EPOCH);
        Self {
            time,
            unix_seconds: since.map_or(0, |since| since.as_secs() as i64),
        }
    }
}

pub struct EventLog {
    settings: Settings,
    address: Cell<Option<Address>>,
    group: RefCell<String>,
    common: RefCell<BTreeMap<String, String>>,
    writer: Writer,
    thread: u64,
    waiting: RefCell<Vec<Fields>>,
    waiting_bytes: Cell<usize>,
    file_bytes: Cell<usize>,
    suppression: RefCell<Suppression>,
    latest: RefCell<BTreeMap<String, Fields>>,
    latest_error: RefCell<Option<Fields>>,
    roles: RefCell<BTreeMap<String, u32>>,
}

impl EventLog {
    pub fn open(settings: Settings) -> io::Result<Self> {
        let place = settings.place(Moment::at(0.0).unix_seconds);
        Ok(Self {
            writer: Writer::start(place, settings.format)?,
            address: Cell::new(settings.address),
            group: RefCell::new(settings.group.clone()),
            common: RefCell::default(),
            settings,
            thread: fastrand::u64(1..),
            waiting: RefCell::default(),
            waiting_bytes: Cell::default(),
            file_bytes: Cell::default(),
            suppression: RefCell::default(),
            latest: RefCell::default(),
            latest_error: RefCell::default(),
            roles: RefCell::default(),
        })
    }

    pub fn address(&self) -> Option<Address> {
        self.address.get()
    }

    pub fn locate(&self, address: Address) {
        self.address.set(Some(address));
    }

    pub fn join(&self, group: &str) {
        self.group.replace(group.to_owned());
    }

    pub fn annotate_all(&self, name: &str, value: String) {
        self.common.borrow_mut().insert(name.to_owned(), value);
    }

    pub fn add_role(&self, role: &str) {
        let mut roles = self.roles.borrow_mut();
        *roles.entry(role.to_owned()).or_default() += 1;
    }

    pub fn remove_role(&self, role: &str) {
        let mut roles = self.roles.borrow_mut();
        if let Some(count) = roles.get_mut(role) {
            *count -= 1;
        }
        roles.retain(|_, count| *count > 0);
    }

    pub fn latest(&self, topic: &str) -> Option<Fields> {
        self.latest.borrow().get(topic).cloned()
    }

    pub fn latest_error(&self) -> Option<Fields> {
        self.latest_error.borrow().clone()
    }

    pub fn forget(&self, prefix: &str) {
        let mut latest = self.latest.borrow_mut();
        latest.retain(|topic, _| !topic.starts_with(prefix));
    }

    fn permit(&self, moment: Moment, event: &Event) -> Permission {
        quiet_seconds(event.repetition).map_or(Permission::Written { skipped: 0 }, |seconds| {
            if self.suppression.borrow().is_full() {
                self.suppression.borrow_mut().clear();
                let cleared = Event::new(Severity::Alarm, c"ClearingTraceSuppressionMap");
                self.record(moment, cleared.unnamed(), 0);
            }
            let kind = event.kind.to_string_lossy();
            let mut suppression = self.suppression.borrow_mut();
            suppression.ask(&kind, moment.time, seconds)
        })
    }

    fn head(&self, moment: Moment, event: &Event, severity: Severity) -> Fields {
        let mut fields = Fields::default();
        fields.add("Severity", level(severity).to_string());
        if severity == Severity::Error {
            fields.add("ErrorKind", error_kind(event.fault));
        }
        fields.add("Time", format!("{:.6}", moment.time));
        fields.add("DateTime", date(moment.unix_seconds));
        let named = event.name.as_deref().unwrap_or(event.kind);
        fields.add("Type", named.to_string_lossy());
        let reporter = match event.reporter {
            Reporter::Entity([first, _]) => first,
            Reporter::Host | Reporter::Nobody => 0,
        };
        fields.add("ID", format!("{reporter:016x}"));
        fields
    }

    fn describe(&self, moment: Moment, event: &Event, skipped: i64) -> Fields {
        let is_injected = event
            .fault
            .is_some_and(|fault| fault.origin == Origin::Injected);
        let severity = match event.severity {
            Severity::Error if is_injected => Severity::Alarm,
            severity => severity,
        };
        let limits = Limits::from(event.length);
        let detail = |(place, detail): (usize, &Detail)| {
            let value = spelled(&detail.value);
            let longest = match place < event.limited_from {
                true => LONGEST_FIELD,
                false => limits.field,
            };
            Field {
                name: detail.name.to_string_lossy().into_owned(),
                value: match value.len() > longest {
                    true => format!("{}...", &value[..longest]),
                    false => value,
                },
            }
        };
        let details: Vec<Field> = event.details.iter().enumerate().map(detail).collect();
        let (before, after) = details.split_at(event.preceding);
        let mut fields = self.head(moment, event, severity);
        let mut add = |field: Field| fields.add(field.name, field.value);
        before.iter().cloned().for_each(&mut add);
        event.fault.iter().for_each(|fault| {
            if is_injected {
                fields.add("ErrorIsInjectedFault", "1");
            }
            fields.add("Error", fault.code.name());
            fields.add("ErrorDescription", fault.code.description());
            fields.add("ErrorCode", fault.code.0.to_string());
        });
        if quiet_seconds(event.repetition).is_some() {
            fields.add("SuppressedEventCount", skipped.to_string());
        }
        let mut add = |field: Field| fields.add(field.name, field.value);
        after.iter().cloned().for_each(&mut add);
        fields.add("ThreadID", self.thread.to_string());
        fields
    }

    fn annotate(&self, mut fields: Fields) -> Fields {
        if let Some(address) = self.address.get() {
            let machine = format!("{}:{}", address.ip, address.port);
            fields.add("Machine", machine);
        }
        fields.add("LogGroup", self.group.borrow().clone());
        let roles = self.roles.borrow();
        if !roles.is_empty() {
            let roles: Vec<&str> = roles.keys().map(String::as_str).collect();
            fields.add("Roles", roles.join(","));
        }
        let common = self.common.borrow();
        common
            .iter()
            .for_each(|(name, value)| fields.add(name, value.clone()));
        fields
    }

    fn record(&self, moment: Moment, event: Event, skipped: i64) {
        let fields = self.describe(moment, &event, skipped);
        match fields.bytes() > Limits::from(event.length).event {
            true => {
                let start: String = fields.to_string().chars().take(300).collect();
                let overflow = Event::new(Severity::Alarm, c"TraceEventOverflow")
                    .unnamed()
                    .limited_to(Length::UpTo(1_000))
                    .detail(c"TraceFirstBytes", start);
                self.record(moment, overflow, 0);
            }
            false => {
                let fields = self.annotate(fields);
                if event.severity == Severity::Error {
                    self.latest_error.replace(Some(fields.clone()));
                }
                self.keep(fields, event.topic);
            }
        }
    }

    fn keep(&self, mut fields: Fields, topic: Option<String>) {
        if let Some(topic) = topic {
            fields.add("TrackLatestType", "Original");
            self.latest.borrow_mut().insert(topic, fields.clone());
        }
        self.enqueue(fields);
    }

    fn enqueue(&self, fields: Fields) {
        let bytes = self.waiting_bytes.get() + fields.bytes();
        self.waiting_bytes.set(bytes);
        self.waiting.borrow_mut().push(fields);
    }

    pub fn settle(&self) {
        self.writer.settle();
    }

    pub fn close(&self) {
        let waiting = self.waiting.take();
        let format = self.settings.format;
        let lines: String = waiting.iter().map(|fields| format.line(fields)).collect();
        self.writer.write(lines);
        self.writer.close();
    }
}

fn repeated(fields: &Fields, moment: Moment) -> Fields {
    let mut repeated = Fields::default();
    fields.iter().for_each(|Field { name, value }| {
        let now = match name.as_str() {
            "Time" => Some(("OriginalTime", format!("{:.6}", moment.time))),
            "DateTime" => Some(("OriginalDateTime", date(moment.unix_seconds))),
            _ => None,
        };
        match (now, name.as_str()) {
            (Some((original, now)), _) => {
                repeated.add(name, now);
                repeated.add(original, value);
            }
            (None, "TrackLatestType") => repeated.add(name, "Rolled"),
            (None, _) => repeated.add(name, value),
        }
    });
    repeated
}

impl Journal for EventLog {
    fn notices(&self, severity: Severity) -> bool {
        level(severity) >= level(self.settings.least_severity)
    }

    fn write(&self, time: f64, event: Event) {
        let moment = Moment::at(time);
        if self.notices(event.severity)
            && let Permission::Written { skipped } = self.permit(moment, &event)
        {
            self.record(moment, event, skipped);
        }
    }

    fn flush(&self, time: f64) {
        let waiting = self.waiting.take();
        let bytes = self.waiting_bytes.take() + self.file_bytes.get();
        if !waiting.is_empty() {
            let format = self.settings.format;
            let lines: String = waiting.iter().map(|fields| format.line(fields)).collect();
            self.writer.write(lines);
            self.file_bytes.set(bytes);
        }
        if self.settings.roll_bytes > 0 && bytes > self.settings.roll_bytes {
            self.writer.roll();
            self.file_bytes.set(0);
            let latest = self.latest.borrow().clone();
            let moment = Moment::at(time);
            latest
                .values()
                .for_each(|fields| self.enqueue(repeated(fields, moment)));
        }
    }
}

impl Drop for EventLog {
    fn drop(&mut self) {
        self.close();
    }
}
