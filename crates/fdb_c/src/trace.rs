use std::{
    cell::RefCell,
    net::{Ipv4Addr, SocketAddr, UdpSocket},
    path::PathBuf,
    rc::Rc,
    sync::Mutex,
};

use bytes::Bytes;
use crustacean_core::{
    address::{Address, Ip, Origin},
    error::ErrorCode,
    hostname::Hostname,
};
use crustacean_event_log::{
    format::Format,
    log::{EventLog, Settings as LogSettings},
};
use crustacean_native_network::cluster::Cluster;
use crustacean_reactor::journal::Journal;
use crustacean_runtime::event::{Event, Severity};

use crate::{convert::lock, network};

const LONGEST_IDENTIFIER: usize = 50;
const ROLL: usize = 10 << 20;
const LIMIT: u64 = 100 << 20;

static SETTINGS: Mutex<Settings> = Mutex::new(Settings::new());

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Setting {
    Directory(Bytes),
    LogGroup(Bytes),
    Format(Format),
    Identifier(String),
    PartialSuffix(Bytes),
    RollBytes(i64),
    MostBytes(i64),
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
}

pub fn format(name: &[u8]) -> Result<Setting, ErrorCode> {
    let name = String::from_utf8_lossy(name);
    let format = name.parse().map(Setting::Format);
    format.map_err(|_| ErrorCode::INVALID_OPTION_VALUE)
}

pub fn identifier(name: &[u8]) -> Result<Setting, ErrorCode> {
    let is_plain = |byte: &u8| byte.is_ascii_alphanumeric() || *byte == b'_';
    std::str::from_utf8(name)
        .ok()
        .filter(|name| name.len() <= LONGEST_IDENTIFIER && name.as_bytes().iter().all(is_plain))
        .map(|name| Setting::Identifier(name.to_owned()))
        .ok_or(ErrorCode::INVALID_OPTION_VALUE)
}

pub fn configure(setting: Setting) {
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
        }
    }

    fn apply(&mut self, setting: Setting) {
        let text = |value: Bytes| String::from_utf8_lossy(&value).into_owned();
        match setting {
            Setting::Directory(path) => {
                self.directory = Some(match path.is_empty() {
                    true => PathBuf::from("."),
                    false => PathBuf::from(text(path)),
                });
            }
            Setting::LogGroup(name) => self.group = Some(text(name)),
            Setting::Format(format) => self.format = format,
            Setting::Identifier(name) => self.identifier = Some(name).filter(|it| !it.is_empty()),
            Setting::PartialSuffix(suffix) => self.partial_suffix = text(suffix),
            Setting::RollBytes(bytes) => self.roll_bytes = bytes as usize,
            Setting::MostBytes(bytes) => self.most_bytes = bytes as u64,
        }
    }

    fn open(&self, address: Address) -> Option<EventLog> {
        let directory = self.directory.clone()?;
        let opened = EventLog::open(LogSettings {
            directory,
            base: "trace".to_owned(),
            address: Some(address),
            identifier: Some(
                self.identifier
                    .clone()
                    .unwrap_or_else(|| std::process::id().to_string()),
            ),
            group: self.group.clone().unwrap_or_else(|| "default".to_owned()),
            format: self.format,
            least_severity: Severity::Info,
            roll_bytes: self.roll_bytes,
            most_bytes: self.most_bytes,
            partial_suffix: self.partial_suffix.clone(),
        });
        opened
            .inspect_err(|error| eprintln!("could not open the trace log: {error}"))
            .ok()
    }
}

fn reached_from(cluster: &Cluster) -> Option<SocketAddr> {
    let addresses = cluster.addresses().iter().map(Address::to_string);
    let names = cluster.names().iter().map(Hostname::to_string);
    addresses.chain(names).find_map(|coordinator| {
        let socket = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).ok()?;
        socket.connect(coordinator.trim_end_matches(":tls")).ok()?;
        socket.local_addr().ok()
    })
}

fn own_address(cluster: &Cluster) -> Address {
    let ip = reached_from(cluster).map(|address| address.ip());
    Address {
        flags: 0,
        ip: match ip {
            Some(std::net::IpAddr::V4(ip)) => Ip::Four(ip.to_bits()),
            Some(std::net::IpAddr::V6(ip)) => Ip::Six(ip.octets()),
            None => Ip::Four(0),
        },
        port: 0,
        origin: Origin::Literal,
    }
}

#[derive(Clone, Default)]
pub struct Diary(Rc<RefCell<Option<EventLog>>>);

impl Diary {
    pub fn begin(&self, cluster: &Cluster) {
        let is_open = self.0.borrow().is_some();
        if !is_open {
            let settings = lock(&SETTINGS).clone();
            self.0.replace(settings.open(own_address(cluster)));
        }
    }

    pub fn started(cluster: &Cluster) -> Event {
        Event::info(c"ClientStart")
            .detail(c"Version", "7.3.63")
            .detail(c"PackageName", "7.3")
            .detail(c"ApiVersion", i64::from(network::api_version()))
            .detail(c"ConnectionString", cluster.to_string())
    }

    pub fn finish(&self) {
        let log = self.0.take();
        drop(log);
    }
}

impl Journal for Diary {
    fn notices(&self, severity: Severity) -> bool {
        let log = self.0.borrow();
        log.as_ref().is_some_and(|log| log.notices(severity))
    }

    fn write(&self, time: f64, event: Event) {
        if let Some(log) = self.0.borrow().as_ref() {
            log.write(time, event);
        }
    }

    fn flush(&self, time: f64) {
        if let Some(log) = self.0.borrow().as_ref() {
            log.flush(time);
        }
    }
}
