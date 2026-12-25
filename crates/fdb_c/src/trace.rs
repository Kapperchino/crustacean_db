use std::{
    ffi::OsStr,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    net::{IpAddr, Ipv4Addr, UdpSocket},
    os::unix::ffi::OsStrExt,
    path::{Path, PathBuf},
    process,
    sync::Mutex,
    time::{SystemTime, UNIX_EPOCH},
};

use bytes::Bytes;
use crustacean_client::{cluster::ConnectionString, database::lock};
use crustacean_core::error::ErrorCode;

use crate::network;

const MAX_IDENTIFIER: usize = 50;

static TRACE: Mutex<Trace> = Mutex::new(Trace::Idle(Settings::new()));

#[derive(Clone, Copy)]
pub enum Format {
    Xml,
    Json,
}

impl TryFrom<&[u8]> for Format {
    type Error = ErrorCode;

    fn try_from(name: &[u8]) -> Result<Self, ErrorCode> {
        match name {
            b"xml" => Ok(Self::Xml),
            b"json" => Ok(Self::Json),
            _ => Err(ErrorCode::INVALID_OPTION_VALUE),
        }
    }
}

impl Format {
    fn extension(self) -> &'static str {
        match self {
            Self::Xml => "xml",
            Self::Json => "json",
        }
    }

    fn header(self) -> &'static str {
        match self {
            Self::Xml => "<?xml version=\"1.0\"?>\n<Trace>\n",
            Self::Json => "",
        }
    }

    fn footer(self) -> &'static str {
        match self {
            Self::Xml => "</Trace>\n",
            Self::Json => "",
        }
    }

    fn event(self, fields: &[(&str, String)]) -> String {
        match self {
            Self::Xml => {
                let attributes: String = fields
                    .iter()
                    .map(|(name, value)| format!("{name}=\"{}\" ", escape_xml(value)))
                    .collect();
                format!("<Event {attributes}/>\n")
            }
            Self::Json => {
                let members: Vec<_> = fields
                    .iter()
                    .map(|(name, value)| format!("\"{name}\": \"{}\"", value.escape_default()))
                    .collect();
                format!("{{  {} }}\n", members.join(", "))
            }
        }
    }
}

fn escape_xml(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('"', "&quot;")
}

pub struct Identifier(String);

impl TryFrom<&[u8]> for Identifier {
    type Error = ErrorCode;

    fn try_from(name: &[u8]) -> Result<Self, ErrorCode> {
        std::str::from_utf8(name)
            .ok()
            .filter(|name| name.len() <= MAX_IDENTIFIER)
            .filter(|name| {
                name.bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
            })
            .map(|name| Self(name.to_owned()))
            .ok_or(ErrorCode::INVALID_OPTION_VALUE)
    }
}

pub enum Setting {
    Directory(Bytes),
    LogGroup(Bytes),
    Format(Format),
    Identifier(Identifier),
    PartialSuffix(Bytes),
}

struct Settings {
    directory: Option<PathBuf>,
    log_group: Option<String>,
    format: Format,
    identifier: Option<Identifier>,
    partial_suffix: String,
}

impl Settings {
    const fn new() -> Self {
        Self {
            directory: None,
            log_group: None,
            format: Format::Xml,
            identifier: None,
            partial_suffix: String::new(),
        }
    }

    fn apply(&mut self, setting: Setting) {
        let text = |value: Bytes| String::from_utf8_lossy(&value).into_owned();
        match setting {
            Setting::Directory(path) => {
                let named = PathBuf::from(OsStr::from_bytes(&path));
                self.directory = Some(match path.is_empty() {
                    true => PathBuf::from("."),
                    false => named,
                });
            }
            Setting::LogGroup(name) => self.log_group = Some(text(name)),
            Setting::Format(format) => self.format = format,
            Setting::Identifier(identifier) => self.identifier = Some(identifier),
            Setting::PartialSuffix(suffix) => self.partial_suffix = text(suffix),
        }
    }

    fn open(&self, directory: &Path, address: IpAddr) -> io::Result<Log> {
        let origin = self
            .identifier
            .as_ref()
            .map(|identifier| identifier.0.clone())
            .filter(|identifier| !identifier.is_empty())
            .unwrap_or_else(|| process::id().to_string());
        let process_name = format!("trace.{}.{origin}", address.to_string().replace(':', "_"));
        self.finish_strays(directory, &process_name)?;
        let started = now();
        let unique = format!("{:06x}", started.subsec_nanos() & 0xff_ffff);
        let finished = directory.join(format!(
            "{process_name}.{}.{unique}.0.1.{}",
            started.as_secs(),
            self.format.extension()
        ));
        let partial = appended(&finished, &self.partial_suffix);
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&partial)?;
        file.write_all(self.format.header().as_bytes())?;
        Ok(Log {
            file,
            partial,
            finished,
            format: self.format,
            machine: format!("{address}:{}", process::id()),
            log_group: self
                .log_group
                .clone()
                .unwrap_or_else(|| "default".to_owned()),
        })
    }

    fn finish_strays(&self, directory: &Path, process_name: &str) -> io::Result<()> {
        fs::read_dir(directory)?
            .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
            .filter(|name| name.starts_with(process_name) && !self.partial_suffix.is_empty())
            .try_for_each(|name| {
                name.strip_suffix(&self.partial_suffix)
                    .map_or(Ok(()), |finished| {
                        fs::rename(directory.join(&name), directory.join(finished))
                    })
            })
    }
}

fn appended(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}

fn now() -> std::time::Duration {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
}

fn local_address(cluster: &ConnectionString) -> IpAddr {
    UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0))
        .and_then(|socket| {
            socket.connect(cluster.coordinator())?;
            socket.local_addr()
        })
        .map_or(IpAddr::V4(Ipv4Addr::UNSPECIFIED), |address| address.ip())
}

struct Log {
    file: File,
    partial: PathBuf,
    finished: PathBuf,
    format: Format,
    machine: String,
    log_group: String,
}

impl Log {
    fn record(&mut self, name: &str, details: &[(&str, String)]) -> io::Result<()> {
        let fields: Vec<_> = [
            ("Severity", "10".to_owned()),
            ("Time", format!("{:.6}", now().as_secs_f64())),
            ("Type", name.to_owned()),
            ("Machine", self.machine.clone()),
        ]
        .into_iter()
        .chain(details.iter().cloned())
        .chain([("LogGroup", self.log_group.clone())])
        .collect();
        self.file.write_all(self.format.event(&fields).as_bytes())
    }

    fn finish(mut self) -> io::Result<()> {
        self.record("ClientStop", &[])?;
        self.file.write_all(self.format.footer().as_bytes())?;
        fs::rename(&self.partial, &self.finished)
    }
}

enum Trace {
    Idle(Settings),
    Writing(Log),
    Finished,
}

pub fn configure(setting: Result<Setting, ErrorCode>) -> Result<(), ErrorCode> {
    setting.map(|setting| match &mut *lock(&TRACE) {
        Trace::Idle(settings) => settings.apply(setting),
        Trace::Writing(_) | Trace::Finished => (),
    })
}

pub fn begin(cluster: &ConnectionString) {
    let mut trace = lock(&TRACE);
    let opened = match &*trace {
        Trace::Idle(settings) => settings
            .directory
            .as_ref()
            .map(|directory| settings.open(directory, local_address(cluster))),
        Trace::Writing(_) | Trace::Finished => None,
    };
    match opened {
        Some(Ok(mut log)) => {
            let details = [
                ("Version", "7.3.63".to_owned()),
                ("PackageName", "crustacean".to_owned()),
                ("ApiVersion", network::api_version().to_string()),
            ];
            report(log.record("ClientStart", &details));
            *trace = Trace::Writing(log);
        }
        Some(Err(error)) => {
            report(Err(error));
            *trace = Trace::Finished;
        }
        None => (),
    }
}

pub fn finish() {
    match std::mem::replace(&mut *lock(&TRACE), Trace::Finished) {
        Trace::Writing(log) => report(log.finish()),
        Trace::Idle(_) | Trace::Finished => (),
    }
}

fn report(outcome: io::Result<()>) {
    let _ = outcome.inspect_err(|error| eprintln!("could not write the trace log: {error}"));
}
