use std::{
    env,
    fmt::{self, Display, Formatter},
    fs, io,
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;

const LARGEST_FILE: u64 = 5 << 20;
pub const REFRESH_KNOB: &str = "tls_cert_refresh_delay_seconds";

#[cfg(target_os = "macos")]
const DEFAULT_FOLDER: &str = "/usr/local/etc/foundationdb";
#[cfg(not(target_os = "macos"))]
const DEFAULT_FOLDER: &str = "/etc/foundationdb";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Part {
    Certificate,
    Key,
    Authorities,
}

impl Part {
    pub const ALL: [Self; 3] = [Self::Certificate, Self::Key, Self::Authorities];

    fn variable(self) -> &'static str {
        match self {
            Self::Certificate => "FDB_TLS_CERTIFICATE_FILE",
            Self::Key => "FDB_TLS_KEY_FILE",
            Self::Authorities => "FDB_TLS_CA_FILE",
        }
    }

    fn usual_file(self) -> Option<PathBuf> {
        let name = match self {
            Self::Certificate => Some("cert.pem"),
            Self::Key => Some("key.pem"),
            Self::Authorities => None,
        };
        let path = name.map(|name| Path::new(DEFAULT_FOLDER).join(name));
        path.filter(|path| path.exists())
    }

    pub fn title(self) -> &'static str {
        match self {
            Self::Certificate => "Certificate",
            Self::Key => "Key",
            Self::Authorities => "CA",
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Source {
    #[default]
    Unset,
    File(PathBuf),
    Bytes(Bytes),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wish {
    Certificate,
    Key,
    Authorities,
    Password,
    Peers,
}

impl Wish {
    pub const OPTIONS: [(&'static str, Self); 5] = [
        ("--tls-certificate-file", Self::Certificate),
        ("--tls-key-file", Self::Key),
        ("--tls-ca-file", Self::Authorities),
        ("--tls-password", Self::Password),
        ("--tls-verify-peers", Self::Peers),
    ];
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Settings {
    pub certificate: Source,
    pub key: Source,
    pub authorities: Source,
    pub password: String,
    pub verify_peers: Vec<String>,
    pub refresh: Duration,
}

impl Default for Settings {
    fn default() -> Self {
        const HALF_A_DAY: Duration = Duration::from_secs(12 * 60 * 60);
        Self {
            certificate: Source::Unset,
            key: Source::Unset,
            authorities: Source::Unset,
            password: String::new(),
            verify_peers: Vec::new(),
            refresh: HALF_A_DAY,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Loaded {
    pub certificate: Bytes,
    pub key: Bytes,
    pub authorities: Bytes,
    pub password: String,
    pub verify_peers: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unreadable {
    pub part: Part,
    pub path: PathBuf,
    pub code: ErrorCode,
}

impl Display for Unreadable {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        let Self { part, path, code } = self;
        let (part, path) = (part.title(), path.display());
        let problem = code.description();
        write!(formatter, "Error reading TLS {part} [{path}]: {problem}")
    }
}

fn variable(name: &str) -> Option<String> {
    env::var(name).ok()
}

fn contents(path: &Path) -> Result<Bytes, ErrorCode> {
    let failed = |error: io::Error| match error.kind() {
        io::ErrorKind::NotFound => ErrorCode::FILE_NOT_FOUND,
        _ => ErrorCode::IO_ERROR,
    };
    let len = fs::metadata(path).map_err(failed)?.len();
    (len <= LARGEST_FILE)
        .then_some(())
        .ok_or(ErrorCode::FILE_TOO_LARGE)?;
    fs::read(path).map(Bytes::from).map_err(failed)
}

impl Settings {
    pub fn wished<'a>(wishes: impl IntoIterator<Item = (Wish, &'a str)>) -> Self {
        wishes.into_iter().fold(Self::default(), Self::with)
    }

    fn with(mut self, (wish, text): (Wish, &str)) -> Self {
        let file = |earlier: Source| match text.is_empty() {
            true => earlier,
            false => Source::File(text.into()),
        };
        match wish {
            Wish::Certificate => self.certificate = file(self.certificate),
            Wish::Key => self.key = file(self.key),
            Wish::Authorities => self.authorities = file(self.authorities),
            Wish::Password => self.password = text.to_owned(),
            Wish::Peers => self.verify_peers.push(text.to_owned()),
        }
        self
    }

    pub fn tuned<'a>(self, knobs: impl IntoIterator<Item = (&'a str, &'a str)>) -> Self {
        let seconds = knobs.into_iter().filter(|(name, _)| *name == REFRESH_KNOB);
        let seconds = seconds.filter_map(|(_, value)| value.parse().ok()).last();
        Self {
            refresh: seconds.map_or(self.refresh, Duration::from_secs),
            ..self
        }
    }

    pub fn is_empty(&self) -> bool {
        self.load().is_ok_and(|loaded| loaded.is_empty())
    }

    fn source(&self, part: Part) -> &Source {
        match part {
            Part::Certificate => &self.certificate,
            Part::Key => &self.key,
            Part::Authorities => &self.authorities,
        }
    }

    pub fn path(&self, part: Part) -> Option<PathBuf> {
        match self.source(part) {
            Source::File(path) if !path.as_os_str().is_empty() => Some(path.clone()),
            _ => variable(part.variable())
                .map(PathBuf::from)
                .or_else(|| part.usual_file())
                .filter(|path| !path.as_os_str().is_empty()),
        }
    }

    pub fn written_at(&self, part: Part) -> Option<Result<SystemTime, PathBuf>> {
        self.path(part).map(|path| {
            let written = fs::metadata(&path).and_then(|facts| facts.modified());
            written.map_err(|_| path)
        })
    }

    fn part(&self, part: Part) -> Result<Bytes, Unreadable> {
        match (self.path(part), self.source(part)) {
            (Some(path), _) => contents(&path).map_err(|code| Unreadable { part, path, code }),
            (None, Source::Bytes(bytes)) => Ok(bytes.clone()),
            (None, _) => Ok(Bytes::new()),
        }
    }

    pub fn load(&self) -> Result<Loaded, Unreadable> {
        Ok(Loaded {
            certificate: self.part(Part::Certificate)?,
            key: self.part(Part::Key)?,
            authorities: self.part(Part::Authorities)?,
            password: match self.password.is_empty() {
                true => variable("FDB_TLS_PASSWORD").unwrap_or_default(),
                false => self.password.clone(),
            },
            verify_peers: match self.verify_peers.is_empty() {
                true => {
                    let demands = variable("FDB_TLS_VERIFY_PEERS");
                    vec![demands.unwrap_or_else(|| "Check.Valid=1".to_owned())]
                }
                false => self.verify_peers.clone(),
            },
        })
    }
}

impl Loaded {
    fn is_empty(&self) -> bool {
        self.certificate.is_empty() && self.key.is_empty() && self.authorities.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn options_and_knobs_of_a_command_line_become_settings() {
        let wishes = [
            (Wish::Certificate, "first.pem"),
            (Wish::Certificate, "second.pem"),
            (Wish::Key, ""),
            (Wish::Password, "secret"),
            (Wish::Peers, "Check.Valid=0"),
            (Wish::Peers, "O=here"),
        ];
        let knobs = [(REFRESH_KNOB, "7"), ("other", "8"), (REFRESH_KNOB, "soon")];
        let settings = Settings::wished(wishes).tuned(knobs);
        let expected = Settings {
            certificate: Source::File("second.pem".into()),
            password: "secret".to_owned(),
            verify_peers: vec!["Check.Valid=0".to_owned(), "O=here".to_owned()],
            refresh: Duration::from_secs(7),
            ..Settings::default()
        };
        assert_eq!(settings, expected);
    }
}
