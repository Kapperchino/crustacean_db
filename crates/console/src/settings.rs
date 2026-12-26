use crustacean_options::{
    Argument, Matching, Options, Spelling, Strangers,
    amount::{ByteCount, suffix_of},
};

use crate::number::unsigned;

const NEWEST_API: i32 = 730;
const OLDEST_API: i32 = 700;
const USUAL_MEMORY: u64 = 8 << 30;
const TRACE_FORMATS: [&str; 2] = ["xml", "json"];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Choice {
    ClusterFile,
    Database,
    Help,
    Trace,
    TraceDirectory,
    TraceGroup,
    Timeout,
    Commands,
    WithoutStatus,
    WithoutHints,
    StatusFile,
    Version,
    BuildFlags,
    TraceFormat,
    Knob,
    DescribeSecurity,
    ApiVersion,
    Memory,
    FutureProtocol,
    TlsPlugin,
    TlsCertificates,
    TlsKey,
    TlsPeers,
    TlsPassword,
    TlsAuthorities,
}

const TAKING: [(&str, Choice); 18] = [
    ("-C", Choice::ClusterFile),
    ("--cluster-file", Choice::ClusterFile),
    ("-d", Choice::Database),
    ("--log-dir", Choice::TraceDirectory),
    ("--log-group", Choice::TraceGroup),
    ("--timeout", Choice::Timeout),
    ("--exec", Choice::Commands),
    ("--status-from-json", Choice::StatusFile),
    ("--trace-format", Choice::TraceFormat),
    ("--knob-", Choice::Knob),
    ("--api-version", Choice::ApiVersion),
    ("--memory", Choice::Memory),
    ("--tls-plugin", Choice::TlsPlugin),
    ("--tls-certificate-file", Choice::TlsCertificates),
    ("--tls-key-file", Choice::TlsKey),
    ("--tls-verify-peers", Choice::TlsPeers),
    ("--tls-password", Choice::TlsPassword),
    ("--tls-ca-file", Choice::TlsAuthorities),
];

const PLAIN: [(&str, Choice); 11] = [
    ("--log", Choice::Trace),
    ("--no-status", Choice::WithoutStatus),
    ("--no-hints", Choice::WithoutHints),
    ("-?", Choice::Help),
    ("-h", Choice::Help),
    ("--help", Choice::Help),
    ("--version", Choice::Version),
    ("-v", Choice::Version),
    ("--build-flags", Choice::BuildFlags),
    ("--debug-tls", Choice::DescribeSecurity),
    ("--use-future-protocol-version", Choice::FutureProtocol),
];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Knob {
    pub name: String,
    pub value: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Given {
    pub choice: Choice,
    pub text: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Stop {
    Misused,
    Refused(String),
    Help,
    Version,
    BuildFlags,
    ShowStatus(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Settings {
    given: Vec<Given>,
    pub knobs: Vec<Knob>,
    pub api_version: i32,
    pub memory: u64,
    pub timeout: i32,
}

fn spellings() -> impl Iterator<Item = Spelling<Choice>> {
    let spelled = |argument| {
        move |(text, choice)| Spelling {
            choice,
            text,
            argument,
        }
    };
    let taking = TAKING.into_iter().map(spelled(Argument::Separate));
    taking.chain(PLAIN.into_iter().map(spelled(Argument::None)))
}

fn api_version(text: &str) -> Result<i32, Stop> {
    let version = unsigned(text).map(|version| version as i32);
    let version = version.ok_or_else(|| {
        let complaint = format!("ERROR: invalid client version {text}\n");
        Stop::Refused(complaint)
    })?;
    match (OLDEST_API..=NEWEST_API).contains(&version) {
        true => Ok(version),
        false => Err(Stop::Refused(format!(
            "ERROR: api version {text} is not supported. (Min: {OLDEST_API}, Max: {NEWEST_API})\n"
        ))),
    }
}

fn timeout(text: &str) -> Result<i32, Stop> {
    let seconds = unsigned(text).map(|seconds| seconds as i32);
    seconds.ok_or_else(|| Stop::Refused(format!("ERROR: invalid timeout {text}\n")))
}

impl Settings {
    pub fn read(
        words: impl IntoIterator<Item = String>,
        warn: impl Fn(&str),
    ) -> Result<Self, Stop> {
        let mut options = Options::new(spellings(), Matching::Shortened, Strangers::Refused, words);
        let blank = Self {
            given: Vec::new(),
            knobs: Vec::new(),
            api_version: NEWEST_API,
            memory: USUAL_MEMORY,
            timeout: 0,
        };
        let settings = options.try_fold(blank, |settings, found| {
            let text = found.given.map_err(|_| Stop::Misused)?.unwrap_or_default();
            let choice = found.choice.ok_or(Stop::Misused)?;
            settings.with(choice, &found.written, text, &warn)
        })?;
        match (settings.timeout, settings.text(Choice::Commands)) {
            (0, _) | (_, Some(_)) => Ok(settings),
            (_, None) => Err(Stop::Refused(
                "ERROR: --timeout may only be specified with --exec\n".into(),
            )),
        }
    }

    fn with(
        mut self,
        choice: Choice,
        written: &str,
        text: String,
        warn: impl Fn(&str),
    ) -> Result<Self, Stop> {
        match choice {
            Choice::Help => Err(Stop::Help)?,
            Choice::Version => Err(Stop::Version)?,
            Choice::BuildFlags => Err(Stop::BuildFlags)?,
            Choice::StatusFile => Err(Stop::ShowStatus(text.clone()))?,
            Choice::ApiVersion => self.api_version = api_version(&text)?,
            Choice::Timeout => self.timeout = timeout(&text)?,
            Choice::Memory => {
                let memory = ByteCount::parse(&text, "MiB");
                self.memory = memory.map_or(USUAL_MEMORY, |memory| memory.0);
            }
            Choice::Knob => {
                let name = suffix_of("--knob", written).ok_or_else(|| {
                    let complaint = format!("ERROR: unable to parse knob option '{written}'\n");
                    Stop::Refused(complaint)
                })?;
                self.knobs.push(Knob {
                    name: name.into_owned(),
                    value: text.clone(),
                });
            }
            Choice::TraceFormat if !TRACE_FORMATS.contains(&&*text.to_ascii_lowercase()) => {
                warn(&format!("WARNING: Unrecognized trace format `{text}'\n"));
            }
            _ => {}
        }
        self.given.push(Given { choice, text });
        Ok(self)
    }

    pub fn text(&self, choice: Choice) -> Option<&str> {
        let given = self.given.iter().rev();
        let mut given = given.filter(|given| given.choice == choice);
        given.next().map(|given| given.text.as_str())
    }

    pub fn has(&self, choice: Choice) -> bool {
        self.text(choice).is_some()
    }

    pub fn given(&self) -> &[Given] {
        &self.given
    }
}
