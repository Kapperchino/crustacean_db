use std::{
    fmt::{Display, Formatter},
    ops::Range,
};

use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_options::{
    Found,
    amount::{Scanned, suffix_of},
    line::{MalformedKey, unescaped_key},
};
use crustacean_runtime::fault::Fault;

use crate::{
    tool::{
        choices::Choice,
        console::{Console, Terminal},
        files::{
            request::{FIRST, Traces, accepts_format, complain_of, options},
            sieve::{Caution, Sieve},
        },
        front::Exit,
        settings::Settings,
    },
    trace::Printable,
};

const USAGE: &str = include_str!("../manual/fdbdecode.txt");
const LAST: Version = Version(i64::MAX);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileKind {
    Logs,
    Ranges,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Inspection {
    pub settings: Settings,
    pub kinds: Vec<FileKind>,
    pub prefixes: Vec<Bytes>,
    pub versions: Range<Version>,
}

pub struct Search {
    pub inspection: Inspection,
    pub sieve: Sieve,
}

enum Halt {
    Stopped(Box<Inspection>),
    Broken(Exit),
}

impl Default for Inspection {
    fn default() -> Self {
        Self {
            settings: Settings::default().with_flag(Choice::Trace),
            kinds: vec![FileKind::Logs, FileKind::Ranges],
            prefixes: Vec::new(),
            versions: FIRST..LAST,
        }
    }
}

impl Display for Inspection {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "ContainerURL: {}, FileFilter: {}{}, list_only: {}, validate_filters: {}",
            self.text(Choice::Container),
            self.text(Choice::InputFile),
            Traces(&self.settings),
            self.settings.has(Choice::ListOnly),
            self.settings.has(Choice::ValidateFilters),
        )?;
        let Range { start, end } = self.versions;
        if start != FIRST {
            write!(formatter, ", beginVersionFilter: {}", start.0)?;
        }
        if end < LAST {
            write!(formatter, ", endVersionFilter: {}", end.0)?;
        }
        if !self.prefixes.is_empty() {
            let prefixes = self.prefixes.join(&b","[..]);
            write!(formatter, ", KeyPrefixes: {}", Printable(&prefixes))?;
        }
        self.settings
            .knobs
            .iter()
            .try_for_each(|knob| write!(formatter, ", KNOB-{} = {}", knob.name, knob.value))?;
        let is_saving = self.settings.has(Choice::Save);
        write!(formatter, ", SaveFile: {is_saving}")
    }
}

fn unescaped(console: &impl Console, text: &[u8]) -> Result<Bytes, MalformedKey> {
    unescaped_key(text).inspect_err(|MalformedKey { position }| {
        console.complain(&format!("Invalid hex string at: {position}\n"));
    })
}

fn listed(console: &impl Console, line: &[u8]) -> Result<Vec<Bytes>, MalformedKey> {
    let line = match line {
        [] => None,
        line => Some(line.strip_suffix(b";").unwrap_or(line)),
    };
    line.into_iter()
        .flat_map(|line| line.split(|byte| *byte == b';'))
        .map(|prefix| unescaped(console, prefix))
        .collect()
}

fn version_of(text: &str) -> Version {
    match Scanned::wide(text) {
        Scanned::Number(version) => Version(version),
        Scanned::Nothing | Scanned::Blank => Version(0),
    }
}

impl Search {
    pub fn container(&self) -> &str {
        self.inspection.text(Choice::Container)
    }

    pub fn receive(
        terminal: &impl Terminal,
        build: &str,
        words: Vec<String>,
    ) -> Result<Self, Exit> {
        let read = options(words).try_fold(Inspection::default(), |inspection, found| {
            inspection.given(terminal, build, found)
        });
        let (inspection, outcome) = match read {
            Ok(inspection) => (inspection, Ok(())),
            Err(Halt::Stopped(inspection)) => (*inspection, Err(Exit::Failure)),
            Err(Halt::Broken(exit)) => Err(exit)?,
        };
        terminal.say(&format!("Params: {inspection}\n"));
        let caution = match inspection.settings.has(Choice::ValidateFilters) {
            true => Caution::Doubled,
            false => Caution::Quick,
        };
        let sieve = Sieve::new(&inspection.prefixes, caution);
        let sieve = sieve.map_err(|fault| failed(terminal, fault))?;
        outcome.inspect_err(|_| terminal.say(USAGE))?;
        Ok(Self { inspection, sieve })
    }
}

fn failed(console: &impl Console, fault: Fault) -> Exit {
    let reason = console.reason(fault);
    console.complain(&format!("ERROR: {reason}\n"));
    Exit::Failure
}

impl Inspection {
    pub fn text(&self, choice: Choice) -> &str {
        self.settings.text(choice).unwrap_or_default()
    }

    fn given(
        self,
        terminal: &impl Terminal,
        build: &str,
        found: Found<Choice>,
    ) -> Result<Self, Halt> {
        match (&found.given, found.choice) {
            (Err(_), _) => {
                complain_of(terminal, &found);
                Err(Halt::Stopped(self.into()))
            }
            (Ok(None), Some(Choice::Help)) => Err(Halt::Stopped(self.into())),
            (Ok(None), Some(Choice::BuildFlags)) => {
                terminal.say(&format!("{build}\n"));
                Err(Halt::Stopped(self.into()))
            }
            (Ok(None), Some(choice)) => Ok(self.with(|settings| settings.with_flag(choice))),
            (Ok(Some(value)), Some(choice)) => self.valued(terminal, choice, &found.written, value),
            (Ok(_), None) => Ok(self),
        }
    }

    fn with(self, change: impl FnOnce(Settings) -> Settings) -> Self {
        Self {
            settings: change(self.settings),
            ..self
        }
    }

    fn without(mut self, unwanted: FileKind) -> Self {
        self.kinds.retain(|kind| *kind != unwanted);
        self
    }

    fn valued(
        mut self,
        terminal: &impl Terminal,
        choice: Choice,
        written: &str,
        value: &str,
    ) -> Result<Self, Halt> {
        match choice {
            Choice::FileType => match value {
                "log" => Ok(self.without(FileKind::Ranges)),
                "range" => Ok(self.without(FileKind::Logs)),
                "both" | "" => Ok(self),
                kind => {
                    let line = format!("ERROR: Unrecognized backup file type option: {kind}\n");
                    terminal.complain(&line);
                    Err(Halt::Stopped(self.into()))
                }
            },
            Choice::KeyPrefix => {
                self.prefixes.push(Bytes::copy_from_slice(value.as_bytes()));
                Ok(self)
            }
            Choice::HexPrefix => {
                let prefix = unescaped(terminal, value.as_bytes());
                self.prefixes.push(prefix.unwrap_or_default());
                Ok(self)
            }
            Choice::FiltersFile => {
                let line = terminal.read(value);
                let line = line.map_err(|fault| Halt::Broken(failed(terminal, fault)))?;
                let prefixes = listed(terminal, &line);
                self.prefixes = prefixes.map_err(|_| Halt::Broken(Exit::Exception))?;
                Ok(self)
            }
            Choice::FilterBegin => {
                self.versions.start = version_of(value);
                Ok(self)
            }
            Choice::FilterEnd => {
                self.versions.end = version_of(value);
                Ok(self)
            }
            Choice::TraceFormat if !accepts_format(terminal, value) => {
                Err(Halt::Stopped(self.into()))
            }
            Choice::BlobCredentials => {
                self.settings.credentials.push(value.into());
                Ok(self)
            }
            Choice::Knob => match suffix_of("--knob", written) {
                Some(name) => {
                    let name = name.into_owned();
                    Ok(self.with(|settings| settings.with_knob(name, value.into())))
                }
                None => {
                    let line = format!("ERROR: unable to parse knob option '{written}'\n");
                    terminal.complain(&line);
                    Err(Halt::Stopped(self.into()))
                }
            },
            choice => Ok(self.with(|settings| settings.with_text(choice, value.into()))),
        }
    }
}
