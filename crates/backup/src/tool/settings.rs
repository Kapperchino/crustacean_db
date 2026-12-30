use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_options::{
    Complaint, Found, Matching, Options, Strangers,
    amount::{ByteCount, Scanned, suffix_of},
    line::{Dialect, Line, MalformedKey, unescaped_key},
};
use crustacean_runtime::fault::Fault;

use crate::{
    change::{REGISTRATION, SYSTEM_PREFIXES},
    tool::{
        choices::Choice,
        console::{Console, Terminal},
        program::{Action, Leading, Program},
        proxy::Proxy,
    },
};

const SECONDS_PER_DAY: i64 = 24 * 60 * 60;
const NORMAL_END: &[u8] = b"\xff";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Audience {
    Everyone,
    Developers,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stop {
    Help(Audience),
    Version,
    BuildFlags,
    Refused,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Advice {
    Teaser,
    None,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Named {
    pub name: String,
    pub value: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Settings {
    pub flags: BTreeSet<Choice>,
    pub texts: BTreeMap<Choice, String>,
    pub numbers: BTreeMap<Choice, i64>,
    pub prefixes: BTreeMap<Choice, Bytes>,
    pub knobs: Vec<Named>,
    pub localities: Vec<Named>,
    pub credentials: Vec<String>,
    pub proxy: Option<Proxy>,
    pub keys: Vec<KeyRange>,
    pub filter: Vec<KeyRange>,
}

pub struct Reader<'a, T: Terminal> {
    pub terminal: &'a T,
    pub name: &'a str,
    pub versions_per_second: i64,
}

fn leading_float(text: &str) -> Option<f32> {
    let text = text.trim_ascii_start();
    let prefixes = (1..=text.len()).rev().filter_map(|end| text.get(..end));
    prefixes.into_iter().find_map(|prefix| prefix.parse().ok())
}

fn with_scheme(url: String) -> String {
    match url.starts_with('/') {
        true => format!("file://{url}"),
        false => url,
    }
}

pub fn system_ranges() -> [KeyRange; 4] {
    let [tenants, quotas, granules] =
        SYSTEM_PREFIXES.map(|prefix| KeyRange::starting_with(Bytes::from_static(prefix)));
    let registration = KeyRange::single(Bytes::from_static(REGISTRATION));
    [tenants, registration, quotas, granules]
}

impl Settings {
    pub fn has(&self, choice: Choice) -> bool {
        self.flags.contains(&choice)
    }

    pub fn text(&self, choice: Choice) -> Option<&str> {
        self.texts.get(&choice).map(String::as_str)
    }

    pub fn number(&self, choice: Choice) -> Option<i64> {
        self.numbers.get(&choice).copied()
    }

    pub fn ranges(&self, program: Program, console: &impl Console) -> Result<Vec<KeyRange>, Stop> {
        let refused = |line: &str| {
            console.complain(line);
            Err(Stop::Refused)
        };
        let normal = KeyRange::until_key(Bytes::from_static(NORMAL_END));
        let has_user_data = self.has(Choice::UserData);
        let is_special = has_user_data || self.has(Choice::SystemData);
        match (is_special, program, self.keys.is_empty()) {
            (true, Program::ParallelRestore, _) => refused(
                "ERROR: Options: --user-data and --system-metadata are not supported with \
                 fastrestore\n",
            ),
            (true, _, false) => refused(
                "ERROR: Cannot specify additional ranges when using --user-data or \
                 --system-metadata options\n",
            ),
            (true, _, true) if has_user_data => Ok(vec![normal]),
            (true, _, true) => Ok(system_ranges().into()),
            (false, Program::ParallelRestore, _) | (false, _, false) => Ok(self.keys.clone()),
            (false, _, true) => Ok([normal].into_iter().chain(system_ranges()).collect()),
        }
    }

    pub fn with_flag(mut self, choice: Choice) -> Self {
        self.flags.insert(choice);
        self
    }

    pub fn with_text(mut self, choice: Choice, text: String) -> Self {
        self.texts.insert(choice, text);
        self
    }

    fn with_number(mut self, choice: Choice, number: i64) -> Self {
        self.numbers.insert(choice, number);
        self
    }

    fn with_prefix(mut self, choice: Choice, prefix: Bytes) -> Self {
        self.prefixes.insert(choice, prefix);
        self
    }

    pub fn with_knob(mut self, name: String, value: String) -> Self {
        self.knobs.push(Named { name, value });
        self
    }
}

impl<T: Terminal> Reader<'_, T> {
    pub fn read(
        &self,
        action: Action,
        words: impl IntoIterator<Item = String>,
    ) -> Result<Settings, Stop> {
        let skipped = match action.leading() {
            Leading::Option => 0,
            Leading::Action => 1,
        };
        let words = words.into_iter().skip(skipped);
        let mut options = Options::new(
            action.spellings(),
            Matching::Exact,
            Strangers::Refused,
            words,
        );
        let settings = options.try_fold(Settings::default(), |settings, found| {
            self.take(settings, found)
        })?;
        self.check(settings)
    }

    fn check(&self, settings: Settings) -> Result<Settings, Stop> {
        let has_key_file = settings.texts.contains_key(&Choice::EncryptionKeyFile);
        if has_key_file && settings.numbers.contains_key(&Choice::EncryptFiles) {
            self.terminal.complain(
                "WARNING: Use of --encrypt-files and --encryption-key-file together is \
                 discouraged\n",
            );
        }
        match settings.has(Choice::UserData) && settings.has(Choice::SystemData) {
            true => self.refuse(
                "ERROR: Please only specify one of --user-data or --system-metadata, not both\n",
                Advice::None,
            ),
            false => Ok(settings),
        }
    }

    fn refuse<R>(&self, line: &str, advice: Advice) -> Result<R, Stop> {
        self.terminal.complain(line);
        match advice {
            Advice::Teaser => self.terminal.complain(&format!(
                "Try `{} --help' for more information.\n",
                self.name
            )),
            Advice::None => {}
        }
        Err(Stop::Refused)
    }

    fn take(&self, settings: Settings, found: Found<Choice>) -> Result<Settings, Stop> {
        let text = &found.text;
        match (found.given, found.choice) {
            (Err(complaint), _) => {
                let reason = match complaint {
                    Complaint::InvalidArgument => "invalid argument to",
                    Complaint::MissingArgument => "missing argument for",
                    Complaint::UnknownOption => "unknown",
                    Complaint::UnwantedArgument | Complaint::AmbiguousOption => {
                        "argument given for"
                    }
                };
                self.refuse(
                    &format!("ERROR: {reason} option `{text}'\n"),
                    Advice::Teaser,
                )
            }
            (Ok(Some(value)), Some(choice)) => {
                self.take_value(settings, choice, &found.written, value)
            }
            (Ok(None), Some(choice)) => self.take_flag(settings, choice),
            (Ok(_), None) => Ok(settings),
        }
    }

    fn take_flag(&self, settings: Settings, choice: Choice) -> Result<Settings, Stop> {
        match choice {
            Choice::Help => Err(Stop::Help(Audience::Everyone)),
            Choice::DeveloperHelp => Err(Stop::Help(Audience::Developers)),
            Choice::Version => Err(Stop::Version),
            Choice::BuildFlags => Err(Stop::BuildFlags),
            choice => Ok(settings.with_flag(choice)),
        }
    }

    fn take_value(
        &self,
        settings: Settings,
        choice: Choice,
        written: &str,
        value: String,
    ) -> Result<Settings, Stop> {
        match choice {
            Choice::TraceDirectory => {
                Ok(settings.with_flag(Choice::Trace).with_text(choice, value))
            }
            Choice::TraceFormat => {
                let is_known = ["xml", "json"].contains(&value.to_ascii_lowercase().as_str());
                if !is_known {
                    self.terminal
                        .complain(&format!("WARNING: Unrecognized trace format `{value}'\n"));
                }
                Ok(settings.with_text(choice, value))
            }
            Choice::DestinationCluster => Ok(settings.with_text(Choice::ClusterFile, value)),
            Choice::Container | Choice::RestoreContainer => {
                Ok(settings.with_text(choice, with_scheme(value)))
            }
            Choice::LeastCleanupSeconds => {
                Ok(settings.with_knob("min_cleanup_seconds".into(), value))
            }
            Choice::Knob => match suffix_of("--knob", written) {
                Some(name) => Ok(settings.with_knob(name.into_owned(), value)),
                None => self.refuse(
                    &format!("ERROR: unable to parse knob option '{written}'\n"),
                    Advice::None,
                ),
            },
            Choice::Locality => match suffix_of("--locality", written) {
                Some(name) => {
                    let name = name.to_ascii_lowercase();
                    let mut settings = settings;
                    settings.localities.push(Named { name, value });
                    Ok(settings)
                }
                None => self.refuse(
                    &format!("ERROR: unable to parse locality key '{written}'\n"),
                    Advice::None,
                ),
            },
            Choice::BlobCredentials => {
                let mut settings = settings;
                settings.credentials.push(value);
                Ok(settings)
            }
            Choice::Proxy => match Proxy::parse(&value) {
                None => self.refuse(
                    "ERROR: Proxy format should be either IP:port or host:port\n",
                    Advice::None,
                ),
                proxy => Ok(Settings { proxy, ..settings }),
            },
            Choice::Keys => self.add_keys(settings, value.as_bytes()),
            Choice::KeysFile => match self.terminal.read(&value) {
                Ok(line) => self.add_keys(settings, &line),
                Err(_) => self.refuse("", Advice::Teaser),
            },
            Choice::KeysFilter => {
                let mut settings = settings;
                settings.filter.extend(self.ranges_of(value.as_bytes())?);
                Ok(settings)
            }
            Choice::AddedPrefix => {
                let prefix = self.prefix(&value, "add prefix")?;
                Ok(settings.with_prefix(choice, prefix))
            }
            Choice::RemovedPrefix => {
                let prefix = self.prefix(&value, "remove prefix")?;
                Ok(settings.with_prefix(choice, prefix))
            }
            choice => self.take_number(settings, choice, value),
        }
    }

    fn prefix(&self, value: &str, what: &str) -> Result<Bytes, Stop> {
        unescaped_key(value.as_bytes()).or_else(|MalformedKey { position }| {
            let line =
                format!("Invalid hex string at: {position}\nERROR: Could not parse {what}\n");
            self.refuse(&line, Advice::Teaser)
        })
    }

    fn take_number(
        &self,
        settings: Settings,
        choice: Choice,
        value: String,
    ) -> Result<Settings, Stop> {
        let wide = |what: &str| self.scanned(Scanned::wide(&value), what, &value);
        let narrow = |what: &str| self.scanned(Scanned::narrow(&value), what, &value);
        let size = |what: &str| match ByteCount::parse(&value, "MiB") {
            Some(ByteCount(size)) => Ok(size as i64),
            None => self.refuse(
                &format!("ERROR: Could not parse {what} from `{value}'\n"),
                Advice::Teaser,
            ),
        };
        let before_now = |days: i64| {
            days.wrapping_neg()
                .wrapping_mul(SECONDS_PER_DAY)
                .wrapping_mul(self.versions_per_second)
        };
        match choice {
            Choice::ExpireBeforeVersion | Choice::RestorableAfterVersion => {
                Ok(settings.with_number(choice, wide("expiration version")?))
            }
            Choice::ExpireBeforeDays => {
                let version = before_now(wide("expiration version")?);
                Ok(settings.with_number(Choice::ExpireBeforeVersion, version))
            }
            Choice::LeastRestorableDays => {
                let version = before_now(wide("expiration version")?);
                Ok(settings.with_number(Choice::RestorableAfterVersion, version))
            }
            Choice::BeginVersion => {
                Ok(settings.with_number(choice, wide("database beginVersion")?))
            }
            Choice::RestoreVersion | Choice::SnapshotVersion => {
                Ok(settings.with_number(choice, wide("database version")?))
            }
            Choice::Interval | Choice::FirstInterval | Choice::ActiveInterval => {
                Ok(settings.with_number(choice, narrow("snapshot interval")?))
            }
            Choice::ErrorLimit => Ok(settings.with_number(choice, narrow("max number of errors")?)),
            Choice::EncryptFiles => Ok(settings.with_number(choice, self.binary(&value)?)),
            Choice::Memory => Ok(settings.with_number(choice, size("memory limit")?)),
            Choice::VirtualMemory => {
                Ok(settings.with_number(choice, size("virtual memory limit")?))
            }
            Choice::DumpBegin | Choice::DumpEnd => {
                let Version(version) = self.version(&value)?;
                Ok(settings.with_number(choice, version))
            }
            choice => Ok(settings.with_text(choice, value)),
        }
    }

    fn scanned(&self, scanned: Scanned, what: &str, value: &str) -> Result<i64, Stop> {
        match scanned.or_blank(0) {
            Some(number) => Ok(number),
            None => self.refuse(
                &format!("ERROR: Could not parse {what} `{value}'\n"),
                Advice::Teaser,
            ),
        }
    }

    fn binary(&self, value: &str) -> Result<i64, Stop> {
        match Scanned::narrow(value).or_blank(0) {
            Some(number @ (0 | 1)) => Ok(number),
            Some(_) => self.refuse("ERROR: encrypt-files must be either 0 or 1\n", Advice::None),
            None => self.refuse(
                &format!("ERROR: Could not parse encrypt-files `{value}'\n"),
                Advice::None,
            ),
        }
    }

    fn version(&self, value: &str) -> Result<Version, Stop> {
        let version = match value.ends_with("days") || value.ends_with('d') {
            true => leading_float(value).map(|days| {
                let versions_per_day = self.versions_per_second as f64 * SECONDS_PER_DAY as f64;
                (versions_per_day * f64::from(-days)) as i64
            }),
            false => match Scanned::wide(value) {
                Scanned::Number(version) => Some(version),
                Scanned::Nothing | Scanned::Blank => None,
            },
        };
        match version {
            Some(version) => Ok(Version(version)),
            None => self.refuse(&format!("Could not parse version: {value}\n"), Advice::None),
        }
    }

    fn add_keys(&self, mut settings: Settings, line: &[u8]) -> Result<Settings, Stop> {
        settings.keys.extend(self.ranges_of(line)?);
        Ok(settings)
    }

    fn ranges_of(&self, line: &[u8]) -> Result<Vec<KeyRange>, Stop> {
        let statements = Line::parse(Dialect::Backup, line).statements;
        let ranges = statements
            .iter()
            .filter(|words| !words.is_empty())
            .map(|words| self.range_of(words));
        ranges.collect()
    }

    fn range_of(&self, words: &[Bytes]) -> Result<KeyRange, Stop> {
        match words {
            [prefix] if prefix.iter().all(|byte| *byte == 0xff) => self.refuse("", Advice::Teaser),
            [prefix] => Ok(KeyRange::starting_with(prefix.clone())),
            [begin, end] => KeyRange::new(begin.clone(), end.clone()).or_else(|code| {
                let reason = self.terminal.reason(Fault::genuine(code));
                let [begin, end] = [begin, end].map(|key| String::from_utf8_lossy(key));
                self.refuse(
                    &format!("ERROR: Invalid key range `{begin} {end}' reported error {reason}\n"),
                    Advice::Teaser,
                )
            }),
            words => self.refuse(
                &format!(
                    "ERROR: Invalid key range identified with {} keys",
                    words.len()
                ),
                Advice::Teaser,
            ),
        }
    }
}
