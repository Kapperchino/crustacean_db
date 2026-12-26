use std::{collections::BTreeSet, process};

use crustacean_options::{
    ini::{Ini, Name},
    number,
};

use crate::journal::{Journal, Severity};

const LONGEST_NUMBER: usize = 21;
const DEFAULT_MEMORY: u64 = 8 << 30;
const GENERAL: &str = "general";
const MONITOR: &str = "fdbmonitor";
const FLAGS: [&str; 2] = ["flag_", "flag-"];
const OWN_KEYS: [&str; 8] = [
    "command",
    "restart_delay",
    "initial_restart_delay",
    "restart_backoff",
    "restart_delay_reset_interval",
    "disable_lifecycle_logging",
    "delete_envvars",
    "kill_on_configuration_change",
];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Label {
    pub section: String,
    pub text: String,
}

impl Label {
    pub fn new(section: &str, id: &str) -> Self {
        let kept = id.get(..section.len() + LONGEST_NUMBER);
        Self {
            section: section.into(),
            text: kept.unwrap_or(id).into(),
        }
    }

    fn number(&self) -> &str {
        self.text.get(self.section.len() + 1..).unwrap_or_default()
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Delays {
    pub initial: u32,
    pub longest: u32,
    pub backoff: f64,
    pub reset_interval: u32,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Chatter {
    #[default]
    Spoken,
    Quiet,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum OnChange {
    #[default]
    Stop,
    Keep,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Manner {
    pub chatter: Chatter,
    pub on_change: OnChange,
    pub removed_variables: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fitness {
    Fit,
    Broken,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Recipe {
    pub label: Label,
    pub delays: Delays,
    pub manner: Manner,
    pub words: Vec<String>,
    pub fitness: Fitness,
    pub memory: Option<u64>,
}

struct Lookup<'a> {
    ini: &'a Ini,
    label: &'a Label,
}

impl<'a> Lookup<'a> {
    fn own(&self, key: &str) -> Option<&'a str> {
        let sections = [&self.label.text, &self.label.section, GENERAL];
        self.ini.first_value(&sections, key)
    }

    fn shared(&self, key: &str) -> Option<&'a str> {
        self.own(key)
            .or_else(|| self.ini.first_value(&[MONITOR], key))
    }

    fn keys(&self) -> BTreeSet<&'a Name> {
        let sections = [&self.label.section, &self.label.text, GENERAL];
        let keys = sections.into_iter().flat_map(|name| self.ini.keys(name));
        keys.fold(BTreeSet::new(), |mut keys, key| {
            keys.insert(key);
            keys
        })
    }

    fn whole(&self, key: &str, title: &str) -> Result<Option<u32>, String> {
        let label = &self.label.text;
        let unreadable = || format!("Unable to parse {title} for {label}");
        let written = self.shared(key);
        written
            .map(|text| {
                number::whole(text)
                    .map(|number| number as u32)
                    .ok_or_else(unreadable)
            })
            .transpose()
    }

    fn backoff(&self) -> Result<Option<f64>, String> {
        let label = &self.label.text;
        let read = |text| match number::real(text) {
            None => Err(format!("Unable to parse restart backoff for {label}")),
            Some(backoff) if backoff < 1.0 => Err(format!(
                "Invalid restart backoff value {backoff:.6} for {label}"
            )),
            Some(backoff) => Ok(backoff),
        };
        self.shared("restart-backoff").map(read).transpose()
    }

    fn delays(&self) -> Result<Delays, String> {
        let label = &self.label.text;
        let longest = self.whole("restart-delay", "restart delay")?;
        let longest =
            longest.ok_or_else(|| format!("Unable to resolve restart delay for {label}"))?;
        let initial = self.whole("initial-restart-delay", "initial restart delay")?;
        let backoff = self.backoff()?;
        let reset = self.whole(
            "restart-delay-reset-interval",
            "restart delay reset interval",
        )?;
        Ok(Delays {
            initial: initial.unwrap_or_default().min(longest),
            longest,
            backoff: backoff.unwrap_or(longest.into()),
            reset_interval: reset.unwrap_or(longest),
        })
    }

    fn manner(&self) -> Manner {
        let variables = self.own("delete-envvars").unwrap_or_default();
        let variables = variables.split(' ').filter(|name| !name.is_empty());
        Manner {
            chatter: match self.own("disable-lifecycle-logging") {
                Some("true") => Chatter::Quiet,
                _ => Chatter::Spoken,
            },
            on_change: match self.own("kill-on-configuration-change") {
                None | Some("true") => OnChange::Stop,
                Some(_) => OnChange::Keep,
            },
            removed_variables: variables.map(String::from).collect(),
        }
    }

    fn memory(&self, journal: &Journal) -> Option<u64> {
        let limit = match (cfg!(target_os = "linux"), self.own("memory")) {
            (true, written) => written.map_or(DEFAULT_MEMORY, number::size),
            (false, None) => 0,
            (false, Some(_)) => {
                let text = "Memory monitoring by fdbmonitor is not supported by current system";
                journal.tell(Severity::Warn, text);
                0
            }
        };
        Some(limit).filter(|limit| *limit > 0)
    }

    fn argument(&self, key: &str) -> Result<Option<String>, String> {
        let value = self.own(key).unwrap_or_default();
        let value = value
            .replace("$ID", self.label.number())
            .replace("$PID", &process::id().to_string());
        let flag = FLAGS.iter().find_map(|prefix| key.strip_prefix(prefix));
        match (flag.filter(|flag| !flag.is_empty()), value.as_str()) {
            (None, _) => Ok(Some(format!("--{key}={value}"))),
            (Some(flag), "true") => Ok(Some(format!("--{flag}"))),
            (Some(_), "false") => Ok(None),
            (Some(flag), _) => Err(format!(
                "Bad flag value, must be true/false.  Flag: '{flag}'  Value: '{value}'"
            )),
        }
    }
}

struct Words {
    written: Vec<String>,
    mistake: Option<String>,
}

impl Words {
    fn read(command: &str, lookup: &Lookup) -> Self {
        let start = Self {
            written: command.split_ascii_whitespace().map(String::from).collect(),
            mistake: None,
        };
        let keys = lookup.keys();
        let is_own = |key: &str| OWN_KEYS.contains(&key.replace('-', "_").as_str());
        let keys = keys.iter().map(|key| key.text());
        keys.filter(|key| !is_own(key))
            .fold(start, |words, key| match words.mistake {
                Some(_) => words,
                None => words.with(lookup.argument(key)),
            })
    }

    fn with(self, argument: Result<Option<String>, String>) -> Self {
        let (argument, mistake) = match argument {
            Ok(argument) => (argument, None),
            Err(mistake) => (None, Some(mistake)),
        };
        Self {
            written: self.written.into_iter().chain(argument).collect(),
            mistake,
        }
    }
}

impl Recipe {
    pub fn read(journal: &Journal, ini: &Ini, section: &str, id: &str) -> Self {
        let label = Label::new(section, id);
        let lookup = Lookup { ini, label: &label };
        let broken = Self {
            label: label.clone(),
            delays: Delays::default(),
            manner: Manner::default(),
            words: Vec::new(),
            fitness: Fitness::Broken,
            memory: None,
        };
        let (recipe, mistake) = match (lookup.delays(), lookup.own("command")) {
            (Err(mistake), _) => (broken, Some(mistake)),
            (Ok(delays), None) => {
                let mistake = format!("Unable to resolve command for {}", label.text);
                let manner = lookup.manner();
                let recipe = Self {
                    delays,
                    manner,
                    ..broken
                };
                (recipe, Some(mistake))
            }
            (Ok(delays), Some(command)) => {
                let memory = lookup.memory(journal);
                let words = Words::read(command, &lookup);
                let recipe = Self {
                    delays,
                    manner: lookup.manner(),
                    words: words.written,
                    fitness: match words.mistake {
                        None => Fitness::Fit,
                        Some(_) => Fitness::Broken,
                    },
                    memory,
                    ..broken
                };
                (recipe, words.mistake)
            }
        };
        mistake
            .iter()
            .for_each(|mistake| journal.tell(Severity::Error, mistake));
        recipe
    }
}
