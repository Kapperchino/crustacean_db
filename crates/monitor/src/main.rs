use std::{env, io, process::ExitCode};

use crustacean_monitor::{
    journal::{Journal, Outlet, Severity},
    monitor::Monitor,
    paths::{self, Links},
    system::{self, LockFile, Reported, Unlocked},
    watch::{Place, Source},
};
use crustacean_options::{Argument, Found, Matching, Options, Spelling, Strangers};

const TITLE: &str = "FoundationDB Process Monitor 7.3 (v7.3.63)";
const USAGE: &str = "
  --conffile CONFFILE
                 The path of a file containing the connection string for the
                 FoundationDB cluster. The default is
                 `/etc/foundationdb/foundationdb.conf'.
  --lockfile LOCKFILE
                 The path of the mutual exclusion file for this instance of
                 fdbmonitor. The default is `/var/run/fdbmonitor.pid'.
  --loggroup LOGGROUP
                 Sets the 'LogGroup' field with the specified value for all
                 entries in the log output. The default log group is 'default'.
  --daemonize    Background the fdbmonitor process.
  -h, --help     Display this help and exit.";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Choice {
    Configuration,
    Lock,
    LogGroup,
    Daemonize,
    Help,
}

const TABLE: [Spelling<Choice>; 7] = [
    separate(Choice::Configuration, "--conffile"),
    separate(Choice::Lock, "--lockfile"),
    separate(Choice::LogGroup, "--loggroup"),
    alone(Choice::Daemonize, "--daemonize"),
    alone(Choice::Help, "-?"),
    alone(Choice::Help, "-h"),
    alone(Choice::Help, "--help"),
];

const fn separate(choice: Choice, text: &'static str) -> Spelling<Choice> {
    Spelling {
        choice,
        text,
        argument: Argument::Separate,
    }
}

const fn alone(choice: Choice, text: &'static str) -> Spelling<Choice> {
    Spelling {
        choice,
        text,
        argument: Argument::None,
    }
}

struct Settings {
    configuration: String,
    lock: String,
    journal: Journal,
}

enum Refusal {
    Help,
    Misused,
    Failed,
    Locked,
}

impl From<Reported> for Refusal {
    fn from(_: Reported) -> Self {
        Self::Failed
    }
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            configuration: "/etc/foundationdb/foundationdb.conf".into(),
            lock: "/var/run/fdbmonitor.pid".into(),
            journal: Journal {
                group: "default".into(),
                outlet: Outlet::Console,
            },
        }
    }
}

impl Settings {
    fn with(self, found: Found<Choice>) -> Result<Self, Refusal> {
        let given = found.given.map_err(|_| Refusal::Misused)?;
        let given = given.unwrap_or_default();
        match found.choice {
            None => Err(Refusal::Misused),
            Some(Choice::Help) => Err(Refusal::Help),
            Some(Choice::Configuration) => Ok(Self {
                configuration: given,
                ..self
            }),
            Some(Choice::Lock) => Ok(Self {
                lock: given,
                ..self
            }),
            Some(Choice::LogGroup) if given.contains('"') => {
                let text = format!("Invalid log group '{given}', cannot contain '\"'");
                self.journal.tell(Severity::Error, &text);
                Err(Refusal::Failed)
            }
            Some(Choice::LogGroup) => Ok(Self {
                journal: Journal {
                    group: given,
                    ..self.journal
                },
                ..self
            }),
            Some(Choice::Daemonize) => Ok(Self {
                journal: Journal {
                    outlet: Outlet::System,
                    ..self.journal
                },
                ..self
            }),
        }
    }

    fn absolute_configuration(&self) -> Result<String, Refusal> {
        match self.configuration.chars().next() {
            None | Some('/') => Ok(self.configuration.clone()),
            Some(_) => {
                let here = env::current_dir().map_err(|error| {
                    let journal = &self.journal;
                    journal.blame_on(&error, "getcwd", "Unable to get cwd");
                    Reported
                })?;
                Ok(paths::joined(&here.to_string_lossy(), &self.configuration))
            }
        }
    }

    fn take_lock(&self) -> Result<LockFile, Refusal> {
        let (journal, path) = (&self.journal, &self.lock);
        let blamed = |error: io::Error, function: &str, text: &str| {
            journal.blame_on(&error, function, text);
            Refusal::Failed
        };
        let directory = paths::parent(journal, path, Links::Followed);
        let directory = Some(directory).filter(|directory| !directory.is_empty());
        let directory = directory.ok_or_else(|| {
            let text = format!("Unable to determine parent directory of lockfile {path}");
            journal.tell(Severity::Error, &text);
            Refusal::Failed
        })?;
        paths::make_directories(&directory).map_err(|error| {
            let text = format!("Unable to create parent directory for lockfile {path}");
            blamed(error, "mkdir", &text)
        })?;
        LockFile::take(path).map_err(|unlocked| match unlocked {
            Unlocked::Unopened(error) => {
                let text = format!("Unable to open fdbmonitor lockfile {path}");
                blamed(error, "open", &text)
            }
            Unlocked::Taken(error) => {
                let text = format!(
                    "Unable to lock fdbmonitor lockfile {path} (is fdbmonitor already running?)"
                );
                blamed(error, "lockf", &text);
                Refusal::Locked
            }
        })
    }
}

fn run(words: impl Iterator<Item = String>) -> Result<(), Refusal> {
    let mut found = Options::new(TABLE, Matching::Shortened, Strangers::Kept, words);
    let settings = found.try_fold(Settings::default(), Settings::with)?;
    let journal = &settings.journal;
    journal.tell(Severity::Info, &format!("Started {TITLE}"));
    let place = Place::find(journal, settings.absolute_configuration()?)?;
    match journal.outlet {
        Outlet::Console => {}
        Outlet::System => system::become_daemon(journal)?,
    }
    let mut lock = settings.take_lock()?;
    env::set_current_dir("/").map_err(|error| {
        journal.blame_on(&error, "chdir", "Unable to change working directory");
        Reported
    })?;
    lock.sign();
    let source = Source::open(journal, place)?;
    Monitor::new(settings.journal, source, lock).run()?;
    Ok(())
}

fn main() -> ExitCode {
    let mut words = env::args_os().map(|word| word.to_string_lossy().into_owned());
    let name = words.next().unwrap_or_default();
    let usage = || println!("{TITLE}\nUsage: {name} [OPTIONS]\n{USAGE}");
    match run(words) {
        Ok(()) | Err(Refusal::Locked) => ExitCode::SUCCESS,
        Err(Refusal::Failed) => ExitCode::FAILURE,
        Err(Refusal::Help) => {
            usage();
            ExitCode::SUCCESS
        }
        Err(Refusal::Misused) => {
            usage();
            ExitCode::FAILURE
        }
    }
}
