use std::{
    env, io,
    path::{Path, PathBuf},
    process,
};

use bytes::Bytes;
use crustacean_console::{
    commands::status::{Saved, saved},
    desk::Verdict,
    manual::Manual,
    settings::{Choice, Settings, Stop},
    shell::{Greeting, Shell, Source},
};
use crustacean_core::{
    address::{Address, Contact, Ip, Origin},
    error::ErrorCode,
};
use crustacean_event_log::{
    format::Format,
    log::{EventLog, Settings as LogSettings},
};
use crustacean_native_client::race::first;
use crustacean_native_database::database::NativeDatabase;
use crustacean_native_network::{rules::USUAL, station::Native};
use crustacean_reactor::{
    journal::{Journal, Silence},
    reactor::{Pace, Reactor},
};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
    priority::Priority,
};
use crustacean_transport::station::Role;

use crate::{desk::NativeDesk, terminal::Terminal};

const TITLE: &str = "FoundationDB CLI 7.3 (v7.3.63)\n";
const PORTED_FROM: &str = "5140696da2df47c143ae74c0f4207b65d0d94876";
const PROTOCOL: u64 = 0x0FDB_00B0_7300_0000;
const USUAL_FILE: &str = "/usr/local/etc/foundationdb/fdb.cluster";
const FILE_HERE: &str = "fdb.cluster";
const FILE_VARIABLE: &str = "FDB_CLUSTER_FILE";
const API_VERSION: i32 = 730;
const LOG_ROLL: usize = 10 << 20;
const LOG_LIMIT: u64 = 100 << 20;
const FAILURE: i32 = 1;

const MISSING: [(Choice, &str); 10] = [
    (Choice::BuildFlags, "--build-flags"),
    (Choice::DescribeSecurity, "--debug-tls"),
    (Choice::FutureProtocol, "--use-future-protocol-version"),
    (Choice::Memory, "--memory"),
    (Choice::TlsPlugin, "--tls-plugin"),
    (Choice::TlsCertificates, "--tls-certificate-file"),
    (Choice::TlsKey, "--tls-key-file"),
    (Choice::TlsPeers, "--tls-verify-peers"),
    (Choice::TlsPassword, "--tls-password"),
    (Choice::TlsAuthorities, "--tls-ca-file"),
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Finding {
    Named,
    Usual,
}

struct ClusterFile {
    path: PathBuf,
    finding: Finding,
}

impl ClusterFile {
    fn sought(settings: &Settings) -> Self {
        let named = settings.text(Choice::ClusterFile).map(str::to_owned);
        let named = named.filter(|path| !path.is_empty());
        match named.or_else(|| env::var(FILE_VARIABLE).ok()) {
            Some(path) => Self {
                path: path.into(),
                finding: Finding::Named,
            },
            None => Self {
                path: match Path::new(FILE_HERE).exists() {
                    true => FILE_HERE.into(),
                    false => USUAL_FILE.into(),
                },
                finding: Finding::Usual,
            },
        }
    }

    fn complaint(&self, fault: Fault) -> String {
        let path = self.path.display();
        let ErrorCode(code) = fault.code;
        let reason = fault.code.description();
        match (fault.code, self.finding) {
            (ErrorCode::CONNECTION_STRING_INVALID, _) => {
                format!("Invalid cluster file `{path}': {code} {reason}\n")
            }
            (ErrorCode::NO_CLUSTER_FILE_FOUND, Finding::Usual) => format!(
                "Unable to read cluster file `./fdb.cluster' or `{USUAL_FILE}' and \
                 {FILE_VARIABLE} unset: {code} {reason}\n"
            ),
            (ErrorCode::NO_CLUSTER_FILE_FOUND, Finding::Named) => {
                format!("Unable to read cluster file `{path}': {code} {reason}\n")
            }
            _ => format!("Unexpected error loading cluster file `{path}': {code} {reason}\n"),
        }
    }
}

struct Program {
    settings: Settings,
    command_line: String,
}

fn show_saved(path: &str) -> io::Result<i32> {
    let reactor = Reactor::new(Pace::default(), Silence)?;
    Ok(match saved(&reactor, path.as_bytes()) {
        Saved::Shown(text) => {
            print!("{}", String::from_utf8_lossy(&text));
            0
        }
        Saved::Unreadable(mismatch) => {
            println!("Exception printing status: {mismatch}");
            1
        }
        Saved::Missing(fault) => {
            let ErrorCode(code) = fault.code;
            println!("Error printing status: {code} {}", fault.code.description());
            2
        }
    })
}

fn missing(what: &str) -> i32 {
    eprintln!("ERROR: {what} is not available in this fdbcli");
    FAILURE
}

fn stopped(name: &str, stop: Stop) -> io::Result<i32> {
    let usage = || Manual::usage(TITLE, name, USUAL_FILE);
    match stop {
        Stop::Misused => {
            print!("{}", usage());
            Ok(FAILURE)
        }
        Stop::Refused(complaint) => {
            eprint!("{complaint}");
            Ok(FAILURE)
        }
        Stop::Help => {
            print!("{}", usage());
            Ok(0)
        }
        Stop::Version => {
            print!("{TITLE}source version {PORTED_FROM}\nprotocol {PROTOCOL:x}\n");
            Ok(0)
        }
        Stop::BuildFlags => Ok(missing("--build-flags")),
        Stop::ShowStatus(path) => show_saved(&path),
    }
}

fn nowhere() -> Contact {
    Contact {
        primary: Address {
            flags: 0,
            ip: Ip::Four(0),
            port: 0,
            origin: Origin::Literal,
        },
        secondary: None,
    }
}

impl Program {
    fn missing(&self) -> Option<String> {
        let options = MISSING
            .iter()
            .filter(|(choice, _)| self.settings.has(*choice))
            .map(|(_, name)| (*name).to_owned());
        let knobs = self.settings.knobs.iter();
        let knobs = knobs.map(|knob| format!("--knob-{}", knob.name));
        let version = (self.settings.api_version != API_VERSION)
            .then(|| format!("--api-version {}", self.settings.api_version));
        options.chain(knobs).chain(version).next()
    }

    fn log(&self) -> io::Result<EventLog> {
        let text = |choice| self.settings.text(choice).filter(|text| !text.is_empty());
        let format = text(Choice::TraceFormat).and_then(|format| format.parse().ok());
        EventLog::open(LogSettings {
            directory: text(Choice::TraceDirectory).unwrap_or(".").into(),
            base: "trace".to_owned(),
            address: None,
            identifier: None,
            group: text(Choice::TraceGroup).unwrap_or("default").to_owned(),
            format: format.unwrap_or(Format::Xml),
            least_severity: Severity::Info,
            roll_bytes: LOG_ROLL,
            most_bytes: LOG_LIMIT,
            partial_suffix: String::new(),
        })
    }

    fn source(&self) -> Source {
        let commands = self.settings.text(Choice::Commands);
        match (commands, self.settings.has(Choice::WithoutStatus)) {
            (Some(commands), _) => Source::Given(Bytes::copy_from_slice(commands.as_bytes())),
            (None, true) => Source::Prompt(Greeting::WithoutStatus),
            (None, false) => Source::Prompt(Greeting::WithStatus),
        }
    }

    fn started(&self, database: &NativeDatabase, file: &ClusterFile) -> Event {
        Event::info(c"CLIProgramStart")
            .detail(c"SourceVersion", PORTED_FROM)
            .detail(c"Version", "7.3.63")
            .detail(c"PackageName", "7.3")
            .detail(c"ClusterFile", file.path.display().to_string())
            .detail(c"ConnectionString", database.record().cluster().to_string())
            .detail(c"CommandLine", self.command_line.clone())
    }

    fn converse(&self, journal: impl Journal + 'static) -> io::Result<i32> {
        let reactor = Reactor::new(Pace::default(), journal)?;
        let network = Native::open(reactor.clone(), Role::Client, nowhere(), USUAL);
        let file = ClusterFile::sought(&self.settings);
        match NativeDatabase::open(&network, file.path.clone()) {
            Err(fault) => {
                eprint!("{}", file.complaint(fault));
                Ok(FAILURE)
            }
            Ok(database) if is_encrypted(&database) => {
                eprintln!(
                    "ERROR: fdbcli is not configured with TLS, but all of the coordinators have \
                     TLS addresses."
                );
                Ok(FAILURE)
            }
            Ok(database) => {
                let source = self.source();
                if matches!(source, Source::Prompt(_)) {
                    println!("Using cluster file `{}'.", file.path.display());
                }
                database.host().report(self.started(&database, &file));
                self.serve(&reactor, database, source)
            }
        }
    }

    fn serve(
        &self,
        reactor: &Reactor,
        database: NativeDatabase,
        source: Source,
    ) -> io::Result<i32> {
        let desk = NativeDesk::new(&database, Terminal::open(reactor)?);
        let host = reactor.clone();
        let seconds = self.settings.timeout;
        let work = async move {
            let performed = async {
                let verdict = Shell::new(desk).run(source).await?;
                Ok(i32::from(verdict == Verdict::Failed))
            };
            let expired = async {
                match seconds {
                    0 => std::future::pending().await,
                    seconds => {
                        host.pause(seconds.into(), Priority::DEFAULT_DELAY).await?;
                        eprintln!("Specified timeout reached -- exiting...");
                        Ok(FAILURE)
                    }
                }
            };
            first(performed, expired).await
        };
        let outcome = reactor.block_on(work)?;
        database.close();
        Ok(outcome.unwrap_or_else(|fault| {
            let ErrorCode(code) = fault.code;
            eprintln!("ERROR: {} ({code})", fault.code.description());
            FAILURE
        }))
    }

    fn run(&self) -> io::Result<i32> {
        match (self.missing(), self.settings.has(Choice::Trace)) {
            (Some(option), _) => Ok(missing(&option)),
            (None, true) => self.converse(self.log()?),
            (None, false) => self.converse(Silence),
        }
    }
}

fn is_encrypted(database: &NativeDatabase) -> bool {
    let coordinators = database.record().cluster().coordinators;
    coordinators.iter().all(Address::is_encrypted)
}

pub fn run() -> ! {
    let words: Vec<String> = env::args().collect();
    let name = words.first().cloned().unwrap_or_default();
    let command_line = words.join(" ");
    let settings = Settings::read(words.into_iter().skip(1), |warning| eprint!("{warning}"));
    let outcome = match settings {
        Err(stop) => stopped(&name, stop),
        Ok(settings) => Program {
            settings,
            command_line,
        }
        .run(),
    };
    let code = outcome.unwrap_or_else(|error| {
        eprintln!("ERROR: {error}");
        FAILURE
    });
    io::Write::flush(&mut io::stdout()).unwrap_or_default();
    process::exit(code)
}
