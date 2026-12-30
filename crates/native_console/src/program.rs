use std::{env, io, process};

use bytes::Bytes;
use crustacean_console::{
    commands::status::{Saved, saved},
    desk::Verdict,
    manual::Manual,
    settings::{Choice, Knob, Settings, Stop},
    shell::{Greeting, Shell, Source},
};
use crustacean_core::{address::NOWHERE, error::ErrorCode};
use crustacean_event_log::{format::Format, log::Settings as LogSettings};
use crustacean_knobs::book::Refusal;
use crustacean_native_client::race::first;
use crustacean_native_database::{
    client_book::ClientBook,
    client_journal::ClientJournal,
    client_log::{API_VERSION, PACKAGE, PORTED_FROM, RELEASE, unix_seconds},
    cluster_file::{ClusterFile, USUAL_FILE},
    database::NativeDatabase,
};
use crustacean_native_network::{cluster::Coordinator, station::Native};
use crustacean_native_vitals::{
    guard::{Conclusion, MemoryLimit, OUT_OF_MEMORY},
    testimony::testify,
};
use crustacean_reactor::{
    journal::Silence,
    reactor::{Pace, Reactor},
};
use crustacean_runtime::{
    event::{Event, Length, Severity},
    host::Host,
    priority::Priority,
};
use crustacean_tls::settings::{Settings as Security, Wish};
use crustacean_transport::station::Role;

use crate::{desk::NativeDesk, terminal::Terminal};

const TITLE: &str = "FoundationDB CLI 7.3 (v7.3.63)\n";
const PROTOCOL: u64 = 0x0FDB_00B0_7300_0000;
const LOG_ROLL: usize = 10 << 20;
const LOG_LIMIT: u64 = 100 << 20;
const LONGEST_COMMAND: i32 = 10_000;
const FAILURE: i32 = 1;

const SECURITY: [(Choice, Wish); 5] = [
    (Choice::TlsCertificates, Wish::Certificate),
    (Choice::TlsKey, Wish::Key),
    (Choice::TlsAuthorities, Wish::Authorities),
    (Choice::TlsPassword, Wish::Password),
    (Choice::TlsPeers, Wish::Peers),
];
const MISSING: [(Choice, &str); 3] = [
    (Choice::BuildFlags, "--build-flags"),
    (Choice::DescribeSecurity, "--debug-tls"),
    (Choice::FutureProtocol, "--use-future-protocol-version"),
];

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

impl Program {
    fn missing(&self) -> Option<String> {
        let options = MISSING
            .iter()
            .filter(|(choice, _)| self.settings.has(*choice))
            .map(|(_, name)| (*name).to_owned());
        let version = (self.settings.api_version != API_VERSION)
            .then(|| format!("--api-version {}", self.settings.api_version));
        options.chain(version).next()
    }

    fn book(&self) -> ClientBook {
        let given = self.settings.knobs.iter();
        let book = given.fold(ClientBook::default(), |mut book, Knob { name, value }| {
            let name = name.to_ascii_lowercase().replace('-', "_");
            match book.turn(&name, value) {
                Ok(()) => {}
                Err(Refusal::Unknown) => eprintln!("WARNING: Invalid knob option '{name}'"),
                Err(Refusal::Unreadable) => {
                    eprintln!("WARNING: Invalid value '{value}' for knob option '{name}'");
                }
            }
            book
        });
        book.idle().for_each(|name| {
            eprintln!("WARNING: knob option '{name}' has no effect in this program");
        });
        book
    }

    fn log(&self) -> LogSettings {
        let text = |choice| self.settings.text(choice).filter(|text| !text.is_empty());
        let format = text(Choice::TraceFormat).and_then(|format| format.parse().ok());
        LogSettings {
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
        }
    }

    fn security(&self) -> Security {
        let wishes = SECURITY.into_iter().filter_map(|(choice, wish)| {
            let text = self.settings.text(choice)?;
            (!text.is_empty()).then_some((wish, text))
        });
        let knobs = self.settings.knobs.iter();
        let knobs = knobs.map(|knob| (knob.name.as_str(), knob.value.as_str()));
        Security::wished(wishes).tuned(knobs)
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
            .detail(c"Version", RELEASE)
            .detail(c"PackageName", PACKAGE)
            .detail(c"ActualTime", unix_seconds())
            .limited_to(Length::AnyWithDetailsUpTo(LONGEST_COMMAND))
            .detail(c"ClusterFile", file.path.display().to_string())
            .detail(c"ConnectionString", database.record().cluster().to_string())
            .detail(c"CommandLine", self.command_line.clone())
            .tracked("ProgramStart".to_owned())
    }

    fn converse(&self) -> io::Result<i32> {
        let log = self.settings.has(Choice::Trace).then(|| self.log());
        let journal = ClientJournal::new(API_VERSION, log);
        let reactor = Reactor::new(Pace::default(), journal.clone())?;
        let (security, book) = (self.security(), self.book());
        let is_open = security.is_empty();
        let network = Native::open(
            reactor.clone(),
            Role::Client,
            NOWHERE,
            book.knobs(),
            security,
        );
        let file = ClusterFile::sought(self.settings.text(Choice::ClusterFile));
        match NativeDatabase::open(&network, file.path.clone()) {
            Err(fault) => {
                eprint!("{}", file.complaint(fault));
                Ok(FAILURE)
            }
            Ok(_) if !network.station().is_secured() => {
                let ErrorCode(code) = ErrorCode::TLS_ERROR;
                eprintln!("ERROR: {} ({code})", ErrorCode::TLS_ERROR.description());
                Ok(FAILURE)
            }
            Ok(database) if is_open && is_encrypted(&database) => {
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
                let cluster = database.record().cluster();
                journal.open_at(database.host().now(), &cluster)?;
                database.host().report(self.started(&database, &file));
                let served = self.serve(&reactor, database, source);
                journal.close();
                served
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
        testify(reactor.clone());
        let guard = MemoryLimit(self.settings.memory);
        let outcome = reactor.block_on(guard.guard(reactor.clone(), work))?;
        database.close();
        Ok(match outcome {
            Ok(Conclusion::Finished(code)) => code,
            Ok(Conclusion::OutOfMemory) => OUT_OF_MEMORY,
            Ok(Conclusion::Orphaned) => 0,
            Err(fault) => {
                let ErrorCode(code) = fault.code;
                eprintln!("ERROR: {} ({code})", fault.code.description());
                FAILURE
            }
        })
    }

    fn run(&self) -> io::Result<i32> {
        match self.missing() {
            Some(option) => Ok(missing(&option)),
            None => self.converse(),
        }
    }
}

fn is_encrypted(database: &NativeDatabase) -> bool {
    let coordinators = database.record().cluster().coordinators();
    coordinators.iter().all(Coordinator::is_encrypted)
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
