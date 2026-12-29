use std::{
    env,
    io::{self, Write},
    process,
};

use crustacean_backup::tool::{
    assignment::{Assignment, Halt},
    choices::Choice,
    front::{Errand, Front},
    manual::{Manual, Release},
    program::{Action, Program},
};
use crustacean_core::{
    address::{Address, Contact, Ip, Origin},
    error::ErrorCode,
};
use crustacean_native_network::{rules::USUAL, station::Native};
use crustacean_reactor::{
    offload::Offload,
    reactor::{Pace, Reactor},
};
use crustacean_runtime::{event::Event, fault::Fault, host::Host};
use crustacean_transport::station::Role;

use crate::{
    cluster_file::USUAL_FILE,
    journal::LateJournal,
    office::{NativeOffice, TIME_FORMAT, VERSION},
    settings::OFFICE,
    terminal::SystemTerminal,
};

const PORTED_FROM: &str = "5140696da2df47c143ae74c0f4207b65d0d94876";
const PROTOCOL: u64 = 0x0FDB_00B0_7300_0000;
const THREADS: usize = 16;
const SUCCESS: i32 = 0;
const FAILURE: i32 = 1;
const MAIN_FAILURE: i32 = 10;
const REBOOT: ErrorCode = ErrorCode(1207);
const REBOOT_EMPTY: ErrorCode = ErrorCode(1208);
const LOCAL_SETTINGS_CHANGED: ErrorCode = ErrorCode(1056);
const URL_FORMS: [&str; 2] = [
    "file://</path/to/base/dir/>",
    "blobstore://<api_key>:<secret>:<security_token>@<host>[:<port>]/<name>[?<param>=<value>[&<param>=<value>]...] (Note: The 'bucket' parameter is required.)",
];
const MISSING: [(Choice, &str); 6] = [
    (Choice::Memory, "--memory"),
    (Choice::VirtualMemory, "--memory-vsize"),
    (Choice::TlsCertificates, "--tls-certificate-file"),
    (Choice::TlsKey, "--tls-key-file"),
    (Choice::TlsPeers, "--tls-verify-peers"),
    (Choice::TlsAuthorities, "--tls-ca-file"),
];

fn manual() -> Manual {
    let build = format!(
        "{{\n    \"fdb_version\" : \"{VERSION}\",\n    \"git_hash\" : \"{PORTED_FROM}\"\n}}\n"
    );
    Manual {
        release: Release {
            package: "7.3".to_owned(),
            version: VERSION.to_owned(),
            source: PORTED_FROM.to_owned(),
            protocol: PROTOCOL,
            build,
        },
        cluster_file: USUAL_FILE.to_owned(),
        time_format: TIME_FORMAT.to_owned(),
        interval_seconds: OFFICE.interval_seconds,
        url_forms: URL_FORMS.map(str::to_owned).to_vec(),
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

fn missing(errand: &Errand) -> Option<String> {
    let settings = &errand.settings;
    let options = MISSING.iter().filter(|(choice, _)| settings.has(*choice));
    let knobs = settings.knobs.iter();
    let knobs = knobs.map(|knob| format!("--knob-{}", knob.name));
    let fast = (errand.program == Program::ParallelRestore).then(|| "fast restore".to_owned());
    options
        .map(|(_, name)| (*name).to_owned())
        .chain(knobs)
        .chain(fast)
        .next()
}

fn concluded(outcome: Result<(), Fault>) -> i32 {
    match outcome.map_err(|fault| fault.code) {
        Ok(())
        | Err(REBOOT | REBOOT_EMPTY | LOCAL_SETTINGS_CHANGED | ErrorCode::OPERATION_CANCELLED) => {
            SUCCESS
        }
        Err(code) => {
            eprintln!("Fatal Error: {}", code.description());
            FAILURE
        }
    }
}

fn perform(errand: Errand, command_line: &str) -> io::Result<i32> {
    let journal = LateJournal::default();
    let reactor = Reactor::new(Pace::default(), journal.clone())?;
    let network = Native::open(reactor.clone(), Role::Client, nowhere(), USUAL);
    let offload = Offload::with_threads(THREADS, reactor.bell())?;
    let host = network.station().clone();
    let proxy = errand.settings.proxy.as_ref();
    let proxy = proxy.filter(|_| errand.action == Action::RunBackupAgent);
    let office = NativeOffice::new(
        network.clone(),
        host.clone(),
        offload,
        journal,
        errand.settings.clone(),
        proxy.map(|proxy| proxy.text().to_owned()),
    );
    let started = Event::info(c"ProgramStart")
        .detail(c"SourceVersion", PORTED_FROM)
        .detail(c"Version", VERSION)
        .detail(c"PackageName", "7.3")
        .detail(c"CommandLine", command_line.to_owned());
    let code = match Assignment::prepare(office.clone(), errand) {
        Err(Halt::Refused) => FAILURE,
        Err(Halt::Failed(_)) => MAIN_FAILURE,
        Ok(assignment) => {
            host.report(started);
            concluded(reactor.block_on(async move { assignment.run().await })?)
        }
    };
    office.close();
    Ok(code)
}

pub fn run() -> ! {
    let words: Vec<String> = env::args().collect();
    let command_line = words.join(" ");
    let manual = manual();
    let front = Front {
        terminal: &SystemTerminal,
        manual: &manual,
        versions_per_second: OFFICE.versions_per_second,
    };
    let (name, words) = words
        .split_first()
        .map_or(("", &[][..]), |(name, words)| (name.as_str(), words));
    let received = front.receive(name, words);
    let outcome = match received.map(|errand| (missing(&errand), errand)) {
        Err(exit) => Ok(exit.code()),
        Ok((Some(option), _)) => {
            eprintln!("ERROR: {option} is not available in this program yet");
            Ok(FAILURE)
        }
        Ok((None, errand)) => perform(errand, &command_line),
    };
    let code = outcome.unwrap_or_else(|error| {
        eprintln!("ERROR: {error}");
        FAILURE
    });
    io::stdout().flush().unwrap_or_default();
    process::exit(code)
}
