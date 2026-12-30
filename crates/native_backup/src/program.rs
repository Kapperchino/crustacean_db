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
    office::OfficeKnobs,
    program::Action,
};
use crustacean_core::error::ErrorCode;
use crustacean_native_database::{
    client_log::{PACKAGE, PORTED_FROM, RELEASE},
    cluster_file::USUAL_FILE,
};
use crustacean_native_vitals::{
    guard::{Conclusion, MemoryLimit, OUT_OF_MEMORY},
    testimony::testify,
};
use crustacean_runtime::{fault::Fault, host::Host};
use crustacean_tls::settings::Settings as Security;

use crate::{
    journal::asked_for,
    office::TIME_FORMAT,
    settings::Tuning,
    stage::{Stage, build, security},
    terminal::SystemTerminal,
};

const PROTOCOL: u64 = 0x0FDB_00B0_7300_0000;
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
const USUAL_MEMORY: i64 = 8 << 30;

fn manual(usual: &OfficeKnobs) -> Manual {
    Manual {
        release: Release {
            package: PACKAGE.to_owned(),
            version: RELEASE.to_owned(),
            source: PORTED_FROM.to_owned(),
            protocol: PROTOCOL,
            build: build(),
        },
        cluster_file: USUAL_FILE.to_owned(),
        time_format: TIME_FORMAT.to_owned(),
        interval_seconds: usual.interval_seconds,
        url_forms: URL_FORMS.map(str::to_owned).to_vec(),
    }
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

fn perform(errand: Errand, security: Security, command_line: &str) -> io::Result<i32> {
    let proxy = errand.settings.proxy.as_ref();
    let proxy = proxy.map(|proxy| proxy.text().to_owned());
    let agent_proxy = proxy
        .clone()
        .filter(|_| errand.action == Action::RunBackupAgent);
    let memory = errand.settings.number(Choice::Memory);
    let memory = memory.unwrap_or(USUAL_MEMORY);
    let Stage {
        reactor,
        host,
        office,
        ..
    } = Stage::open(
        &errand.settings,
        security,
        agent_proxy,
        asked_for(&errand.settings),
    )?;
    let started = Stage::started(command_line)
        .detail(c"MemoryLimit", memory)
        .detail(c"Proxy", proxy.unwrap_or_default());
    host.report(started);
    let code = match Assignment::prepare(office.clone(), errand) {
        Err(Halt::Refused) => FAILURE,
        Err(Halt::Failed(_)) => MAIN_FAILURE,
        Ok(assignment) => {
            testify(host.clone());
            let guard = MemoryLimit(memory as u64);
            let work = guard.guard(host, async move { assignment.run().await });
            match reactor.block_on(work)? {
                Ok(Conclusion::OutOfMemory) => OUT_OF_MEMORY,
                Ok(Conclusion::Finished(()) | Conclusion::Orphaned) => SUCCESS,
                Err(fault) => concluded(Err(fault)),
            }
        }
    };
    office.close();
    Ok(code)
}

pub fn run() -> ! {
    let words: Vec<String> = env::args().collect();
    let command_line = words.join(" ");
    let usual = Tuning::default().office;
    let manual = manual(&usual);
    let front = Front {
        terminal: &SystemTerminal,
        manual: &manual,
        versions_per_second: usual.versions_per_second,
    };
    let (name, words) = words
        .split_first()
        .map_or(("", &[][..]), |(name, words)| (name.as_str(), words));
    let received = front.receive(name, words);
    let outcome = match received {
        Err(exit) => Ok(exit.code()),
        Ok(errand) => match security(&errand.settings) {
            Err(_) => Ok(FAILURE),
            Ok(security) => perform(errand, security, &command_line),
        },
    };
    let code = outcome.unwrap_or_else(|error| {
        eprintln!("ERROR: {error}");
        FAILURE
    });
    io::stdout().flush().unwrap_or_default();
    process::exit(code)
}
