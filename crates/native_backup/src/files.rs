use std::{
    env,
    io::{self, Write},
    process,
};

use crustacean_backup::tool::{
    files::{
        assignment::{FileAssignment, FileErrand},
        conversion::Conversion,
        converting::ConvertKnobs,
        inspection::Search,
    },
    front::Exit,
};
use crustacean_runtime::{event::Event, host::Host};

use crate::{
    journal::Volume,
    stage::{Stage, build, security},
    terminal::SystemTerminal,
};

const SUCCESS: i32 = 0;
const FAILURE: i32 = 1;
const KNOBS: ConvertKnobs = ConvertKnobs {
    protocol: 0x0FDB_00B0_7300_0000,
    chunk_bytes: 10_000,
    versions_per_hash: 1_000_000,
    block_bytes: 1 << 20,
};
const CONVERTED: Volume = Volume {
    base: "convert",
    most_bytes: 10 << 20,
};
const DECODED: Volume = Volume {
    base: "decode",
    most_bytes: 500 << 20,
};

fn perform(errand: FileErrand, command_line: &str) -> io::Result<i32> {
    let settings = errand.settings().clone();
    match (settings.knobs.first(), security(&settings)) {
        (Some(knob), _) => {
            let name = &knob.name;
            eprintln!("ERROR: --knob-{name} is not available in this program yet");
            Ok(FAILURE)
        }
        (None, Err(_)) => Ok(FAILURE),
        (None, Ok(security)) => {
            let volume = match &errand {
                FileErrand::Convert(_) => CONVERTED,
                FileErrand::Inspect(_) => DECODED,
            };
            let stage = Stage::open(&settings, security, None)?;
            stage.journal.start(&settings, volume)?;
            stage.host.report(Stage::started(command_line));
            let prepared = FileAssignment::prepare(stage.office.clone(), errand);
            Ok(match prepared {
                Err(fault) => {
                    eprintln!("ERROR: {}", fault.code.description());
                    FAILURE
                }
                Ok(assignment) => {
                    let work = async move { assignment.run(KNOBS).await };
                    let outcome = stage.reactor.block_on(work)?;
                    outcome.unwrap_or_else(|fault| {
                        let event = Event::error(c"StopAfterError").unnamed();
                        stage.host.report(event.because(fault));
                        eprintln!("Fatal Error: {}", fault.code.description());
                    });
                    SUCCESS
                }
            })
        }
    }
}

fn run(receive: impl FnOnce(&str, Vec<String>) -> Result<FileErrand, Exit>) -> ! {
    let words: Vec<String> = env::args().collect();
    let command_line = words.join(" ");
    let received = receive(&build(), words.into_iter().skip(1).collect());
    let outcome = match received {
        Err(exit) => Ok(exit.code()),
        Ok(errand) => perform(errand, &command_line),
    };
    let code = outcome.unwrap_or_else(|error| {
        eprintln!("ERROR: {error}");
        FAILURE
    });
    io::stdout().flush().unwrap_or_default();
    process::exit(code)
}

pub fn convert() -> ! {
    run(|build, words| {
        let conversion = Conversion::receive(&SystemTerminal, build, words);
        conversion.map(FileErrand::Convert)
    })
}

pub fn decode() -> ! {
    run(|build, words| Search::receive(&SystemTerminal, build, words).map(FileErrand::Inspect))
}
