use std::{
    fs,
    io::{self, Write},
};

use crustacean_backup::{
    container::telling::Calendar,
    local_time::LocalTime,
    tool::console::{Console, Terminal},
};
use crustacean_runtime::fault::Fault;

const MOST_BYTES: u64 = 64 << 20;

#[derive(Clone, Copy)]
pub struct SystemTerminal;

fn write(mut stream: impl Write, line: &str) {
    let written = stream.write_all(line.as_bytes());
    written.and_then(|()| stream.flush()).unwrap_or_default();
}

impl Console for SystemTerminal {
    fn say(&self, line: &str) {
        write(io::stdout(), line);
    }

    fn complain(&self, line: &str) {
        write(io::stderr(), line);
    }

    fn reason(&self, fault: Fault) -> String {
        fault.code.description().to_string()
    }
}

impl Terminal for SystemTerminal {
    fn read(&self, path: &str) -> Result<Vec<u8>, Fault> {
        let bytes = fs::metadata(path).map_err(|_| Fault::MISSING)?.len();
        match bytes <= MOST_BYTES {
            true => fs::read(path).map_err(|_| Fault::IO),
            false => Err(Fault::IO),
        }
    }
}

#[derive(Clone, Copy)]
pub struct WallCalendar {
    pub versions_per_second: i64,
}

impl Calendar for WallCalendar {
    fn dated(&self, epochs: i64) -> String {
        LocalTime(epochs).to_string()
    }

    fn versions_per_second(&self) -> i64 {
        self.versions_per_second
    }
}
