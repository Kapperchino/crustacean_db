use std::{cell::RefCell, io, path::PathBuf, rc::Rc};

use crustacean_backup::tool::{choices::Choice, settings::Settings};
use crustacean_event_log::{
    format::Format,
    log::{EventLog, Settings as LogSettings},
};
use crustacean_reactor::journal::Journal;
use crustacean_runtime::event::{Event, Severity};

const LOG_ROLL: usize = 10 << 20;

#[derive(Clone, Default)]
pub struct LateJournal(Rc<RefCell<Option<EventLog>>>);

#[derive(Clone, Copy, Debug)]
pub struct Volume {
    pub base: &'static str,
    pub most_bytes: u64,
}

const USUAL: Volume = Volume {
    base: "trace",
    most_bytes: 100 << 20,
};

impl LateJournal {
    pub fn open(&self, settings: &Settings) -> io::Result<()> {
        match settings.has(Choice::Trace) {
            true => self.start(settings, USUAL),
            false => Ok(()),
        }
    }

    pub fn start(&self, settings: &Settings, volume: Volume) -> io::Result<()> {
        let text = |choice| settings.text(choice).filter(|text| !text.is_empty());
        let format = text(Choice::TraceFormat).and_then(|format| format.parse().ok());
        let log = EventLog::open(LogSettings {
            directory: PathBuf::from(text(Choice::TraceDirectory).unwrap_or(".")),
            base: volume.base.to_owned(),
            address: None,
            identifier: None,
            group: text(Choice::TraceGroup).unwrap_or("default").to_owned(),
            format: format.unwrap_or(Format::Xml),
            least_severity: Severity::Info,
            roll_bytes: LOG_ROLL,
            most_bytes: volume.most_bytes,
            partial_suffix: String::new(),
        })?;
        self.0.replace(Some(log));
        Ok(())
    }
}

impl Journal for LateJournal {
    fn notices(&self, severity: Severity) -> bool {
        let log = self.0.borrow();
        log.as_ref().is_some_and(|log| log.notices(severity))
    }

    fn write(&self, time: f64, event: Event) {
        let log = self.0.borrow();
        log.iter().for_each(|log| log.write(time, event.clone()));
    }

    fn flush(&self, time: f64) {
        self.0.borrow().iter().for_each(|log| log.flush(time));
    }
}
