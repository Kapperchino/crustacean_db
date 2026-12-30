use std::path::PathBuf;

use crustacean_backup::tool::{choices::Choice, settings::Settings};
use crustacean_event_log::{format::Format, log::Settings as LogSettings};
use crustacean_runtime::event::Severity;

const LOG_ROLL: usize = 10 << 20;

#[derive(Clone, Copy, Debug)]
pub struct Volume {
    pub base: &'static str,
    pub most_bytes: u64,
}

const USUAL: Volume = Volume {
    base: "trace",
    most_bytes: 100 << 20,
};

impl Volume {
    pub fn of(self, settings: &Settings) -> LogSettings {
        let text = |choice| settings.text(choice).filter(|text| !text.is_empty());
        let format = text(Choice::TraceFormat).and_then(|format| format.parse().ok());
        LogSettings {
            directory: PathBuf::from(text(Choice::TraceDirectory).unwrap_or(".")),
            base: self.base.to_owned(),
            address: None,
            identifier: None,
            group: text(Choice::TraceGroup).unwrap_or("default").to_owned(),
            format: format.unwrap_or(Format::Xml),
            least_severity: Severity::Info,
            roll_bytes: LOG_ROLL,
            most_bytes: self.most_bytes,
            partial_suffix: String::new(),
        }
    }
}

pub fn asked_for(settings: &Settings) -> Option<LogSettings> {
    settings.has(Choice::Trace).then(|| USUAL.of(settings))
}
