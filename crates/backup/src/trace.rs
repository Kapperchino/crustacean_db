use std::{
    ffi::CStr,
    fmt::{Display, Formatter, Result, Write},
};

use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::Host,
};

pub struct Printable<'a>(pub &'a [u8]);

impl Display for Printable<'_> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> Result {
        self.0.iter().try_for_each(|byte| match byte {
            b'\\' => formatter.write_str("\\\\"),
            b' '..=b'~' => formatter.write_char(char::from(*byte)),
            _ => write!(formatter, "\\x{byte:02x}"),
        })
    }
}

pub struct Bounds<'a>(pub &'a KeyRange);

impl Display for Bounds<'_> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> Result {
        let [begin, end] = [self.0.begin(), self.0.end()].map(|key| Printable(key));
        write!(formatter, "{{ begin={begin}  end={end} }}")
    }
}

pub struct Stretch<'a>(pub &'a KeyRange);

impl Display for Stretch<'_> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> Result {
        let [begin, end] = [self.0.begin(), self.0.end()].map(|key| Printable(key));
        write!(formatter, "{begin} - {end}")
    }
}

pub fn stretches(ranges: &[KeyRange]) -> String {
    ranges
        .iter()
        .map(|range| format!("{} ", Stretch(range)))
        .collect()
}

pub struct Grouped<'a>(pub &'a [u8]);

impl Display for Grouped<'_> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> Result {
        self.0.iter().enumerate().try_for_each(|(index, byte)| {
            let mark = match (index, index % 4) {
                (12, _) => " |",
                (24, _) => " @",
                (_, 0) => " ",
                _ => "",
            };
            write!(formatter, "{mark}{byte:02x}")
        })
    }
}

pub fn unsigned(severity: Severity, kind: &'static CStr) -> Event {
    Event::new(severity, kind).by(Reporter::Nobody)
}

pub fn expose(host: &impl Host, kind: &'static CStr) -> impl Fn(Fault) {
    move |fault| host.report(unsigned(Severity::Info, kind).because(fault))
}

pub fn blame(host: &impl Host, event: Event, fault: Fault) {
    if fault.code != ErrorCode::OPERATION_CANCELLED {
        host.report(event.because(fault));
    }
}
