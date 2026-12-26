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

const LEAST_FIXED: i32 = -4;
const DIGITS: i32 = 6;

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

pub struct General(pub f64);

impl Display for General {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> Result {
        let scientific = format!("{:.*e}", DIGITS as usize - 1, self.0);
        let (mantissa, exponent) = scientific.split_once('e').unwrap_or((&scientific, "0"));
        let exponent: i32 = exponent.parse().map_err(|_| std::fmt::Error)?;
        let shortened = |text: &str| match text.contains('.') {
            true => text.trim_end_matches('0').trim_end_matches('.').to_string(),
            false => text.to_string(),
        };
        match (LEAST_FIXED..DIGITS).contains(&exponent) {
            true => {
                let decimals = (DIGITS - 1 - exponent) as usize;
                formatter.write_str(&shortened(&format!("{:.decimals$}", self.0)))
            }
            false => write!(formatter, "{}e{exponent:+03}", shortened(mantissa)),
        }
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
