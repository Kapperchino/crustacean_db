use std::ops::RangeInclusive;

use crustacean_core::error::ErrorCode;
use crustacean_runtime::event::{Event, Severity};

use crate::wishes::{Parameter, Refusal};

const ANY_SIZE: RangeInclusive<i64> = 0..=i64::MAX;
const KNOB: i32 = 40;
const PERCENTAGE: RangeInclusive<i64> = 0..=100;
const TRACE_FORMATS: [&[u8]; 2] = [b"xml", b"json"];
const TRACE_CLOCKS: [&[u8]; 2] = [b"now", b"realtime"];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Aspect {
    Nothing,
    TraceDirectory,
    TraceRollSize,
    TraceLogsSize,
    TraceFormat,
    TraceIdentifier,
    TraceLogGroup,
    TraceClock,
    TraceSuffix,
    TraceFromSetup,
    Knob,
    CertificatePath,
    CertificateBytes,
    AuthorityPath,
    AuthorityBytes,
    KeyPassword,
    KeyPath,
    KeyBytes,
    PeerRules,
    FaultInjection,
    FaultlessRun,
    SectionActivation,
    SectionFiring,
    Statistics,
    SupportedVersions,
    RunLoopProfiling,
    Tracer,
    SecondaryClient,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i64)]
pub enum Tracer {
    Disabled,
    Unreliable,
    LogFile = 3,
}

impl From<i64> for Tracer {
    fn from(number: i64) -> Self {
        [Self::Unreliable, Self::LogFile]
            .into_iter()
            .find(|tracer| *tracer as i64 == number)
            .unwrap_or(Self::Disabled)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Setting<'a> {
    pub aspect: Aspect,
    pub number: i64,
    pub text: &'a [u8],
    pub value: &'a [u8],
}

impl From<Aspect> for Setting<'_> {
    fn from(aspect: Aspect) -> Self {
        Self {
            aspect,
            number: 0,
            text: b"",
            value: b"",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Complaint {
    Silent,
    Spoken(String),
}

type Asked<'a> = Result<Setting<'a>, Complaint>;

impl From<Refusal> for Complaint {
    fn from(_: Refusal) -> Self {
        Self::Silent
    }
}

impl From<Complaint> for ErrorCode {
    fn from(_: Complaint) -> Self {
        Self::INVALID_OPTION_VALUE
    }
}

fn spoken(message: &str, value: &[u8]) -> Complaint {
    Complaint::Spoken(format!("{message}: `{}'", String::from_utf8_lossy(value)))
}

fn one_of<'a>(known: &[&[u8]], value: &'a [u8], message: &str) -> Result<&'a [u8], Complaint> {
    known
        .contains(&&value.to_ascii_lowercase()[..])
        .then_some(value)
        .ok_or_else(|| spoken(message, value))
}

fn identifier(value: &[u8], longest: usize) -> Result<&[u8], Complaint> {
    let is_plain = value
        .iter()
        .all(|byte| byte.is_ascii_alphanumeric() || *byte == b'_');
    match (value.len() > longest, is_plain) {
        (true, _) => Err("Trace file identifier provided is too long."),
        (false, false) => {
            Err("Trace file identifier should only contain alphanumerics and underscores.")
        }
        (false, true) => Ok(value),
    }
    .map_err(|message| Complaint::Spoken(message.into()))
}

fn tracer(value: &[u8]) -> Result<Tracer, Complaint> {
    match value {
        b"none" | b"disabled" => Ok(Tracer::Disabled),
        b"logfile" | b"file" | b"log_file" => Ok(Tracer::LogFile),
        b"network_lossy" => Ok(Tracer::Unreliable),
        _ => Err(spoken("ERROR: Unknown or unsupported tracer", value)),
    }
}

fn knob(text: &[u8]) -> Result<Setting<'_>, Complaint> {
    let place = text.iter().position(|byte| *byte == b'=');
    let place = place.ok_or(Complaint::Silent)?;
    Ok(Setting {
        text: &text[..place],
        value: &text[place + 1..],
        ..Aspect::Knob.into()
    })
}

pub fn notices(option: i32, parameter: Parameter<'_>, asked: &Asked<'_>) -> Vec<Event> {
    let told = |event: Event, text: &[u8]| event.detail(c"KnobString", text);
    match (option, parameter.0, asked) {
        (KNOB, Some(text), Ok(_)) => vec![told(Event::info(c"SetKnob"), text)],
        (KNOB, Some(text), Err(_)) => {
            let refused = Event::new(Severity::Alarm, c"InvalidKnobString");
            vec![told(Event::info(c"SetKnob"), text), told(refused, text)]
        }
        _ => Vec::new(),
    }
}

impl<'a> Setting<'a> {
    pub fn asked(option: i32, parameter: Parameter<'a>, longest_identifier: usize) -> Asked<'a> {
        let textual = |aspect: Aspect| {
            Ok(Self {
                text: parameter.present()?,
                ..aspect.into()
            })
        };
        let checked = |aspect: Aspect, check: &dyn Fn(&'a [u8]) -> Result<&'a [u8], Complaint>| {
            Ok(Self {
                text: check(parameter.present()?)?,
                ..aspect.into()
            })
        };
        let numeric = |aspect: Aspect, range| {
            Ok(Self {
                number: parameter.number(range)?,
                ..aspect.into()
            })
        };
        let plain = |aspect: Aspect| Ok(aspect.into());
        match option {
            30 => Ok(Self {
                text: parameter.0.unwrap_or_default(),
                ..Aspect::TraceDirectory.into()
            }),
            31 => numeric(Aspect::TraceRollSize, ANY_SIZE),
            32 => numeric(Aspect::TraceLogsSize, ANY_SIZE),
            33 => Ok(parameter.0.map_or(Aspect::Nothing.into(), |text| Self {
                text,
                ..Aspect::TraceLogGroup.into()
            })),
            34 => checked(Aspect::TraceFormat, &|value| {
                one_of(&TRACE_FORMATS, value, "Unrecognized trace format")
            }),
            35 => checked(Aspect::TraceClock, &|value| {
                one_of(&TRACE_CLOCKS, value, "Unrecognized trace clock source")
            }),
            36 => checked(Aspect::TraceIdentifier, &|value| {
                identifier(value, longest_identifier)
            }),
            38 => plain(Aspect::TraceFromSetup),
            39 => textual(Aspect::TraceSuffix),
            KNOB => knob(parameter.present()?),
            41 => Ok(parameter.present().map(|_| Aspect::Nothing.into())?),
            42 => textual(Aspect::CertificateBytes),
            43 => textual(Aspect::CertificatePath),
            45 => textual(Aspect::KeyBytes),
            46 => textual(Aspect::KeyPath),
            47 => textual(Aspect::PeerRules),
            52 => textual(Aspect::AuthorityBytes),
            53 => textual(Aspect::AuthorityPath),
            54 => textual(Aspect::KeyPassword),
            70 => Ok(parameter.absent().map(|()| Aspect::Statistics.into())?),
            71 => Ok(parameter
                .absent()
                .map(|()| Aspect::RunLoopProfiling.into())?),
            80 => plain(Aspect::FaultInjection),
            81 => plain(Aspect::FaultlessRun),
            82 => numeric(Aspect::SectionActivation, PERCENTAGE),
            83 => numeric(Aspect::SectionFiring, PERCENTAGE),
            90 => Ok(Self {
                number: tracer(parameter.present()?)? as i64,
                ..Aspect::Tracer.into()
            }),
            1000 => textual(Aspect::SupportedVersions),
            1001 => plain(Aspect::SecondaryClient),
            _ => plain(Aspect::Nothing),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum TraceStep {
    Nothing,
    AddAddress,
    Open,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TraceLog {
    Unwanted,
    Closed,
    WithoutAddress,
    Complete,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cluster {
    Known,
    Unknown,
}

impl TraceStep {
    pub fn next(log: TraceLog, cluster: Cluster) -> Self {
        match (log, cluster) {
            (TraceLog::Closed, _) => Self::Open,
            (TraceLog::WithoutAddress, Cluster::Known) => Self::AddAddress,
            (TraceLog::WithoutAddress, Cluster::Unknown)
            | (TraceLog::Unwanted | TraceLog::Complete, _) => Self::Nothing,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn asked(option: i32, value: Option<&[u8]>) -> Result<Setting<'_>, Complaint> {
        Setting::asked(option, Parameter(value), 8)
    }

    fn texts(option: i32, value: &[u8]) -> Option<(Aspect, Vec<u8>, Vec<u8>)> {
        let setting = asked(option, Some(value)).ok()?;
        Some((
            setting.aspect,
            setting.text.to_vec(),
            setting.value.to_vec(),
        ))
    }

    #[test]
    fn a_directory_and_a_group_may_be_missing() {
        assert_eq!(asked(30, None), Ok(Aspect::TraceDirectory.into()));
        assert_eq!(asked(33, None), Ok(Aspect::Nothing.into()));
        assert_eq!(asked(39, None), Err(Complaint::Silent));
        assert_eq!(asked(41, None), Err(Complaint::Silent));
    }

    #[test]
    fn only_known_words_are_accepted() {
        assert!(texts(34, b"JSON").is_some() && texts(35, b"realtime").is_some());
        let format = Complaint::Spoken("Unrecognized trace format: `yaml'".into());
        assert_eq!(asked(34, Some(b"yaml")), Err(format));
        assert_eq!(asked(90, Some(b"file")).unwrap().number, 3);
        assert!(asked(90, Some(b"udp")).is_err());
    }

    #[test]
    fn an_identifier_is_short_and_plain() {
        assert!(asked(36, Some(b"ab_9")).is_ok() && asked(36, Some(b"")).is_ok());
        assert!(asked(36, Some(b"a-b")).is_err() && asked(36, Some(b"abcdefghi")).is_err());
    }

    #[test]
    fn a_knob_is_split_at_the_first_equals_sign() {
        let split = (Aspect::Knob, b"a".to_vec(), b"b=c".to_vec());
        assert_eq!(texts(40, b"a=b=c"), Some(split));
        assert_eq!(texts(40, b"a"), None);
        let told = |text| notices(40, Parameter(Some(text)), &asked(40, Some(text))).len();
        assert_eq!((told(b"a=1"), told(b"a")), (1, 2));
    }

    #[test]
    fn numbers_stay_in_their_range() {
        let percent = |number: i64| asked(82, Some(&number.to_le_bytes())).map(|set| set.number);
        assert_eq!(percent(100), Ok(100));
        assert!(percent(101).is_err() && percent(-1).is_err());
        assert!(asked(31, Some(b"1")).is_err());
    }

    #[test]
    fn traces_are_opened_once_and_learn_their_address_later() {
        use {Cluster::*, TraceLog::*};
        let steps = [
            (Unwanted, Known, TraceStep::Nothing),
            (Closed, Unknown, TraceStep::Open),
            (WithoutAddress, Unknown, TraceStep::Nothing),
            (WithoutAddress, Known, TraceStep::AddAddress),
            (Complete, Known, TraceStep::Nothing),
        ];
        for (log, cluster, step) in steps {
            assert_eq!(TraceStep::next(log, cluster), step);
        }
    }
}
