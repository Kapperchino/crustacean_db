use std::iter::successors;

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::Host,
};

use crate::{
    cluster::{Row, Section},
    limit::Urgency,
};

pub const THROTTLES: Section = Section {
    begin: b"\xff\x02/throttledTags/tag/",
    end: b"\xff\x02/throttledTags/tag0",
};
pub const SIGNAL: &[u8] = b"\xff\x02/throttledTags/signal";
pub const AUTOMATION: &[u8] = b"\xff\x02/throttledTags/autoThrottlingEnabled";
pub const MOST_MANUAL: &[u8] = b"\xff\x02/throttledTags/manualThrottleLimit";
pub const MANUAL_COUNT: &[u8] = b"\xff\x02/throttledTags/manualThrottleCount";
pub const QUOTAS: Section = Section {
    begin: b"\xff/tagQuota/",
    end: b"\xff/tagQuota0",
};

const EARLIEST_PROTOCOL: u64 = 0x0FDB_00A2_0006_0001;
const PROTOCOL_WITH_THROTTLES: u64 = 0x0FDB_00B0_6301_0000;
const PROTOCOL_WITH_CAUSES: u64 = 0x0FDB_00B0_7001_0001;
const FUTURE_PROTOCOL: u64 = 0x0FDB_00B0_7500_0000;
const PROTOCOL_FLAGS: u64 = 0xF000_0000_0000_0000;

const UNKNOWN_PROTOCOL: Fault = Fault::genuine(ErrorCode::INCOMPATIBLE_PROTOCOL_VERSION);
const INVALID_QUOTA: Fault = Fault::genuine(ErrorCode::INVALID_THROTTLE_QUOTA);
const INVALID_ELEMENT: Fault = Fault::genuine(ErrorCode::INVALID_TUPLE_TYPE);

#[derive(Clone, Debug)]
pub struct Rejection {
    pub fault: Fault,
    pub warning: Option<Box<Event>>,
}

impl Rejection {
    fn explained(fault: Fault, warning: Event) -> Self {
        Self {
            fault,
            warning: Some(Box::new(warning.by(Reporter::Nobody))),
        }
    }

    pub fn reported(self, host: &impl Host) -> Fault {
        self.warning
            .into_iter()
            .for_each(|warning| host.report(*warning));
        self.fault
    }
}

impl From<Fault> for Rejection {
    fn from(fault: Fault) -> Self {
        Self {
            fault,
            warning: None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Origin {
    Manual,
    Automatic,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Cause {
    Unset,
    Manual,
    BusyRead,
    BusyWrite,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CauseCode(pub u8);

impl CauseCode {
    pub fn known(self) -> Option<Cause> {
        [
            Cause::Unset,
            Cause::Manual,
            Cause::BusyRead,
            Cause::BusyWrite,
        ]
        .into_iter()
        .find(|cause| *cause as u8 == self.0)
    }
}

impl From<Cause> for CauseCode {
    fn from(cause: Cause) -> Self {
        Self(cause as u8)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ThrottleKey {
    pub origin: Origin,
    pub urgency: Option<Urgency>,
    pub text: Bytes,
}

impl ThrottleKey {
    pub fn place(origin: Origin, urgency: Urgency, text: &[u8]) -> Bytes {
        let head = [origin as u8, urgency as u8, text.len() as u8];
        [THROTTLES.begin, &head, text].concat().into()
    }
}

impl TryFrom<&Bytes> for ThrottleKey {
    type Error = Fault;

    fn try_from(key: &Bytes) -> Result<Self, Fault> {
        match key.get(THROTTLES.begin.len()..) {
            Some([origin, urgency, length, text @ ..]) if text.len() == usize::from(*length) => {
                Ok(Self {
                    origin: match origin {
                        1 => Origin::Automatic,
                        _ => Origin::Manual,
                    },
                    urgency: Urgency::ALL
                        .into_iter()
                        .find(|known| *known as u8 == *urgency),
                    text: key.slice_ref(text),
                })
            }
            _ => Err(Fault::violated("a throttle names exactly one tag")),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ThrottleValue {
    pub rate: f64,
    pub expiration: f64,
    pub duration: f64,
    pub cause: CauseCode,
}

impl ThrottleValue {
    pub fn encoded(&self) -> Vec<u8> {
        PROTOCOL_WITH_CAUSES
            .to_le_bytes()
            .into_iter()
            .chain(
                [self.rate, self.expiration, self.duration]
                    .into_iter()
                    .flat_map(f64::to_le_bytes),
            )
            .chain([self.cause.0])
            .collect()
    }
}

impl TryFrom<&Bytes> for ThrottleValue {
    type Error = Rejection;

    fn try_from(value: &Bytes) -> Result<Self, Rejection> {
        let mut reader = Reader(value);
        let flagged = u64::from_le_bytes(reader.take()?);
        let refused = |severity, kind| {
            Err(Rejection::explained(
                UNKNOWN_PROTOCOL,
                Event::new(severity, kind)
                    .because(UNKNOWN_PROTOCOL)
                    .detail(c"Version", format!("{flagged:x}")),
            ))
        };
        let protocol = flagged & !PROTOCOL_FLAGS;
        match protocol {
            ..EARLIEST_PROTOCOL => refused(Severity::Alarm, c"InvalidSerializationVersion"),
            EARLIEST_PROTOCOL..PROTOCOL_WITH_THROTTLES => Ok(Self {
                rate: 0.0,
                expiration: 0.0,
                duration: 0.0,
                cause: Cause::Unset.into(),
            }),
            PROTOCOL_WITH_THROTTLES..FUTURE_PROTOCOL => Ok(Self {
                rate: f64::from_le_bytes(reader.take()?),
                expiration: f64::from_le_bytes(reader.take()?),
                duration: f64::from_le_bytes(reader.take()?),
                cause: match protocol {
                    ..PROTOCOL_WITH_CAUSES => Cause::Unset.into(),
                    _ => {
                        let [cause] = reader.take()?;
                        CauseCode(cause)
                    }
                },
            }),
            FUTURE_PROTOCOL.. => refused(Severity::Error, c"FutureProtocolVersion"),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct TagQuota {
    pub reserved: i64,
    pub total: i64,
}

impl TryFrom<&Bytes> for TagQuota {
    type Error = Rejection;

    fn try_from(value: &Bytes) -> Result<Self, Rejection> {
        let refused = |kind| Event::new(Severity::Alarm, kind);
        match elements(value)?[..] {
            [reserved, total] => {
                let quota = integer(reserved)
                    .and_then(|reserved| integer(total).map(|total| Self { reserved, total }))
                    .map_err(|fault| {
                        Rejection::explained(
                            INVALID_QUOTA,
                            refused(c"TagQuotaValueFailedToDeserialize").because(fault),
                        )
                    })?;
                match (0..=quota.total).contains(&quota.reserved) {
                    true => Ok(quota),
                    false => Err(Rejection::explained(
                        INVALID_QUOTA,
                        refused(c"TagQuotaValueInvalidQuotas")
                            .detail(c"ReservedQuota", quota.reserved)
                            .detail(c"TotalQuota", quota.total),
                    )),
                }
            }
            _ => Err(INVALID_QUOTA.into()),
        }
    }
}

#[derive(Clone, Debug)]
pub struct QuotaRow {
    pub text: Bytes,
    pub quota: TagQuota,
}

impl TryFrom<&Row> for QuotaRow {
    type Error = Rejection;

    fn try_from(row: &Row) -> Result<Self, Rejection> {
        Ok(Self {
            text: row.key.slice(QUOTAS.begin.len()..),
            quota: TagQuota::try_from(&row.value)?,
        })
    }
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn slice(&mut self, length: usize) -> Result<&'a [u8], Fault> {
        let (taken, rest) = self
            .0
            .split_at_checked(length)
            .ok_or_else(|| Fault::violated("a stored value is complete"))?;
        self.0 = rest;
        Ok(taken)
    }

    fn take<const N: usize>(&mut self) -> Result<[u8; N], Fault> {
        self.slice(N).map(|taken| {
            taken
                .try_into()
                .expect("the slice has the length asked for")
        })
    }
}

const ZERO: u8 = 0x14;

fn elements(packed: &[u8]) -> Result<Vec<&[u8]>, Fault> {
    let mut found = Vec::new();
    let mut rest = packed;
    while !rest.is_empty() {
        let (element, later) = rest.split_at(element_length(rest)?.min(rest.len()));
        found.push(element);
        rest = later;
    }
    Ok(found)
}

fn element_length(packed: &[u8]) -> Result<usize, Fault> {
    match packed[0] {
        0x01 | 0x02 => Ok(string_length(packed)),
        code @ 0x0c..=0x1c => Ok(1 + usize::from(code.abs_diff(ZERO))),
        0x20 => Ok(5),
        0x21 => Ok(9),
        0x00 | 0x26 | 0x27 => Ok(1),
        0x33 => Ok(13),
        _ => Err(INVALID_ELEMENT),
    }
}

fn string_length(packed: &[u8]) -> usize {
    let terminator = successors(Some(1), |place| match packed.get(*place..) {
        Some([0, 0xff, ..]) => Some(place + 2),
        Some([0, ..]) => None,
        Some([_, _, ..]) => Some(place + 1),
        _ => None,
    });
    1 + terminator.last().expect("a string starts after its code")
}

fn integer(element: &[u8]) -> Result<i64, Fault> {
    match element {
        [code @ 0x0c..=0x1c, digits @ ..] => {
            let padding = match *code < ZERO {
                true => 0xff,
                false => 0,
            };
            let mut number = [padding; 8];
            number[8 - usize::from(code.abs_diff(ZERO))..]
                .iter_mut()
                .zip(digits)
                .for_each(|(place, digit)| *place = *digit);
            let number = i64::from_be_bytes(number);
            let is_complete = digits.len() == usize::from(code.abs_diff(ZERO));
            is_complete
                .then(|| number.wrapping_add(i64::from(*code < ZERO)))
                .ok_or_else(|| Fault::violated("a packed integer is complete"))
        }
        _ => Err(INVALID_ELEMENT),
    }
}
