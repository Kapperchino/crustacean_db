use std::{
    borrow::Cow,
    ffi::{CStr, CString},
    time::Duration,
};

use bytes::Bytes;
use crustacean_core::key::KeyRange;

use crate::fault::Fault;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Severity {
    Verbose,
    Sample,
    Debug,
    Info,
    Warning,
    Alarm,
    Error,
}

impl From<i32> for Severity {
    fn from(level: i32) -> Self {
        match level {
            ..1 => Self::Verbose,
            1..5 => Self::Sample,
            5..10 => Self::Debug,
            10..20 => Self::Info,
            20..30 => Self::Warning,
            30..40 => Self::Alarm,
            40.. => Self::Error,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Repetition {
    Every,
    TwicePerSecond,
    OncePerSecond,
    OncePerTwoSeconds,
    OncePerFiveSeconds,
    OncePerTenSeconds,
    OncePerThirtySeconds,
    OncePerMinute,
    OncePer(Duration),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reporter {
    Host,
    Nobody,
    Entity([u64; 2]),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Length {
    Usual,
    UpTo(i32),
    DetailsUpTo(i32),
    AnyWithDetailsUpTo(i32),
    LongDetails,
    Unlimited,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Number(i64),
    Real(f64),
    Text(Bytes),
}

impl From<i64> for Value {
    fn from(number: i64) -> Self {
        Self::Number(number)
    }
}

impl From<usize> for Value {
    fn from(number: usize) -> Self {
        Self::Number(number as i64)
    }
}

impl From<f64> for Value {
    fn from(number: f64) -> Self {
        Self::Real(number)
    }
}

impl From<&Bytes> for Value {
    fn from(key: &Bytes) -> Self {
        Self::Text(key.clone())
    }
}

impl From<&[u8]> for Value {
    fn from(text: &[u8]) -> Self {
        Self::Text(Bytes::copy_from_slice(text))
    }
}

impl From<Bytes> for Value {
    fn from(text: Bytes) -> Self {
        Self::Text(text)
    }
}

impl From<&KeyRange> for Value {
    fn from(keys: &KeyRange) -> Self {
        Self::Text(
            [keys.begin(), keys.end()]
                .map(|key| &key[..])
                .join(&b" - "[..])
                .into(),
        )
    }
}

impl From<&'static str> for Value {
    fn from(text: &'static str) -> Self {
        Self::Text(Bytes::from_static(text.as_bytes()))
    }
}

impl From<String> for Value {
    fn from(text: String) -> Self {
        Self::Text(text.into())
    }
}

impl<T: Into<Self>> From<Option<T>> for Value {
    fn from(value: Option<T>) -> Self {
        value.map_or_else(|| Self::from("[not set]"), Into::into)
    }
}

#[derive(Clone, Debug)]
pub struct Detail {
    pub name: Cow<'static, CStr>,
    pub value: Value,
}

#[derive(Clone, Debug)]
pub struct Event {
    pub severity: Severity,
    pub kind: &'static CStr,
    pub name: Option<CString>,
    pub reporter: Reporter,
    pub repetition: Repetition,
    pub length: Length,
    pub limited_from: usize,
    pub topic: Option<String>,
    pub fault: Option<Fault>,
    pub preceding: usize,
    pub details: Vec<Detail>,
}

impl Event {
    pub fn new(severity: Severity, kind: &'static CStr) -> Self {
        Self {
            severity,
            kind,
            name: None,
            reporter: Reporter::Host,
            repetition: Repetition::Every,
            length: Length::Usual,
            limited_from: 0,
            topic: None,
            fault: None,
            preceding: 0,
            details: Vec::new(),
        }
    }

    pub fn info(kind: &'static CStr) -> Self {
        Self::new(Severity::Info, kind)
    }

    pub fn error(kind: &'static CStr) -> Self {
        Self::new(Severity::Error, kind)
    }

    pub fn named(self, name: CString) -> Self {
        Self {
            name: Some(name),
            ..self
        }
    }

    pub fn by(self, reporter: Reporter) -> Self {
        Self { reporter, ..self }
    }

    pub fn about(self, entity: impl Into<[u64; 2]>) -> Self {
        self.by(Reporter::Entity(entity.into()))
    }

    pub fn unnamed(self) -> Self {
        self.by(Reporter::Nobody)
    }

    pub fn because(self, fault: Fault) -> Self {
        Self {
            fault: Some(fault),
            ..self
        }
    }

    pub fn then_because(self, fault: Fault) -> Self {
        Self {
            preceding: self.details.len(),
            ..self.because(fault)
        }
    }

    pub fn once_per_second(self) -> Self {
        Self {
            repetition: Repetition::OncePerSecond,
            ..self
        }
    }

    pub fn limited_to(self, length: Length) -> Self {
        Self {
            limited_from: self.details.len(),
            length,
            ..self
        }
    }

    pub fn tracked(self, topic: String) -> Self {
        Self {
            topic: Some(topic),
            ..self
        }
    }

    pub fn repeated(self, repetition: Repetition) -> Self {
        Self { repetition, ..self }
    }

    pub fn detail(mut self, name: impl Into<Cow<'static, CStr>>, value: impl Into<Value>) -> Self {
        self.details.push(Detail {
            name: name.into(),
            value: value.into(),
        });
        self
    }
}
