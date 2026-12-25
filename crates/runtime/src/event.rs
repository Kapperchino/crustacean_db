use std::{borrow::Cow, ffi::CStr};

use bytes::Bytes;
use crustacean_core::key::KeyRange;

use crate::fault::Fault;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Severity {
    Verbose,
    Debug,
    Info,
    Warning,
    Alarm,
    Error,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Repetition {
    Every,
    OncePerSecond,
    OncePerFiveSeconds,
    OncePerTenSeconds,
    OncePerThirtySeconds,
    OncePerMinute,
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
    pub reporter: Reporter,
    pub repetition: Repetition,
    pub length: Length,
    pub topic: Option<String>,
    pub fault: Option<Fault>,
    pub details: Vec<Detail>,
}

impl Event {
    pub fn new(severity: Severity, kind: &'static CStr) -> Self {
        Self {
            severity,
            kind,
            reporter: Reporter::Host,
            repetition: Repetition::Every,
            length: Length::Usual,
            topic: None,
            fault: None,
            details: Vec::new(),
        }
    }

    pub fn info(kind: &'static CStr) -> Self {
        Self::new(Severity::Info, kind)
    }

    pub fn error(kind: &'static CStr) -> Self {
        Self::new(Severity::Error, kind)
    }

    pub fn by(self, reporter: Reporter) -> Self {
        Self { reporter, ..self }
    }

    pub fn because(self, fault: Fault) -> Self {
        Self {
            fault: Some(fault),
            ..self
        }
    }

    pub fn once_per_second(self) -> Self {
        Self {
            repetition: Repetition::OncePerSecond,
            ..self
        }
    }

    pub fn limited_to(self, length: Length) -> Self {
        Self { length, ..self }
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
