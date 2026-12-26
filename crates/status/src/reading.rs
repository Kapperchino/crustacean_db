use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    codec::Coded,
    coded,
    event::{Event, Reporter, Severity},
    fault::Fault,
};

use crate::{counter::Counter, json::Verbatim, scan::Numeric};

const KIND: &str = "Type";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Field {
    pub name: Bytes,
    pub value: Bytes,
}

coded!(Field { name, value });

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Fields(Vec<Field>);

impl Coded for Fields {
    fn write(&self, output: &mut Vec<u8>) {
        self.0.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Vec::read(input).map(Self)
    }
}

impl FromIterator<Field> for Fields {
    fn from_iter<I: IntoIterator<Item = Field>>(fields: I) -> Self {
        Self(fields.into_iter().collect())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cause {
    Missing(&'static str),
    Malformed(ErrorCode),
}

#[derive(Clone, Debug)]
pub struct Unreadable {
    cause: Cause,
    notice: Option<Box<Event>>,
}

pub struct Lapse<T> {
    pub partial: T,
    pub lapse: Option<Unreadable>,
}

impl Unreadable {
    fn new(cause: Cause, notice: Event) -> Self {
        Self {
            cause,
            notice: Some(Box::new(notice)),
        }
    }

    pub fn silent(code: ErrorCode) -> Self {
        Self {
            cause: Cause::Malformed(code),
            notice: None,
        }
    }

    pub fn cause(&self) -> Cause {
        self.cause
    }

    pub fn code(&self) -> ErrorCode {
        match self.cause {
            Cause::Missing(_) => ErrorCode::ATTRIBUTE_NOT_FOUND,
            Cause::Malformed(code) => code,
        }
    }

    pub fn into_notice(self) -> Option<Event> {
        self.notice.map(|notice| *notice)
    }
}

impl Fields {
    pub fn iter(&self) -> std::slice::Iter<'_, Field> {
        self.0.iter()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn find(&self, name: &str) -> Option<&Bytes> {
        self.0
            .iter()
            .find(|field| field.name == name)
            .map(|field| &field.value)
    }

    fn complaint(&self, event: Event) -> Event {
        let event = event.by(Reporter::Nobody);
        match self.find(KIND) {
            Some(kind) => event.detail(c"Event", kind),
            None => event,
        }
    }

    pub fn text(&self, name: &'static str) -> Result<&Bytes, Unreadable> {
        self.find(name).ok_or_else(|| {
            let event = Event::new(Severity::Warning, c"TraceEventFieldNotFound").once_per_second();
            Unreadable::new(
                Cause::Missing(name),
                self.complaint(event).detail(c"FieldName", name),
            )
        })
    }

    pub fn verbatim(&self, name: &'static str) -> Result<Verbatim<'_>, Unreadable> {
        self.text(name).map(|text| Verbatim(text))
    }

    pub fn counter(&self, name: &'static str) -> Result<Counter, Unreadable> {
        self.text(name).map(|text| Counter::from(&text[..]))
    }

    pub fn number<T: Numeric>(&self, name: &'static str) -> Result<T, Unreadable> {
        let text = self.text(name)?;
        T::parse(text).map_err(|code| {
            let event = Event::new(Severity::Warning, c"ErrorParsingNumericTraceEventField")
                .because(Fault::genuine(code));
            Unreadable::new(
                Cause::Malformed(code),
                self.complaint(event)
                    .detail(c"FieldName", name)
                    .detail(c"FieldValue", text),
            )
        })
    }
}
