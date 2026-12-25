use std::{
    ffi::{CStr, CString},
    fmt::{self, Display},
};

use crustacean_runtime::{
    event::{Event, Length},
    host::Host,
};

use crate::{
    inquiry::UniqueId,
    key::{DatedKey, KeyAddress},
};

#[derive(Clone, Copy)]
pub enum Step {
    Queried,
    Cached,
    Inserted,
    Resulted,
}

impl Display for Step {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Queried => "Qry",
            Self::Cached => "Chd",
            Self::Inserted => "Ins",
            Self::Resulted => "Res",
        })
    }
}

pub struct Trail<H: Host> {
    host: H,
    event: Option<Event>,
}

impl<H: Host> Trail<H> {
    pub fn following(
        host: &H,
        kind: &'static CStr,
        trace: Option<UniqueId>,
        length: Length,
    ) -> Self {
        let event = |trace| Event::info(kind).limited_to(length).detail(c"DbgId", trace);
        Self {
            host: host.clone(),
            event: trace.map(event),
        }
    }

    pub fn silent(host: &H) -> Self {
        Self {
            host: host.clone(),
            event: None,
        }
    }

    pub fn starting(host: &H, event: Event) -> Self {
        Self {
            host: host.clone(),
            event: Some(event),
        }
    }

    pub fn note(&mut self, label: impl Display) {
        self.extend(|event| event.detail(labelled(label), ""));
    }

    pub fn address(&mut self, step: Step, address: KeyAddress) {
        let KeyAddress { domain, key } = address;
        self.note(format_args!("{step}.{}.{}", domain.0, key.0));
    }

    pub fn dated(&mut self, step: Step, dated: &DatedKey) {
        let KeyAddress { domain, key } = dated.key.address;
        let validity = dated.validity;
        self.note(format_args!(
            "{step}.{}.{}.{}.{}",
            domain.0, key.0, validity.refresh_at, validity.expire_at
        ));
    }

    pub fn count(&mut self, name: &'static CStr, count: usize) {
        self.extend(|event| event.detail(name, count));
    }

    fn extend(&mut self, change: impl FnOnce(Event) -> Event) {
        self.event = self.event.take().map(change);
    }
}

impl<H: Host> Drop for Trail<H> {
    fn drop(&mut self) {
        self.event
            .take()
            .into_iter()
            .for_each(|event| self.host.report(event));
    }
}

fn labelled(label: impl Display) -> CString {
    CString::new(label.to_string()).expect("a label is made of digits, letters and dots")
}
