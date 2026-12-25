use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_exported::exported;
use crustacean_runtime::{codec::Coded, coded, event::Event, host::Host};
use crustacean_status::{
    data::{DataState, Reports, Urgencies},
    json::Body,
    limit::Pace,
    logs::{Generation, Logs},
    reading::{Fields, Unreadable},
    tolerance::Circumstances,
    zones::{Candidate, Redundancy},
};

use crate::{
    host::FlowHost,
    memory::{Collector, Items, flagged},
};

enum Voice {
    Silent,
    Loud,
}

impl From<i32> for Voice {
    fn from(loud: i32) -> Self {
        flagged(loud, Self::Loud, Self::Silent)
    }
}

impl Voice {
    fn report(self, notices: impl IntoIterator<Item = Event>) {
        let host = FlowHost { id: [0, 0] };
        match self {
            Self::Silent => (),
            Self::Loud => notices.into_iter().for_each(|notice| host.report(notice)),
        }
    }
}

pub struct Section {
    text: Bytes,
    elements: i32,
    measured: i32,
    number: i32,
    code: i32,
}

coded!(Section {
    text,
    elements,
    measured,
    number,
    code
});

impl From<&Body> for Section {
    fn from(body: &Body) -> Self {
        Self {
            text: Bytes::copy_from_slice(body.text()),
            elements: body.elements() as i32,
            measured: body.measured() as i32,
            number: 0,
            code: ErrorCode::SUCCESS.0,
        }
    }
}

impl From<ErrorCode> for Section {
    fn from(code: ErrorCode) -> Self {
        Self {
            text: Bytes::new(),
            elements: 0,
            measured: 0,
            number: 0,
            code: code.0,
        }
    }
}

impl Section {
    fn numbered(self, number: i32) -> Self {
        Self { number, ..self }
    }

    pub fn deliver(&self, receiver: &Collector<Items<u8>>) {
        let mut answer = Vec::new();
        self.write(&mut answer);
        receiver.extend([Items::from(answer.as_slice())]);
    }
}

pub unsafe fn asked<T: Coded>(question: &Items<u8>) -> T {
    T::decoded(unsafe { question.to_bytes() }).expect("the question is complete")
}

struct DataQuestion {
    reports: Reports,
    configured: i32,
    urgencies: Urgencies,
    copies_remaining: i32,
}

coded!(DataQuestion {
    reports,
    configured,
    urgencies,
    copies_remaining
});

#[exported]
pub unsafe extern "C-unwind" fn crustacean_status_data(
    question: Items<u8>,
    loud: i32,
    receiver: Collector<Items<u8>>,
) {
    let DataQuestion {
        reports,
        configured,
        urgencies,
        copies_remaining,
    } = unsafe { asked(&question) };
    let state = DataState::of(&reports, configured, &urgencies, copies_remaining);
    Voice::from(loud).report(state.notices);
    Section::from(state.document.body())
        .numbered(state.copies_remaining)
        .deliver(&receiver);
}

struct LogsQuestion {
    generations: Vec<Generation>,
    tolerance: i32,
}

coded!(LogsQuestion {
    generations,
    tolerance
});

#[exported]
pub unsafe extern "C-unwind" fn crustacean_status_logs(
    question: Items<u8>,
    receiver: Collector<Items<u8>>,
) {
    let LogsQuestion {
        generations,
        tolerance,
    } = unsafe { asked(&question) };
    let logs = Logs::of(&generations);
    let tolerance = logs.tolerance.into_iter().fold(tolerance, i32::min);
    Section::from(logs.document.body())
        .numbered(tolerance)
        .deliver(&receiver);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_status_tolerance(
    question: Items<u8>,
    receiver: Collector<Items<u8>>,
) {
    let circumstances: Circumstances = unsafe { asked(&question) };
    Section::from(circumstances.describe().body()).deliver(&receiver);
}

struct ZonesQuestion {
    redundancy: Redundancy,
    candidates: Vec<Candidate>,
}

coded!(ZonesQuestion {
    redundancy,
    candidates
});

#[exported]
pub unsafe extern "C-unwind" fn crustacean_status_spare_log_zones(question: Items<u8>) -> i32 {
    let ZonesQuestion {
        redundancy,
        candidates,
    } = unsafe { asked(&question) };
    redundancy.spare_log_zones(&candidates)
}

struct LimitQuestion {
    pace: Pace,
    ratekeeper: Fields,
}

coded!(LimitQuestion { pace, ratekeeper });

#[exported]
pub unsafe extern "C-unwind" fn crustacean_status_limit(
    question: Items<u8>,
    loud: i32,
    receiver: Collector<Items<u8>>,
) {
    let LimitQuestion { pace, ratekeeper } = unsafe { asked(&question) };
    let limited = pace.limited_by(&ratekeeper);
    let section = match &limited {
        Ok(limit) => Section::from(limit.body()),
        Err(unreadable) => Section::from(unreadable.code()),
    };
    Voice::from(loud).report(limited.err().map(Unreadable::into_notice));
    section.deliver(&receiver);
}
