use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_exported::exported;
use crustacean_runtime::{codec::Coded, coded, event::Event, host::Host};
use crustacean_status::{
    clients::{Client, Named, describe_client_issues, describe_clients},
    data::{DataState, Reports, Urgencies},
    granules::{describe_manifest, describe_workers},
    json::{Body, Object},
    limit::Pace,
    logs::{Generation, Logs},
    machine::{Containment, Machines, Resident},
    reading::{Fields, Lapse, Unreadable},
    recovery::{Recovery, bounce_impact},
    tolerance::Circumstances,
    workload::{Rates, Traffic, describe_reads, hit_rate},
    zones::{Candidate, Redundancy},
};

use crate::{
    host::FlowHost,
    memory::{Collector, Items, flagged},
};

pub enum Voice {
    Silent,
    Loud,
}

impl From<i32> for Voice {
    fn from(loud: i32) -> Self {
        flagged(loud, Self::Loud, Self::Silent)
    }
}

impl Voice {
    pub fn report(self, notices: impl IntoIterator<Item = Event>) {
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
    Voice::from(loud).report(limited.err().and_then(Unreadable::into_notice));
    section.deliver(&receiver);
}

pub struct Report {
    pub parts: Vec<Section>,
    pub number: i32,
    pub code: i32,
    pub reason: Bytes,
}

coded!(Report {
    parts,
    number,
    code,
    reason
});

impl Report {
    pub fn deliver(&self, receiver: &Collector<Items<u8>>) {
        let mut answer = Vec::new();
        self.write(&mut answer);
        receiver.extend([Items::from(answer.as_slice())]);
    }

    fn of<const N: usize>(parts: [&Object; N], number: i32) -> Self {
        Self {
            parts: parts.map(|part| Section::from(part.body())).into(),
            number,
            code: ErrorCode::SUCCESS.0,
            reason: Bytes::new(),
        }
    }

    fn lapsed(self, lapse: Option<Unreadable>, voice: Voice) -> Self {
        let code = lapse.as_ref().map(Unreadable::code);
        voice.report(lapse.and_then(Unreadable::into_notice));
        Self {
            code: code.unwrap_or(ErrorCode::SUCCESS).0,
            ..self
        }
    }
}

const NO_STAGE: i32 = -1;

#[exported]
pub unsafe extern "C-unwind" fn crustacean_status_recovery(
    question: Items<u8>,
    loud: i32,
    receiver: Collector<Items<u8>>,
) {
    let recovery: Recovery = unsafe { asked(&question) };
    let Lapse { partial, lapse } = recovery.describe();
    Report::of([&partial.document], partial.stage.unwrap_or(NO_STAGE))
        .lapsed(lapse, loud.into())
        .deliver(&receiver);
}

#[exported]
pub extern "C-unwind" fn crustacean_status_bounce(stage: i32, receiver: Collector<Items<u8>>) {
    Section::from(bounce_impact(stage).body()).deliver(&receiver);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_status_clients(
    question: Items<u8>,
    receiver: Collector<Items<u8>>,
) {
    let clients: Vec<Client> = unsafe { asked(&question) };
    Section::from(describe_clients(&clients).body()).deliver(&receiver);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_status_client_issues(
    question: Items<u8>,
    receiver: Collector<Items<u8>>,
) {
    let issues: Vec<Named> = unsafe { asked(&question) };
    Section::from(describe_client_issues(&issues).body()).deliver(&receiver);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_status_traffic(
    question: Items<u8>,
    loud: i32,
    receiver: Collector<Items<u8>>,
) {
    let traffic: Traffic = unsafe { asked(&question) };
    let Lapse { partial, lapse } = traffic.describe();
    Report::of(
        [
            &partial.operations,
            &partial.bytes,
            &partial.transactions,
            &partial.tenants,
        ],
        0,
    )
    .lapsed(lapse, loud.into())
    .deliver(&receiver);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_status_rates(
    question: Items<u8>,
    loud: i32,
    receiver: Collector<Items<u8>>,
) {
    let rates: Rates = unsafe { asked(&question) };
    let Lapse { partial, lapse } = rates.describe();
    Report::of([&partial.qos, &partial.data], 0)
        .lapsed(lapse, loud.into())
        .deliver(&receiver);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_status_reads(
    question: Items<u8>,
    loud: i32,
    receiver: Collector<Items<u8>>,
) {
    let storage: Vec<Fields> = unsafe { asked(&question) };
    let Lapse { partial, lapse } = describe_reads(&storage);
    Report::of([&partial.operations, &partial.keys, &partial.bytes], 0)
        .lapsed(lapse, loud.into())
        .deliver(&receiver);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_status_manifest(
    question: Items<u8>,
    loud: i32,
    receiver: Collector<Items<u8>>,
) {
    let manager: Fields = unsafe { asked(&question) };
    let Lapse { partial, lapse } = describe_manifest(&manager);
    Report::of([&partial], 0)
        .lapsed(lapse, loud.into())
        .deliver(&receiver);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_status_granule_workers(
    question: Items<u8>,
    loud: i32,
    receiver: Collector<Items<u8>>,
) {
    let workers: Vec<Fields> = unsafe { asked(&question) };
    let Lapse { partial, lapse } = describe_workers(&workers);
    Report::of([&partial.document], partial.ranges)
        .lapsed(lapse, loud.into())
        .deliver(&receiver);
}

struct CacheQuestion {
    name: Bytes,
    processes: Vec<Fields>,
}

coded!(CacheQuestion { name, processes });

#[exported]
pub unsafe extern "C-unwind" fn crustacean_status_hit_rate(
    question: Items<u8>,
    loud: i32,
    receiver: Collector<Items<u8>>,
) {
    let CacheQuestion { name, processes } = unsafe { asked(&question) };
    let rate = hit_rate(&processes);
    let document = match &rate {
        Ok(rate) => Object::default().with(name, *rate),
        Err(_) => Object::default(),
    };
    Report::of([&document], 0)
        .lapsed(rate.err(), loud.into())
        .deliver(&receiver);
}

struct MachinesQuestion {
    containment: Containment,
    residents: Vec<Resident>,
}

coded!(MachinesQuestion {
    containment,
    residents
});

#[exported]
pub unsafe extern "C-unwind" fn crustacean_status_machines(
    question: Items<u8>,
    loud: i32,
    receiver: Collector<Items<u8>>,
) {
    let MachinesQuestion {
        containment,
        residents,
    } = unsafe { asked(&question) };
    let machines = Machines::of(&residents, containment);
    Voice::from(loud).report(machines.notices);
    Section::from(machines.document.body())
        .numbered(machines.failures as i32)
        .deliver(&receiver);
}
