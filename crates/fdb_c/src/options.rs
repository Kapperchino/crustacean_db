use std::{
    ffi::c_int,
    sync::{Arc, LazyLock, Mutex},
    time::Duration,
};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_knobs::table;
use crustacean_native_client::{
    client_settings::{Aspect, Complaint, Setting, Tracer, notices},
    wishes::Parameter,
};
use crustacean_native_database::{
    client_book::ClientBook,
    mischief::{Mischief, Power},
    registrar::Introduction,
    statistics::{Habits, Statistics},
    tuning::Tuning,
};
use crustacean_runtime::event::{Event, Severity};
use crustacean_tls::settings::{Settings as Security, Source};
use crustacean_wire::interface::coordination::ClientVersion;

use crate::{
    convert::lock,
    network::{self, post, tell},
    trace,
    versions::Chosen,
};

const TRANSPORT_ID: c_int = 1_002;
const LONGEST_IDENTIFIER: usize = 50;
const PERCENT: f64 = 100.0;

static SECURITY: LazyLock<Mutex<Security>> = LazyLock::new(Mutex::default);
static TRACER: Mutex<Tracer> = Mutex::new(Tracer::Disabled);
static STATISTICS: Mutex<Statistics> = Mutex::new(Statistics::Sampled(Habits::USUAL));
static MISCHIEF: LazyLock<Arc<Mischief>> = LazyLock::new(Arc::default);
static BOOK: LazyLock<Mutex<ClientBook>> = LazyLock::new(Mutex::default);
static INTRODUCTION: LazyLock<Mutex<Introduction>> = LazyLock::new(Mutex::default);

const NETWORK_OPTIONS: &[c_int] = &[
    10, 20, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 45, 46, 47, 48, 49, 50, 51, 52,
    53, 54, 60, 61, 62, 63, 64, 65, 66, 67, 68, 69, 70, 71, 72, 80, 81, 82, 83, 90, 91, 1000, 1001,
    1002,
];

pub const DATABASE_OPTIONS: &[c_int] = &[
    10, 20, 21, 22, 26, 27, 405, 500, 501, 502, 503, 504, 505, 506, 700, 701, 702, 800, 900,
];

pub const TRANSACTION_OPTIONS: &[c_int] = &[
    10, 20, 21, 23, 30, 40, 50, 51, 52, 110, 120, 130, 200, 201, 300, 301, 302, 303, 304, 400, 401,
    402, 403, 404, 405, 406, 500, 501, 502, 503, 504, 505, 507, 508, 509, 510, 511, 600, 601, 700,
    701, 702, 710, 711, 712, 713, 714, 800, 801, 900, 1000, 1100, 1101, 1102, 2000,
];

pub fn known(options: &[c_int], code: c_int) -> Result<(), ErrorCode> {
    let is_known = options.contains(&code);
    is_known.then_some(()).ok_or(ErrorCode::INVALID_OPTION)
}

fn transport_id(value: &[u8]) -> Result<u64, ErrorCode> {
    let text = String::from_utf8_lossy(value);
    let digits = text.trim_start().trim_start_matches('+');
    let end = digits.find(|letter: char| !letter.is_ascii_digit());
    let number = digits[..end.unwrap_or(digits.len())].parse();
    number.map_err(|_| ErrorCode::UNKNOWN_ERROR)
}

fn heed(code: c_int, parameter: Parameter<'_>) -> Result<(), ErrorCode> {
    let asked = Setting::asked(code, parameter, LONGEST_IDENTIFIER);
    notices(code, parameter, &asked).into_iter().for_each(tell);
    let setting = asked.map_err(|complaint| {
        if let Complaint::Spoken(message) = &complaint {
            eprintln!("{message}");
        }
        ErrorCode::from(complaint)
    })?;
    trace::configure(&setting);
    adopt(&setting);
    Ok(())
}

pub fn own(chosen: &Chosen) -> Result<(), ErrorCode> {
    known(NETWORK_OPTIONS, chosen.code)?;
    let parameter = Parameter(chosen.value.as_deref());
    match (chosen.code, parameter) {
        (TRANSPORT_ID, Parameter(Some(id))) => transport_id(id).map(drop),
        (code, parameter) => heed(code, parameter),
    }
}

pub fn introduction() -> Introduction {
    lock(&INTRODUCTION).clone()
}

fn version_of(text: &[u8]) -> Option<ClientVersion> {
    let mut parts = text.split(|byte| *byte == b',').map(Bytes::copy_from_slice);
    Some(ClientVersion {
        client: parts.next()?,
        source: parts.next()?,
        protocol: parts.next()?,
    })
}

fn introduce(versions: &[u8]) {
    let versions = versions.split(|byte| *byte == b';').filter_map(version_of);
    lock(&INTRODUCTION).versions = versions.collect();
}

fn join_log_group(group: String) {
    lock(&INTRODUCTION).log_group = group.clone().into();
    post(move || {
        if let Some(diary) = network::diary() {
            diary.join(&group);
        }
    });
}

pub fn security() -> Security {
    let security = lock(&SECURITY).clone();
    let seconds = book().knobs().get(&table::TLS_CERT_REFRESH_DELAY_SECONDS);
    Security {
        refresh: Duration::from_secs(seconds.try_into().unwrap_or_default()),
        ..security
    }
}

fn secure(adjust: impl FnOnce(&mut Security)) {
    adjust(&mut lock(&SECURITY));
}

pub fn mischief() -> Arc<Mischief> {
    MISCHIEF.clone()
}

pub fn tracer() -> Tracer {
    *lock(&TRACER)
}

pub fn statistics() -> Statistics {
    match *lock(&STATISTICS) {
        Statistics::Unwanted => Statistics::Unwanted,
        Statistics::Sampled(_) => Statistics::Sampled(Tuning::from(book().knobs()).habits),
    }
}

pub fn book() -> ClientBook {
    lock(&BOOK).clone()
}

fn turn(name: &str, value: &[u8]) {
    let turned = lock(&BOOK).turn(name, &String::from_utf8_lossy(value));
    turned.unwrap_or_else(|_| {
        let unknown = Event::new(Severity::Alarm, c"UnrecognizedKnob").unnamed();
        tell(unknown.detail(c"Knob", name.to_owned()));
        eprintln!("FoundationDB client ignoring unrecognized knob option '{name}'");
    });
}

fn adopt(setting: &Setting<'_>) {
    let bytes = || Bytes::copy_from_slice(setting.text);
    let text = || String::from_utf8_lossy(setting.text).into_owned();
    let file = || Source::File(text().into());
    match setting.aspect {
        Aspect::TraceLogGroup => join_log_group(text()),
        Aspect::SupportedVersions => introduce(setting.text),
        Aspect::FaultInjection => MISCHIEF.turn(Power::On),
        Aspect::FaultlessRun => MISCHIEF.turn(Power::Off),
        Aspect::SectionActivation => MISCHIEF.activate_with(setting.number as f64 / PERCENT),
        Aspect::SectionFiring => MISCHIEF.fire_with(setting.number as f64 / PERCENT),
        Aspect::Statistics => *lock(&STATISTICS) = Statistics::Unwanted,
        Aspect::Tracer => *lock(&TRACER) = Tracer::from(setting.number),
        Aspect::Knob => turn(&text(), setting.value),
        Aspect::CertificateBytes => secure(|to| to.certificate = Source::Bytes(bytes())),
        Aspect::CertificatePath => secure(|to| to.certificate = file()),
        Aspect::KeyBytes => secure(|to| to.key = Source::Bytes(bytes())),
        Aspect::KeyPath => secure(|to| to.key = file()),
        Aspect::KeyPassword => secure(|to| to.password = text()),
        Aspect::PeerRules => secure(|to| to.verify_peers = vec![text()]),
        Aspect::AuthorityBytes => secure(|to| to.authorities = Source::Bytes(bytes())),
        Aspect::AuthorityPath => secure(|to| to.authorities = file()),
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_transport_id_is_the_number_that_a_text_begins_with() {
        for (text, id) in [("2", 2), (" 17ab", 17), ("18446744073709551615", u64::MAX)] {
            assert_eq!(transport_id(text.as_bytes()), Ok(id));
        }
        for text in ["", "18446744073709551616", "transport"] {
            assert_eq!(transport_id(text.as_bytes()), Err(ErrorCode::UNKNOWN_ERROR));
        }
    }

    #[test]
    fn an_unknown_option_is_refused() {
        let chosen = |code| Chosen { code, value: None };
        assert_eq!(own(&chosen(999)), Err(ErrorCode::INVALID_OPTION));
        assert_eq!(own(&chosen(38)), Ok(()));
    }
}
