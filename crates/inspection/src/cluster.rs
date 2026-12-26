use bytes::Bytes;
use crustacean_backup::database::{Database, Dialect, Privilege, Transaction};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    coded,
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
};
use crustacean_status::{
    data::{DataState, Reports, Urgencies},
    json::Object,
    reading::Fields,
    recovery::{Progress, Recovery},
};
use futures::future::try_join4;

use crate::{
    correspondence::{Correspondent, briefly, every},
    patience::within,
};

const VERSION_PATIENCE: f64 = 1.0;
const PROTOCOLS: &str = "SWVersionCompatibilityChecked";
const MOVEMENT: [&str; 5] = [
    "DDTrackerStarting",
    "DDTrackerStats",
    "MovingData",
    "TotalDataInFlight",
    "TotalDataInFlightRemote",
];

pub trait Ledger: Correspondent {
    fn record(&self, figure: i32);
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Milestones {
    pub generations: Bytes,
    pub state: Bytes,
    pub available: Bytes,
    pub versions_per_second: i64,
}

coded!(Milestones {
    generations,
    state,
    available,
    versions_per_second
});

pub async fn recovery<L: Ledger>(
    ledger: L,
    database: impl Database,
    controller: L::Worker,
    milestones: Milestones,
) -> Result<Object, Fault> {
    let transaction = database.begin(Dialect::Native);
    let mut document = Object::default();
    let recovered = recount(&ledger, &transaction, &controller, &milestones).await;
    let outcome = recovered.and_then(|recovery| {
        let described = recovery.describe();
        let Progress {
            document: progress,
            stage,
        } = described.partial;
        document = progress;
        stage.into_iter().for_each(|stage| ledger.record(stage));
        ledger.insists(described.lapse)
    });
    outcome.or_else(only_cancellation)?;
    if document.is_empty() {
        ledger.lacks("Recovery Status unavailable.");
    }
    Ok(document)
}

fn only_cancellation(fault: Fault) -> Result<(), Fault> {
    match fault.code {
        ErrorCode::OPERATION_CANCELLED => Err(fault),
        _ => Ok(()),
    }
}

async fn recount<L: Ledger>(
    ledger: &L,
    transaction: &impl Transaction,
    controller: &L::Worker,
    milestones: &Milestones,
) -> Result<Recovery, Fault> {
    let generations = briefly(ledger, controller, &milestones.generations);
    let state = briefly(ledger, controller, &milestones.state);
    let available = briefly(ledger, controller, &milestones.available);
    transaction.claim(Privilege::FirstInLine)?;
    let reading = transaction.read_version();
    let host = ledger.clone();
    let read_version =
        Eventual::launch(async move { Ok(within(&host, VERSION_PATIENCE, reading).await.ok()) });
    let (generations, state, read_version, available) = try_join4(
        generations.into_future(),
        state.into_future(),
        read_version.into_future(),
        available.into_future(),
    )
    .await?;
    Ok(Recovery {
        state,
        available,
        generations,
        read_version: read_version.map(|version| version.0),
        versions_per_second: milestones.versions_per_second,
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Protocols {
    pub newest: i64,
    pub lowest_compatible: i64,
}

coded!(Protocols {
    newest,
    lowest_compatible
});

fn hexadecimal(text: &Bytes) -> Result<i64, Fault> {
    let digits = std::str::from_utf8(text)
        .map(|text| text.trim_start().trim_start_matches("0x"))
        .unwrap_or_default();
    u64::from_str_radix(digits, 16)
        .map(u64::cast_signed)
        .map_err(|_| Fault::genuine(ErrorCode::UNKNOWN_ERROR))
}

pub async fn protocols<C: Correspondent>(
    correspondent: C,
    controller: C::Worker,
) -> Result<Option<Protocols>, Fault> {
    let answer = briefly(&correspondent, &controller, PROTOCOLS);
    let read = |fields: &Fields, name| match fields.text(name) {
        Ok(text) => hexadecimal(text),
        Err(missing) => Err(correspondent
            .insists(Some(missing))
            .err()
            .unwrap_or(Fault::INTERNAL)),
    };
    let protocols = answer.await.and_then(|fields| {
        Ok(Protocols {
            newest: read(&fields, "NewestProtocolVersion")?,
            lowest_compatible: read(&fields, "LowestCompatibleProtocolVersion")?,
        })
    });
    match protocols {
        Ok(protocols) => Ok(Some(protocols)),
        Err(fault) => {
            only_cancellation(fault)?;
            let failed = Event::new(Severity::Alarm, c"SWVersionStatusFailed");
            correspondent.report(failed.unnamed().because(fault));
            Ok(None)
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Expectation {
    pub team: i32,
    pub urgencies: Urgencies,
    pub copies_remaining: i32,
}

coded!(Expectation {
    team,
    urgencies,
    copies_remaining
});

pub async fn data<L: Ledger>(
    ledger: L,
    distributor: L::Worker,
    expectation: Expectation,
) -> Result<Object, Fault> {
    let answers = MOVEMENT.map(|event| briefly(&ledger, &distributor, event));
    let answered = every(&answers).await;
    drop(answers);
    match answered {
        Ok(events) => Ok(describe_data(&ledger, events, &expectation)),
        Err(fault) => only_cancellation(fault).map(|()| Object::default()),
    }
}

fn describe_data(ledger: &impl Ledger, events: Vec<Fields>, expectation: &Expectation) -> Object {
    let mut events = events.into_iter();
    let mut next = || events.next().unwrap_or_default();
    let reports = Reports {
        starting: next(),
        shards: next(),
        moving: next(),
        in_flight: vec![next(), next()],
    };
    let DataState {
        document,
        copies_remaining,
        notices,
    } = DataState::of(
        &reports,
        expectation.team,
        &expectation.urgencies,
        expectation.copies_remaining,
    );
    notices.into_iter().for_each(|notice| ledger.report(notice));
    ledger.record(copies_remaining);
    document
}
