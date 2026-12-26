use bytes::Bytes;
use crustacean_backup::database::{Privilege, Row, Transaction};
use crustacean_core::{key::KeyRange, system::COORDINATORS};
use crustacean_management::{
    exclusion::COMMANDED,
    office::Office,
    quorum::{Choice, Connection, Council, Outcome, choose, reinstate},
};
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::Host,
};

use crate::{
    draft::{Change, merged, row_within},
    exclusions::complaint,
    refusal::{Refusal, Remedy, Verdict},
    session::{Clerk, ConnectionOf, Session},
};

pub const SETTINGS: &[u8] = b"\xff\xff/configuration/coordinators/";
const PROCESSES: &[u8] = b"processes";
const DESCRIPTION: &[u8] = b"cluster_description";
const CONFIGURATION: &[u8] = b"config_db";
const AUTOMATIC: &[u8] = b"auto_coordinators";
const COMMAND: &str = "coordinators";
const SUGGESTION: &str = "auto_coordinators";
const SEEKER: &[Privilege] = &[
    Privilege::LockAware,
    Privilege::RawAccess,
    Privilege::ProvisionalProxies,
    Privilege::FirstInLine,
];

fn setting(name: &[u8]) -> Bytes {
    [SETTINGS, name].concat().into()
}

pub async fn read(session: &impl Session, range: &KeyRange) -> Result<Vec<Row>, Fault> {
    let connection = session.connection();
    let mut processes = connection
        .resolve()
        .await?
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>();
    processes.sort();
    let rows = [
        row_within(range, setting(DESCRIPTION), connection.name()),
        row_within(range, setting(PROCESSES), processes.join(",").into()),
    ];
    Ok(merged(session, range, rows.into_iter().flatten().collect()))
}

fn enlisted<S: Session>(session: &S, processes: Option<Bytes>) -> Result<ConnectionOf<S>, Refusal> {
    let clerk = session.clerk();
    let places = processes.map(|processes| {
        processes
            .split(|byte| *byte == b',')
            .map(Bytes::copy_from_slice)
            .collect::<Vec<_>>()
    });
    places
        .into_iter()
        .flatten()
        .try_fold(clerk.nowhere(), |connection, place| {
            let enlisted = clerk.enlist(connection, &place);
            let failure = enlisted.as_ref().err().copied();
            failure.into_iter().for_each(|fault| {
                let event = Event::new(Severity::Debug, c"SpecialKeysNetworkParseError");
                clerk.mention(event.by(Reporter::Nobody), |event| event.because(fault));
            });
            enlisted
                .ok()
                .flatten()
                .ok_or_else(|| Refusal::of(COMMAND, complaint(&place, "network endpoint address")))
        })
}

fn is_name(text: &[u8]) -> bool {
    !text.is_empty()
        && text
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || *byte == b'_')
}

fn described(change: Option<Change>) -> Result<Option<Bytes>, Refusal> {
    match change {
        None => Ok(None),
        Some(Change::Set(name)) if is_name(&name) => Ok(Some(name)),
        Some(Change::Set(_) | Change::Clear) => Err(Refusal::of(
            COMMAND,
            "Cluster description must match [A-Za-z0-9_]+",
        )),
    }
}

struct Proposal<C> {
    connection: C,
    name: Option<Bytes>,
}

fn proposal<S: Session>(
    session: &S,
    processes: Option<Bytes>,
) -> Result<Proposal<ConnectionOf<S>>, Refusal> {
    Ok(Proposal {
        connection: enlisted(session, processes)?,
        name: described(session.draft(&setting(DESCRIPTION)))?,
    })
}

fn drafted_processes(session: &impl Session) -> Result<Option<Bytes>, Fault> {
    match session.draft(&setting(PROCESSES)) {
        None => Ok(None),
        Some(Change::Set(processes)) => Ok(Some(processes)),
        Some(Change::Clear) => Err(Fault::violated("coordinators are never cleared")),
    }
}

async fn change<S: Session>(session: &S, proposal: Proposal<ConnectionOf<S>>) -> Verdict {
    let clerk = match session.draft(&setting(CONFIGURATION)) {
        Some(_) => session.clerk().without_configuration(),
        None => session.clerk().clone(),
    };
    let Proposal { connection, name } = proposal;
    let start = Event::new(Severity::Debug, c"SKSChangeCoordinatorsStart").by(Reporter::Nobody);
    clerk.mention(start, |event| {
        let name = name.clone().unwrap_or_default();
        event
            .detail(c"NewConnectionString", &connection.text())
            .detail(c"Description", String::from_utf8_lossy(&name).into_owned())
            .detail(
                c"ConfigDBDisabled",
                i64::from(session.draft(&setting(CONFIGURATION)).is_some()),
            )
    });
    let (database, transaction) = (session.database(), session.transaction());
    let name = name.unwrap_or_default();
    let (_, outcome) = reinstate(&clerk, &database, &transaction, connection, name).await?;
    let finish = Event::new(Severity::Debug, c"SKSChangeCoordinatorsFinish").by(Reporter::Nobody);
    clerk.mention(finish, |event| {
        event.detail(c"Result", outcome.map_or(-1, |outcome| outcome as i64))
    });
    let remedy = match outcome {
        Some(Outcome::Success) => Err(Fault::violated("a successful change commits")),
        Some(Outcome::Unreachable) => Ok(Remedy::Retry),
        Some(_) | None => Ok(Remedy::Nothing),
    }?;
    Ok(outcome.map(|outcome| Refusal::new(remedy, COMMAND, outcome.explanation())))
}

pub async fn commit(session: &impl Session) -> Verdict {
    match proposal(session, drafted_processes(session)?) {
        Ok(proposal) => change(session, proposal).await,
        Err(refusal) => Ok(Some(refusal)),
    }
}

pub async fn suggest(session: &impl Session) -> Result<Vec<Row>, Fault> {
    let (clerk, transaction) = (session.clerk(), session.transaction());
    SEEKER
        .iter()
        .try_for_each(|privilege| transaction.claim(*privilege))?;
    let stored = transaction.get(COORDINATORS).await?.ok_or_else(|| {
        Refusal::of(SUGGESTION, "The coordinator key does not exist").raise(session)
    })?;
    let current = clerk.connection(&stored)?;
    let places = current.resolve().await?;
    clerk.unique_id();
    let members = match choose(clerk, &transaction, None, &places, &current).await? {
        Choice::TooFew => Err(Refusal::new(
            Remedy::Retry,
            SUGGESTION,
            Outcome::NotEnoughMachines.explanation(),
        )
        .raise(session)),
        Choice::Kept => Ok(clerk.members(&current)),
        Choice::Chosen(places) => Ok(places.iter().map(ToString::to_string).collect()),
    }?;
    Ok(vec![Row {
        key: [COMMANDED, AUTOMATIC].concat().into(),
        value: members.join(",").into(),
    }])
}
