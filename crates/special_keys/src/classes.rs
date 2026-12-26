use std::collections::BTreeMap;

use bytes::Bytes;
use crustacean_backup::database::{Privilege, Row};
use crustacean_core::key::KeyRange;
use crustacean_management::{
    exclusion::Exclusion,
    staff::{Class, Worker, appoint, workers},
};
use crustacean_runtime::fault::Fault;

use crate::{
    draft::{Draft, merged, row_within},
    exclusions::{complaint, unreadable_address},
    progress::bare,
    refusal::{Refusal, Verdict},
    session::{Session, claim_all},
};

pub const TYPES: &[u8] = b"\xff\xff/configuration/process/class_type/";
pub const SOURCES: &[u8] = b"\xff\xff/configuration/process/class_source/";
const COMMAND: &str = "setclass";
const DEFAULT: &[u8] = b"default";
const APPOINTER: &[Privilege] = &[
    Privilege::FirstInLine,
    Privilege::LockAware,
    Privilege::ProvisionalProxies,
    Privilege::RawAccess,
];

struct Appointment {
    server: Exclusion,
    class: Class,
}

async fn listed(
    session: &impl Session,
    range: &KeyRange,
    prefix: &[u8],
    describe: fn(Class) -> &'static str,
) -> Result<Vec<Row>, Fault> {
    session.claim(Privilege::RawAccess)?;
    let workers = workers(session.clerk(), &session.transaction()).await?;
    let classes = workers
        .iter()
        .rev()
        .map(|worker| (bare(&worker.address()), worker.class()))
        .collect::<BTreeMap<_, _>>();
    Ok(classes
        .into_iter()
        .filter_map(|(address, class)| {
            let key = [prefix, address.as_bytes()].concat().into();
            row_within(range, key, Bytes::from_static(describe(class).as_bytes()))
        })
        .collect())
}

pub async fn read_types(session: &impl Session, range: &KeyRange) -> Result<Vec<Row>, Fault> {
    let rows = listed(session, range, TYPES, Class::name).await?;
    Ok(merged(session, range, rows))
}

pub async fn read_sources(session: &impl Session, range: &KeyRange) -> Result<Vec<Row>, Fault> {
    listed(session, range, SOURCES, Class::source_name).await
}

fn appointment(session: &impl Session, row: &Row) -> Result<Appointment, Refusal> {
    let name = row.key.slice(TYPES.len()..);
    let server = Exclusion::parse(session.clerk(), &name);
    let class = Class::assigned_by_name(session.clerk(), &row.value);
    let is_known = class.kind != Class::INVALID || row.value == DEFAULT;
    match (server.is_valid(), is_known) {
        (false, _) => Err(unreadable_address(&name)),
        (true, false) => Err(complaint(&row.value, "process class")),
        (true, true) => Ok(Appointment { server, class }),
    }
    .map_err(|message| Refusal::of(COMMAND, message))
}

pub async fn commit(session: &impl Session) -> Verdict {
    let appointments = session
        .drafts(&KeyRange::starting_with(TYPES.into()))
        .iter()
        .filter_map(Draft::row)
        .map(|row| appointment(session, &row))
        .collect::<Result<Vec<_>, Refusal>>();
    match appointments {
        Err(refusal) => Ok(Some(refusal)),
        Ok(appointments) => {
            claim_all(session, APPOINTER)?;
            let (staff, transaction) = (session.clerk(), session.transaction());
            let workers = workers(staff, &transaction).await?;
            appointments.iter().try_for_each(|appointment| {
                let Appointment { server, class } = appointment;
                appoint(staff, &transaction, &workers, *server, *class)
            })?;
            Ok(None)
        }
    }
}
