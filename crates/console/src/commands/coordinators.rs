use std::collections::BTreeSet;

use bytes::Bytes;
use crustacean_backup::database::Transaction;
use crustacean_core::error::ErrorCode;
use crustacean_management::quorum::Outcome;
use crustacean_runtime::{fault::Fault, host::Host, priority::Priority};

use crate::{
    commands::attempts::{OPERATOR, attempt, complaint},
    desk::{Desk, Place, Verdict},
};

pub const PROCESSES: &[u8] = b"\xff\xff/configuration/coordinators/processes";
const DESCRIPTION: &[u8] = b"\xff\xff/configuration/coordinators/cluster_description";
const CONFIGURATION: &[u8] = b"\xff\xff/configuration/coordinators/config_db";
const SUGGESTION: &[u8] = b"\xff\xff/management/auto_coordinators";
const NAMING: &[u8] = b"description=";
const WITHOUT_CONFIGURATION: &[u8] = b"--no-config-db";
const PATIENCE: f64 = 1.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Configuration {
    Kept,
    Disabled,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Places {
    Kept,
    Automatic,
    Suggested(Bytes),
    Given(Vec<Bytes>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Change {
    name: Bytes,
    configuration: Configuration,
    places: Places,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Trials {
    failures: usize,
    shortages: usize,
}

impl Change {
    fn read(words: &[Bytes]) -> Self {
        let unchanged = Self {
            name: Bytes::new(),
            configuration: Configuration::Kept,
            places: Places::Kept,
        };
        let mut places = Vec::new();
        let change = words.iter().fold(unchanged, |mut change, word| {
            let name = word.strip_prefix(NAMING).filter(|_| change.name.is_empty());
            match (name, word.starts_with(WITHOUT_CONFIGURATION)) {
                (Some(name), _) => change.name = word.slice_ref(name),
                (None, true) => change.configuration = Configuration::Disabled,
                (None, false) => places.push(word.clone()),
            }
            change
        });
        let places = match &places[..] {
            [] => Places::Kept,
            [only] if only == "auto" => Places::Automatic,
            _ => Places::Given(places),
        };
        Self { places, ..change }
    }
}

async fn show<D: Desk>(desk: &D) -> Result<Verdict, Fault> {
    let known = async |transaction: &D::Transaction, key: &[u8]| {
        let value = transaction.property(key).await?;
        let value = value.ok_or_else(|| Fault::violated("a cluster has coordinators"))?;
        Ok::<_, Fault>(String::from_utf8_lossy(&value).into_owned())
    };
    attempt(desk, &[], async |transaction| {
        let description = known(transaction, DESCRIPTION).await?;
        desk.tell(&format!("Cluster description: {description}\n"));
        let processes = known(transaction, PROCESSES).await?;
        let count = processes.split(',').count();
        desk.tell(&format!(
            "Cluster coordinators ({count}): {processes}\nType `help coordinators' to learn how to \
             change this information.\n"
        ));
        Ok(Verdict::Done)
    })
    .await
}

fn joined<D: Desk>(desk: &D, places: &[Bytes]) -> Result<Result<Bytes, String>, Fault> {
    let mut seen = BTreeSet::new();
    let canonical = places.iter().map(|place| match desk.canonical(place) {
        Ok(place) if seen.insert(place.clone()) => Ok(place),
        Ok(place) => {
            let place = String::from_utf8_lossy(&place);
            let complaint = format!("ERROR: passed redundant coordinators: `{place}'\n");
            Err(Ok(complaint))
        }
        Err(fault) if fault.code == ErrorCode::CONNECTION_STRING_INVALID => {
            let place = String::from_utf8_lossy(place);
            Err(Ok(format!(
                "ERROR: '{place}' is not a valid network endpoint address\n"
            )))
        }
        Err(fault) => Err(Err(fault)),
    });
    match canonical.collect::<Result<Vec<Bytes>, Result<String, Fault>>>() {
        Ok(places) => Ok(Ok(places.join(&b","[..]).into())),
        Err(Ok(complaint)) => Ok(Err(complaint)),
        Err(Err(fault)) => Err(fault),
    }
}

async fn try_change<D: Desk>(
    desk: &D,
    transaction: &D::Transaction,
    change: &mut Change,
) -> Result<Verdict, Fault> {
    OPERATOR
        .iter()
        .try_for_each(|privilege| transaction.claim(*privilege))?;
    if !change.name.is_empty() {
        transaction.set(DESCRIPTION, &change.name)?;
    }
    if change.configuration == Configuration::Disabled {
        transaction.set(CONFIGURATION, b"")?;
    }
    if change.places == Places::Automatic {
        let suggested = transaction.property(SUGGESTION).await?;
        change.places = suggested
            .map(Places::Suggested)
            .ok_or_else(|| Fault::violated("coordinators are suggested"))?;
    }
    let places = match &change.places {
        Places::Kept | Places::Automatic => Ok(None),
        Places::Suggested(places) => Ok(Some(places.clone())),
        Places::Given(places) => joined(desk, places)?.map(Some),
    };
    match places {
        Err(complaint) => {
            desk.warn(&complaint);
            Ok(Verdict::Done)
        }
        Ok(places) => {
            places
                .iter()
                .try_for_each(|places| transaction.set(PROCESSES, places))?;
            transaction.commit().await?;
            Err(Fault::violated("a change of coordinators ends the commit"))
        }
    }
}

async fn react<D: Desk>(
    desk: &D,
    transaction: &D::Transaction,
    trials: &mut Trials,
    fault: Fault,
) -> Result<Option<Verdict>, Fault> {
    let complaint = match fault.code {
        ErrorCode::SPECIAL_KEYS_API_FAILURE => Some(complaint(transaction).await?),
        _ => None,
    };
    let is = |outcome: Outcome| complaint.as_deref() == Some(outcome.explanation());
    match (&complaint, trials.shortages) {
        (None, _) => {
            transaction.recover(fault).await?;
            trials.failures += 1;
            Ok(None)
        }
        (Some(_), 0) if is(Outcome::NotEnoughMachines) => {
            let host = desk.host();
            trials.shortages += 1;
            host.pause(PATIENCE, Priority::DEFAULT_DELAY).await?;
            transaction.reset()?;
            Ok(None)
        }
        (Some(_), _) if is(Outcome::SameAddresses) => {
            desk.tell(match trials.failures {
                0 => "No change (existing configuration satisfies request)\n",
                _ => "Coordination state changed\n",
            });
            Ok(Some(Verdict::Done))
        }
        (Some(complaint), _) => {
            desk.warn(&format!("ERROR: {complaint}\n"));
            Ok(Some(Verdict::Failed))
        }
    }
}

async fn change<D: Desk>(desk: &D, words: &[Bytes]) -> Result<Verdict, Fault> {
    let transaction = desk.begin(Place::Cluster);
    let mut change = Change::read(words);
    let mut trials = Trials::default();
    let mut verdict = None;
    while verdict.is_none() {
        verdict = match try_change(desk, &transaction, &mut change).await {
            Ok(verdict) => Some(verdict),
            Err(fault) => react(desk, &transaction, &mut trials, fault).await?,
        };
    }
    verdict.ok_or_else(|| Fault::violated("a change is settled"))
}

pub async fn run<D: Desk>(desk: &D, words: &[Bytes]) -> Result<Verdict, Fault> {
    match words {
        [_] => show(desk).await,
        words => change(desk, &words[1..]).await,
    }
}
