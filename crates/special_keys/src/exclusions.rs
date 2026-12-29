use bytes::Bytes;
use crustacean_backup::database::{Privilege, Row, Transaction};
use crustacean_core::{chained::ChainedSet, error::ErrorCode, key::KeyRange};
use crustacean_management::{
    exclusion::{
        COMMANDED, Exclusion, LOCALITY, Order, STORED, Subject, Verdict as Sentence, exclude,
        renew_list,
    },
    office::Office,
    staff::every,
};
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::Host,
};

use crate::{
    capacity::{self, Capacity, Departure},
    draft::{Change, Draft, merged},
    refusal::{Refusal, Verdict},
    session::{Session, TransactionOf, claim_all},
};

const UNKNOWN_CAPACITY: &str = "ERROR: Could not calculate the impact of this exclude on the total available space in the \
cluster.\nPlease try the exclude again in 30 seconds.\nCall set(\"0xff0xff/management/options/exclude/force\", ...) \
first to exclude without checking available space.\n";
const SCARCE_CAPACITY: &str = "ERROR: This exclude may cause the total available space in the cluster to drop below \
10%.\nCall set(\"0xff0xff/management/options/exclude/force\", ...) first to exclude without checking available space.\n";
const UNSAFE: &str = "ERROR: It is unsafe to exclude the specified servers at this time.\nPlease check that this \
exclusion does not bring down an entire storage team.\nPlease also ensure that the exclusion will keep a majority of \
coordinators alive.\nYou may add more storage processes or coordinators to make the operation safe.\nCall \
set(\"0xff0xff/management/failed/<ADDRESS...>\", ...) to exclude without performing safety checks.\n";
const ENCRYPTION_HINT: &str = "        Do not include the `:tls' suffix when naming a process\n";

const PLACED: &[Privilege] = &[
    Privilege::RawAccess,
    Privilege::FirstInLine,
    Privilege::LockAware,
];
const EMERGENCY: &[Privilege] = &[
    Privilege::FirstInLine,
    Privilege::LockAware,
    Privilege::ProvisionalProxies,
    Privilege::RawAccess,
    Privilege::RiskyWrites,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Servers,
    Localities,
}

fn command(sentence: Sentence) -> &'static str {
    match sentence {
        Sentence::Excluded => "exclude",
        Sentence::Failed => "exclude failed",
    }
}

impl Kind {
    fn list(self, sentence: Sentence) -> &'static str {
        match self {
            Self::Servers => sentence.servers(),
            Self::Localities => sentence.localities(),
        }
    }

    pub fn range(self, sentence: Sentence) -> KeyRange {
        let list = self.list(sentence).as_bytes();
        KeyRange::starting_with([COMMANDED, list, b"/"].concat().into())
    }

    fn force(self, sentence: Sentence) -> Bytes {
        let list = self.list(sentence).as_bytes();
        [COMMANDED, b"options/", list, b"/force"].concat().into()
    }
}

fn moved(key: &[u8], from: &[u8], to: &[u8]) -> Result<Bytes, Fault> {
    key.strip_prefix(from)
        .map(|rest| [to, rest].concat().into())
        .ok_or_else(|| Fault::violated("an exclusion lies below its prefix"))
}

fn stored(range: &KeyRange) -> Result<KeyRange, Fault> {
    KeyRange::new(
        moved(range.begin(), COMMANDED, STORED)?,
        moved(range.end(), COMMANDED, STORED)?,
    )
    .map_err(Fault::genuine)
}

pub async fn read(session: &impl Session, range: &KeyRange) -> Result<Vec<Row>, Fault> {
    session.claim(Privilege::RawAccess)?;
    let rows = session
        .transaction()
        .scan(&stored(range)?, session.clerk().limits().rows)
        .await?;
    let rows = every(session.clerk(), rows)?
        .into_iter()
        .map(|(key, value)| {
            Ok(Row {
                key: moved(&key, STORED, COMMANDED)?,
                value,
            })
        })
        .collect::<Result<Vec<_>, Fault>>()?;
    Ok(merged(session, range, rows))
}

fn named(kind: Kind, sentence: Sentence, draft: &Draft) -> Bytes {
    let prefix = COMMANDED.len() + kind.list(sentence).len() + 1;
    draft.range.begin().slice(prefix..)
}

fn mention(session: &impl Session, kind: Kind, draft: &Draft) {
    let event = match kind {
        Kind::Servers => Event::new(Severity::Debug, c"ParseNetworkAddress"),
        Kind::Localities => Event::new(Severity::Debug, c"ParseLocalities"),
    };
    session
        .clerk()
        .mention(event.by(Reporter::Nobody), |event| {
            event
                .detail(c"Valid", i64::from(draft.change.is_some()))
                .detail(c"Set", i64::from(draft.row().is_some()))
                .detail(c"Key", &draft.range.begin()[..])
        });
}

pub fn complaint(name: &[u8], flaw: &str) -> Vec<u8> {
    [
        b"ERROR: '",
        name,
        b"' is not a valid ",
        flaw.as_bytes(),
        b"\n",
    ]
    .concat()
}

pub fn unreadable_address(name: &[u8]) -> Vec<u8> {
    let hint = match name.windows(4).any(|part| part == b":tls") {
        true => ENCRYPTION_HINT,
        false => "",
    };
    [
        &complaint(name, "network endpoint address"),
        hint.as_bytes(),
    ]
    .concat()
}

fn server(session: &impl Session, name: &[u8]) -> Result<Exclusion, Vec<u8>> {
    Some(Exclusion::parse(session.clerk(), name))
        .filter(Exclusion::is_valid)
        .ok_or_else(|| unreadable_address(name))
}

fn locality(name: Bytes) -> Result<Bytes, Vec<u8>> {
    match name.starts_with(LOCALITY) && name.contains(&b':') {
        true => Ok(name),
        false => Err(complaint(&name, "locality")),
    }
}

fn departure(session: &impl Session, kind: Kind, sentence: Sentence) -> Result<Departure, Refusal> {
    session
        .drafts(&kind.range(sentence))
        .iter()
        .inspect(|draft| mention(session, kind, draft))
        .filter(|draft| draft.row().is_some())
        .try_fold(Departure::default(), |mut departure, draft| {
            let name = named(kind, sentence, draft);
            match kind {
                Kind::Servers => departure.servers.push(server(session, &name)?),
                Kind::Localities => drop(departure.localities.insert(locality(name)?)),
            }
            Ok(departure)
        })
        .map_err(|message: Vec<u8>| Refusal::of(command(sentence), message))
}

async fn is_safe(session: &impl Session, departure: &Departure) -> Result<bool, Fault> {
    match session.deems_safe(&departure.servers).await {
        Ok(safe) => Ok(safe),
        Err(fault) if fault.code == ErrorCode::OPERATION_CANCELLED => Err(fault),
        Err(fault) => {
            session.clerk().report(
                Event::info(c"CheckSafeExclusionsError")
                    .by(Reporter::Nobody)
                    .because(fault),
            );
            Ok(false)
        }
    }
}

async fn objection(
    session: &impl Session,
    departure: &Departure,
    sentence: Sentence,
) -> Result<Option<&'static str>, Fault> {
    match (capacity::after(session, departure).await?, sentence) {
        (Capacity::Unknown, _) => Ok(Some(UNKNOWN_CAPACITY)),
        (Capacity::Scarce, _) => Ok(Some(SCARCE_CAPACITY)),
        (Capacity::Sufficient, Sentence::Excluded) => Ok(None),
        (Capacity::Sufficient, Sentence::Failed) => {
            let is_safe = is_safe(session, departure).await?;
            Ok((!is_safe).then_some(UNSAFE))
        }
    }
}

fn include(session: &impl Session, kind: Kind) -> Result<(), Fault> {
    claim_all(session, EMERGENCY)?;
    let transaction = session.transaction();
    let change = session.clerk().unique_id().to_string();
    Sentence::EVERY.iter().try_for_each(|sentence| {
        session
            .drafts(&kind.range(*sentence))
            .iter()
            .filter(|draft| draft.change == Some(Change::Clear))
            .try_for_each(|draft| pardon(&transaction, kind.list(*sentence), &change, draft))
    })
}

fn pardon(
    transaction: &impl Transaction,
    list: &str,
    change: &str,
    draft: &Draft,
) -> Result<(), Fault> {
    renew_list(transaction, list, change)?;
    transaction.clear(&stored(&draft.range)?)
}

fn order(departure: Departure, kind: Kind, verdict: Sentence) -> Order {
    let subject = match kind {
        Kind::Servers => Subject::Servers(departure.servers),
        Kind::Localities => {
            let scattered: ChainedSet<Bytes> = departure.localities.into_iter().collect();
            Subject::Localities(scattered.keys().cloned().collect())
        }
    };
    Order { subject, verdict }
}

pub async fn commit<S: Session>(session: &S, kind: Kind, sentence: Sentence) -> Verdict {
    match kind {
        Kind::Servers => Ok(()),
        Kind::Localities => claim_all(session, PLACED),
    }?;
    match departure(session, kind, sentence) {
        Err(refusal) => Ok(Some(refusal)),
        Ok(departure) => {
            let force = session.draft(&kind.force(sentence));
            let is_free =
                departure == Departure::default() || matches!(force, Some(Change::Set(_)));
            let objection = match is_free {
                true => None,
                false => objection(session, &departure, sentence).await?,
            };
            match objection {
                Some(message) => Ok(Some(Refusal::of(command(sentence), message))),
                None => {
                    let transaction: TransactionOf<S> = session.transaction();
                    let order = order(departure, kind, sentence);
                    exclude(session.clerk(), &transaction, &order).await?;
                    include(session, kind)?;
                    Ok(None)
                }
            }
        }
    }
}
