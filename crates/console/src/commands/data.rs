use bytes::Bytes;
use crustacean_backup::database::Transaction;
use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_runtime::fault::Fault;

use crate::{
    desk::{Desk, Draft, Verdict},
    session::{Session, Subject, interruptible},
    text::printable,
};

const USUAL_ROWS: usize = 25;
const MOST_DIGITS: usize = 9;
const NORMAL_END: &[u8] = b"\xff";
const SYSTEM_END: &[u8] = b"\xff\xff";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shown {
    Rows,
    Keys,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Change<'a> {
    Set { key: &'a [u8], value: &'a [u8] },
    Clear { key: &'a [u8] },
    ClearRange { begin: &'a Bytes, end: &'a Bytes },
}

impl Change<'_> {
    fn name(&self) -> &'static str {
        match self {
            Self::Set { .. } => "set",
            Self::Clear { .. } => "clear",
            Self::ClearRange { .. } => "clearrange",
        }
    }

    fn apply(&self, transaction: &impl Draft) -> Result<(), Fault> {
        match self {
            Self::Set { key, value } => transaction.set(key, value),
            Self::Clear { key } => transaction.erase(key),
            Self::ClearRange { begin, end } => {
                let range = KeyRange::new((*begin).clone(), (*end).clone());
                transaction.clear(&range.map_err(Fault::genuine)?)
            }
        }
    }
}

pub fn claimed<D: Desk>(session: &mut Session<D>, wanted: Subject, action: &str) -> Verdict {
    let kind = match session.claim(wanted) {
        Ok(()) => None,
        Err(Subject::Configuration) => Some("configuration"),
        Err(Subject::Data | Subject::Undecided) => Some("database"),
    };
    kind.map_or(Verdict::Done, |kind| {
        let complaint = format!("ERROR: Cannot perform {action} in {kind} transaction\n");
        session.desk.warn(&complaint);
        Verdict::Failed
    })
}

pub async fn get<D: Desk>(session: &mut Session<D>, key: &Bytes) -> Result<Verdict, Fault> {
    match claimed(session, Subject::Data, "get") {
        Verdict::Done => {
            let transaction = session.transaction()?;
            let value = interruptible(&session.desk, transaction.property(key)).await?;
            let key = printable(key);
            session.desk.tell(&match value {
                Some(value) => format!("`{key}' is `{}'\n", printable(&value)),
                None => format!("`{key}': not found\n"),
            });
            Ok(Verdict::Done)
        }
        refused => Ok(refused),
    }
}

fn limit(word: Option<&Bytes>) -> Option<usize> {
    let digits = word.map(|word| {
        let is_number = word.len() <= MOST_DIGITS && word.iter().all(u8::is_ascii_digit);
        let digits = word.iter().map(|digit| usize::from(digit - b'0'));
        is_number.then(|| digits.fold(0, |number, digit| number * 10 + digit))
    });
    digits.unwrap_or(Some(USUAL_ROWS))
}

fn range(begin: &Bytes, end: Option<&Bytes>) -> Result<KeyRange, Fault> {
    let range = match (end, &begin[..]) {
        (Some(end), _) => KeyRange::new(begin.clone(), end.clone()),
        (None, b"") => Ok(KeyRange::until_key(NORMAL_END.into())),
        (None, NORMAL_END) => KeyRange::new(begin.clone(), SYSTEM_END.into()),
        (None, begin) if begin >= SYSTEM_END => Err(ErrorCode::KEY_OUTSIDE_LEGAL_RANGE),
        (None, _) => Ok(KeyRange::starting_with(begin.clone())),
    };
    range.map_err(Fault::genuine)
}

pub async fn get_range<D: Desk>(
    session: &mut Session<D>,
    shown: Shown,
    words: &[Bytes],
) -> Result<Verdict, Fault> {
    let claimed = claimed(session, Subject::Data, "getrange or getrangekeys");
    match (claimed, limit(words.get(2))) {
        (Verdict::Done, Some(limit)) => {
            let range = range(&words[0], words.get(1));
            let transaction = session.transaction()?;
            let rows = transaction.properties(&range?, limit);
            let rows = interruptible(&session.desk, rows).await?.every();
            let lines = rows.iter().map(|row| match shown {
                Shown::Keys => format!("`{}'\n", printable(&row.key)),
                Shown::Rows => {
                    format!("`{}' is `{}'\n", printable(&row.key), printable(&row.value))
                }
            });
            let lines: String = lines.collect();
            session
                .desk
                .tell(&format!("\nRange limited to {limit} keys\n{lines}\n"));
            Ok(Verdict::Done)
        }
        (Verdict::Done, None) => {
            session.desk.warn("ERROR: bad limit\n");
            Ok(Verdict::Failed)
        }
        (refused, _) => Ok(refused),
    }
}

pub async fn change<D: Desk>(
    session: &mut Session<D>,
    change: Change<'_>,
) -> Result<Verdict, Fault> {
    match claimed(session, Subject::Data, change.name()) {
        Verdict::Done => {
            let transaction = session.transaction()?;
            change.apply(&transaction)?;
            session.commit_single(&transaction).await?;
            Ok(Verdict::Done)
        }
        refused => Ok(refused),
    }
}

pub async fn read_version<D: Desk>(session: &mut Session<D>) -> Result<Verdict, Fault> {
    let transaction = session.transaction()?;
    let version = interruptible(&session.desk, transaction.read_version()).await?;
    session.desk.tell(&format!("{}\n", version.0));
    Ok(Verdict::Done)
}

pub async fn wait_until_open<D: Desk>(session: &mut Session<D>) -> Result<Verdict, Fault> {
    let transaction = session.management()?;
    interruptible(&session.desk, transaction.read_version()).await?;
    Ok(Verdict::Done)
}
