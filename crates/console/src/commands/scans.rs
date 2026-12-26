use bytes::Bytes;
use crustacean_backup::database::{Privilege, Transaction};
use crustacean_runtime::fault::Fault;

use crate::{
    desk::{Desk, Place, Scan, Verdict},
    number,
};

const RECORD: &[u8] = b"\xff/consistencyScanInfo";
const READER: &[Privilege] = &[
    Privilege::SpecialWrites,
    Privilege::FirstInLine,
    Privilege::ReadSystemKeys,
    Privilege::ReadLockAware,
];
const WRITER: &[Privilege] = &[Privilege::SystemKeys, Privilege::LockAware];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Setting {
    Restart(bool),
    Ceiling(i64),
    Interval(i64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Unparsed<'a>(&'a [u8]);

impl Setting {
    fn restart(word: &[u8]) -> Option<Self> {
        match word {
            b"0" => Some(Self::Restart(false)),
            b"1" => Some(Self::Restart(true)),
            _ => None,
        }
    }

    fn apply(self, scan: Scan) -> Scan {
        match self {
            Self::Restart(restart) => Scan { restart, ..scan },
            Self::Ceiling(ceiling) => Scan { ceiling, ..scan },
            Self::Interval(interval) => Scan { interval, ..scan },
        }
    }
}

fn amount(word: &[u8]) -> Result<i64, Unparsed<'_>> {
    let mut parts = word.trim_ascii_start().split(u8::is_ascii_whitespace);
    let number = match parts.next() {
        None | Some(b"") => Some(0.0),
        Some(number) => number::real(number),
    };
    number.map(|number| number as i64).ok_or(Unparsed(word))
}

fn settings(words: &[Bytes]) -> Result<Option<Vec<Setting>>, Unparsed<'_>> {
    match words {
        [] => Ok(Some(Vec::new())),
        [name, rest @ ..] => {
            let (setting, rest) = match (&name[..], rest) {
                (b"restart", [value, rest @ ..]) => (Setting::restart(value), rest),
                (b"maxRate", [value, rest @ ..]) => (Some(Setting::Ceiling(amount(value)?)), rest),
                (b"targetInterval", [value, rest @ ..]) => {
                    (Some(Setting::Interval(amount(value)?)), rest)
                }
                (_, rest) => (None, rest),
            };
            let others = settings(rest)?;
            Ok(setting
                .zip(others)
                .map(|(setting, others)| [vec![setting], others].concat()))
        }
    }
}

fn claim_all(transaction: &impl Transaction, privileges: &[Privilege]) -> Result<(), Fault> {
    privileges
        .iter()
        .try_for_each(|privilege| transaction.claim(*privilege))
}

async fn store<D: Desk>(
    desk: &D,
    transaction: &D::Transaction,
    stored: &[u8],
    scan: Scan,
) -> Result<Verdict, Fault> {
    claim_all(transaction, WRITER)?;
    transaction.set(RECORD, &desk.scan_record(stored, scan)?)?;
    transaction.commit().await?;
    Ok(Verdict::Done)
}

pub async fn run<D: Desk>(desk: &D, words: &[Bytes]) -> Result<Verdict, Fault> {
    let transaction = desk.begin(Place::Cluster);
    claim_all(&transaction, READER)?;
    let stored = transaction.get(RECORD).await?.unwrap_or_default();
    transaction.commit().await?;
    let scan = desk.scan(&stored)?;
    transaction.reset()?;
    match &words[1..] {
        [] => {
            desk.tell(&format!("Consistency Scan Info: {scan}\n"));
            Ok(Verdict::Done)
        }
        [off] if off == "off" => {
            let scan = Scan {
                enabled: false,
                ..scan
            };
            store(desk, &transaction, &stored, scan).await
        }
        [on, chosen @ ..] if on == "on" && !chosen.is_empty() => match settings(chosen) {
            Ok(Some(settings)) => {
                let scan = Scan {
                    enabled: true,
                    ..scan
                };
                let scan = settings
                    .into_iter()
                    .fold(scan, |scan, setting| setting.apply(scan));
                store(desk, &transaction, &stored, scan).await
            }
            Ok(None) => Ok(Verdict::Misused),
            Err(Unparsed(word)) => {
                desk.complain(&[b"ERROR: ", word, b" failed to parse.\n"].concat());
                Ok(Verdict::Failed)
            }
        },
        _ => Ok(Verdict::Misused),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(line: &'static str) -> Result<Option<Vec<Setting>>, String> {
        let words: Vec<Bytes> = line.split(' ').map(Bytes::from).collect();
        settings(&words).map_err(|Unparsed(word)| String::from_utf8_lossy(word).into_owned())
    }

    #[test]
    fn settings_are_read_in_order() {
        let found = read("restart 1 maxRate 5e3 targetInterval 7.9");
        let wanted = [
            Setting::Restart(true),
            Setting::Ceiling(5000),
            Setting::Interval(7),
        ];
        assert_eq!(found, Ok(Some(wanted.to_vec())));
    }

    #[test]
    fn a_word_that_is_no_number_outweighs_misuse() {
        assert_eq!(read("restart 2"), Ok(None));
        assert_eq!(read("maxRate"), Ok(None));
        assert_eq!(read("nonsense 5"), Ok(None));
        assert_eq!(read("restart 2 maxRate 5x"), Err("5x".into()));
    }
}
