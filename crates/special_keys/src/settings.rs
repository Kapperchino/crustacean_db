use bytes::Bytes;
use crustacean_backup::database::{Privilege, Row, Transaction};
use crustacean_core::{
    key::{KeyRange, successor},
    tuple,
};
use crustacean_management::{exclusion::COMMANDED, office::Office};
use crustacean_runtime::fault::Fault;

use crate::{
    draft::{Change, drafted},
    refusal::{Refusal, Verdict},
    session::Session,
    versions::parsed,
};

pub const SETTINGS: &[u8] = b"\xff\xff/global_config/";
const SPECIAL: &[u8] = b"\xff\xff";
const HISTORY: &[u8] = b"\xff/globalConfig/h/";
const REMEMBERED: usize = 2;
const DEFAULT: &[u8] = b"default";
const COMMAND: &str = "profile";

#[derive(Clone, Debug, PartialEq)]
pub enum Setting {
    Text(Bytes),
    Integer(i64),
    Boolean(bool),
    Real(f64),
}

#[derive(Clone, Debug, PartialEq)]
pub struct Named {
    pub name: Bytes,
    pub setting: Setting,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Revision {
    pub insertions: Vec<Row>,
    pub clears: Vec<KeyRange>,
}

impl Setting {
    fn shown(&self) -> Bytes {
        match self {
            Self::Text(text) => text.clone(),
            Self::Integer(number) => number.to_string().into(),
            Self::Boolean(flag) => i32::from(*flag).to_string().into(),
            Self::Real(number) => format!("{number:.6}").into(),
        }
    }
}

fn bare(key: &Bytes) -> Option<Bytes> {
    key.starts_with(SETTINGS)
        .then(|| key.slice(SETTINGS.len()..))
}

fn shortened(key: &Bytes) -> Result<Bytes, Fault> {
    (key.len() >= SETTINGS.len())
        .then(|| key.slice(SETTINGS.len()..))
        .ok_or_else(|| Fault::violated("a setting's key is as long as its prefix"))
}

pub fn read(session: &impl Session, range: &KeyRange) -> Result<Vec<Row>, Fault> {
    let names = KeyRange::new(shortened(range.begin())?, shortened(range.end())?)
        .map_err(Fault::genuine)?;
    let named = session.settings().into_iter();
    Ok(named
        .filter(|named| names.contains(&named.name))
        .map(|named| Row {
            key: [SETTINGS, &named.name].concat().into(),
            value: named.setting.shown(),
        })
        .collect())
}

fn revision(session: &impl Session) -> Revision {
    let drafts = session.drafts(&KeyRange::starting_with(SPECIAL.into()));
    let insertions = drafts
        .iter()
        .filter_map(|draft| draft.row())
        .filter_map(|Row { key, value }| bare(&key).map(|key| Row { key, value }))
        .collect();
    let clears = drafts
        .iter()
        .filter(|draft| draft.change == Some(Change::Clear))
        .filter_map(|draft| {
            let (begin, end) = (bare(draft.range.begin())?, bare(draft.range.end())?);
            KeyRange::new(begin, end).ok()
        })
        .collect();
    Revision { insertions, clears }
}

pub async fn commit(session: &impl Session) -> Verdict {
    let transaction = session.transaction();
    session.claim(Privilege::RawAccess)?;
    let range = KeyRange::starting_with(HISTORY.into());
    let limit = session.clerk().limits().rows;
    let history = transaction.scan(&range, limit).await?.every();
    let obsolete = history.len().saturating_sub(REMEMBERED);
    history[..obsolete]
        .iter()
        .try_for_each(|row| transaction.clear(&KeyRange::single(row.key.clone())))?;
    session.revise(&revision(session))?;
    Ok(None)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Profiling {
    SampleRate,
    SizeLimit,
}

impl Profiling {
    const EVERY: [Self; 2] = [Self::SampleRate, Self::SizeLimit];

    fn name(self) -> &'static [u8] {
        match self {
            Self::SampleRate => b"client_txn_sample_rate",
            Self::SizeLimit => b"client_txn_size_limit",
        }
    }

    fn key(self) -> Bytes {
        [COMMANDED, b"profiling/", self.name()].concat().into()
    }

    fn setting(self) -> Bytes {
        [b"config/fdb_client_info/", self.name()].concat().into()
    }

    fn current(self, session: &impl Session) -> Bytes {
        let setting = session
            .settings()
            .into_iter()
            .find(|named| named.name == self.setting());
        match setting.map(|named| named.setting) {
            Some(Setting::Real(rate)) if rate.is_infinite() => Bytes::from_static(DEFAULT),
            None | Some(Setting::Integer(-1)) => Bytes::from_static(DEFAULT),
            Some(setting) => setting.shown(),
        }
    }

    fn read(self, session: &impl Session, range: &KeyRange) -> Vec<Row> {
        let key = self.key();
        match range.contains(&key) {
            false => Vec::new(),
            true => drafted(session, &key).unwrap_or_else(|| {
                let value = self.current(session);
                vec![Row { key, value }]
            }),
        }
    }

    fn packed(self, text: &[u8]) -> Result<Bytes, Refusal> {
        let (packed, flaw) = match self {
            Self::SampleRate => (
                parsed(text).map(|rate| tuple::of_real(rate)),
                &b"Invalid transaction sample rate(double): "[..],
            ),
            Self::SizeLimit => (
                parsed(text).map(|limit| tuple::of_integer(limit)),
                &b"Invalid transaction size limit(int64_t): "[..],
            ),
        };
        packed.ok_or_else(|| Refusal::of(COMMAND, [flaw, text].concat()))
    }

    fn revise(self, session: &impl Session, revision: Revision) -> Result<Revision, Refusal> {
        let mut revision = revision;
        let key = self.setting();
        match session.draft(&self.key()) {
            Some(Change::Set(text)) if text == DEFAULT => {
                let end = successor(&key);
                revision.clears.extend(KeyRange::new(key, end));
            }
            Some(Change::Set(text)) => {
                let value = self.packed(&text)?;
                revision.insertions.push(Row { key, value });
            }
            Some(Change::Clear) | None => {}
        }
        Ok(revision)
    }
}

pub fn read_profiling(session: &impl Session, range: &KeyRange) -> Result<Vec<Row>, Fault> {
    session.transaction().claim(Privilege::RawAccess)?;
    Ok(Profiling::EVERY
        .into_iter()
        .flat_map(|profiling| profiling.read(session, range))
        .collect())
}

pub fn commit_profiling(session: &impl Session) -> Verdict {
    session.transaction().claim(Privilege::RawAccess)?;
    let revision = Profiling::EVERY
        .into_iter()
        .try_fold(Revision::default(), |revision, profiling| {
            profiling.revise(session, revision)
        });
    match revision {
        Err(refusal) => Ok(Some(refusal)),
        Ok(revision) => session.revise(&revision).map(|()| None),
    }
}
