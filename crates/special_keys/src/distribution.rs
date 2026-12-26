use bytes::Bytes;
use crustacean_backup::{
    database::{Privilege, Row, Transaction},
    wire::Reader,
};
use crustacean_core::key::KeyRange;
use crustacean_management::maintenance::{
    DISTRIBUTION_MODE, REBALANCE_IGNORED, switch_distribution,
};
use crustacean_runtime::fault::Fault;

use crate::{
    draft::{Change, Draft, merged, row_within},
    refusal::{Refusal, Verdict},
    session::{Session, View},
    versions::parsed,
};

pub const SETTINGS: &[u8] = b"\xff\xff/management/data_distribution/";
const MODE: &[u8] = b"mode";
const IGNORED: &[u8] = b"rebalance_ignored";
const COMMAND: &str = "datadistribution";
const BAD_MODE: &str = "Please set the value of the data_distribution/mode to 0(disable) or 1(enable), other values are \
not allowed";
const BAD_KEY: &str =
    "Changing invalid keys, please read the documentation to check valid keys in the range";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Setting {
    Mode,
    Ignored,
}

impl Setting {
    const EVERY: [Self; 2] = [Self::Mode, Self::Ignored];

    fn key(self) -> Bytes {
        let name = match self {
            Self::Mode => MODE,
            Self::Ignored => IGNORED,
        };
        [SETTINGS, name].concat().into()
    }

    fn stored_key(self) -> &'static [u8] {
        match self {
            Self::Mode => DISTRIBUTION_MODE,
            Self::Ignored => REBALANCE_IGNORED,
        }
    }

    fn shown(self, stored: Option<Bytes>) -> Result<Option<Bytes>, Fault> {
        match (self, stored) {
            (Self::Mode, Some(mode)) => Reader::new(&mode)
                .i32()
                .map(|mode| Some(mode.to_string().into())),
            (Self::Mode, None) => Ok(Some(Bytes::from_static(b"-1"))),
            (Self::Ignored, stored) => Ok(stored.map(|_| Bytes::new())),
        }
    }

    async fn read(self, session: &impl Session, range: &KeyRange) -> Result<Option<Row>, Fault> {
        let key = self.key();
        let is_drafted = session.view() == View::Merged && session.draft(&key).is_some();
        match range.contains(&key) && !is_drafted {
            false => Ok(None),
            true => {
                let stored = session.transaction().get(self.stored_key()).await?;
                let value = self.shown(stored)?;
                Ok(value.and_then(|value| row_within(range, key, value)))
            }
        }
    }
}

pub async fn read(session: &impl Session, range: &KeyRange) -> Result<Vec<Row>, Fault> {
    session.transaction().claim(Privilege::RawAccess)?;
    let mode = Setting::Mode.read(session, range).await?;
    let ignored = Setting::Ignored.read(session, range).await?;
    Ok(merged(
        session,
        range,
        mode.into_iter().chain(ignored).collect(),
    ))
}

fn set_mode(session: &impl Session, value: &[u8]) -> Verdict {
    match parsed::<i32>(value) {
        Some(mode @ 0..=2) => {
            switch_distribution(session.clerk(), &session.transaction(), mode).map(|()| None)
        }
        Some(_) => Ok(Some(Refusal::of(COMMAND, BAD_MODE))),
        None => {
            let message = [b"Invalid datadistribution mode(int): ", value].concat();
            Ok(Some(Refusal::of(COMMAND, message)))
        }
    }
}

fn apply(session: &impl Session, draft: &Draft) -> Verdict {
    let transaction = session.transaction();
    match &draft.change {
        None => Ok(None),
        Some(Change::Set(value)) => {
            let named = Setting::EVERY
                .into_iter()
                .find(|setting| draft.range == KeyRange::single(setting.key()));
            match named {
                Some(Setting::Mode) => set_mode(session, value),
                Some(Setting::Ignored) => transaction.set(REBALANCE_IGNORED, value).map(|()| None),
                None => Ok(Some(Refusal::of(COMMAND, BAD_KEY))),
            }
        }
        Some(Change::Clear) => Setting::EVERY
            .into_iter()
            .find(|setting| draft.range.contains(&setting.key()))
            .map_or(Ok(()), |setting| {
                transaction.clear(&KeyRange::single(setting.stored_key().into()))
            })
            .map(|()| None),
    }
}

pub fn commit(session: &impl Session) -> Verdict {
    session.transaction().claim(Privilege::RawAccess)?;
    session
        .drafts(&KeyRange::starting_with(SETTINGS.into()))
        .iter()
        .try_fold(
            None,
            |refusal, draft| Ok(apply(session, draft)?.or(refusal)),
        )
}
