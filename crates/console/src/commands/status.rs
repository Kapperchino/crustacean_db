use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_encryption::json::{Json, Spelling};
use crustacean_runtime::{fault::Fault, host::Host};

use crate::{
    commands::configuration_file::load,
    desk::{Desk, Verdict, Versions},
    status::{Detail, Document, Mismatch, Readable, arranged, brief, bytes, report},
    text::before_nul,
};

const MIXED_VERSIONS: &str = "WARNING: One or more of the processes in the cluster is \
                              incompatible with this version of fdbcli.\n\n";
const NOT_FETCHED: &str = "ERROR: Failed to get status json from the cluster\n";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Level {
    Brief,
    Report(Detail),
    Raw,
}

impl Level {
    pub fn named(words: &[Bytes]) -> Option<Self> {
        match words {
            [_] => Some(Self::Report(Detail::Plain)),
            [_, level] => match &**level {
                b"details" => Some(Self::Report(Detail::Full)),
                b"minimal" => Some(Self::Brief),
                b"json" => Some(Self::Raw),
                _ => None,
            },
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Frame {
    Spaced,
    Bare,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Saved {
    Shown(Vec<u8>),
    Unreadable(Mismatch),
    Missing(Fault),
}

async fn fetch<D: Desk>(desk: &D) -> Result<Option<Json>, Fault> {
    let stored = desk.status().await?;
    if stored.is_none() {
        desk.warn(NOT_FETCHED);
    }
    Ok(stored.map(|stored| understood(&stored)))
}

fn understood(stored: &[u8]) -> Json {
    arranged(Json::read(stored, Spelling::Bytes).unwrap_or(Json::Null))
}

fn show<D: Desk>(desk: &D, document: &Json, level: Level) -> Result<(), Mismatch> {
    let root = Document::read(document)?;
    if desk.versions() == Versions::Mixed {
        desk.warn(MIXED_VERSIONS);
    }
    match level {
        Level::Brief => {
            let brief = brief(root);
            desk.tell(&brief.text);
            brief.warning.iter().for_each(|warning| desk.warn(warning));
        }
        Level::Report(detail) => {
            let text = report(root, detail, desk.host().now())?;
            desk.say(before_nul(&bytes(&text)));
        }
        Level::Raw => {
            desk.say(&document.pretty(Spelling::Bytes));
            desk.tell("\n");
        }
    }
    Ok(())
}

fn show_framed<D: Desk>(desk: &D, document: &Json, level: Level) -> Result<(), Fault> {
    let unknown = |_| Fault::genuine(ErrorCode::UNKNOWN_ERROR);
    Document::read(document).map_err(unknown)?;
    desk.tell("\n");
    show(desk, document, level).map_err(unknown)?;
    desk.tell("\n");
    Ok(())
}

pub async fn greet<D: Desk>(desk: &D) -> Result<(), Fault> {
    let document = fetch(desk).await?;
    document.map_or(Ok(()), |document| {
        show_framed(desk, &document, Level::Brief)
    })
}

pub async fn run<D: Desk>(desk: &D, words: &[Bytes], frame: Frame) -> Result<Verdict, Fault> {
    match Level::named(words) {
        None => Ok(Verdict::Misused),
        Some(level) => match (fetch(desk).await?, frame) {
            (None, _) => Ok(Verdict::Failed),
            (Some(document), Frame::Spaced) => {
                show_framed(desk, &document, level).map(|()| Verdict::Done)
            }
            (Some(document), Frame::Bare) => match show(desk, &document, level) {
                Ok(()) => Ok(Verdict::Done),
                Err(_) => Err(Fault::genuine(ErrorCode::UNKNOWN_ERROR)),
            },
        },
    }
}

fn wall_clock() -> f64 {
    let elapsed = SystemTime::now().duration_since(UNIX_EPOCH);
    elapsed.unwrap_or_default().as_secs_f64()
}

pub fn saved(host: &impl Host, path: &[u8]) -> Saved {
    match load(host, path) {
        Err(fault) => Saved::Missing(fault),
        Ok(stored) => {
            let document = understood(&stored);
            let text =
                Document::read(&document).and_then(|root| report(root, Detail::Full, wall_clock()));
            match text {
                Ok(text) => Saved::Shown(before_nul(&bytes(&text)).to_vec()),
                Err(mismatch) => Saved::Unreadable(mismatch),
            }
        }
    }
}
