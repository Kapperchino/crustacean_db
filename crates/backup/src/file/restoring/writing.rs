use std::ops::Range;

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Odds, Site},
};

use crate::{
    database::{Attempt, Transaction},
    file::{
        depot::{ACCESS, Depot, Shop},
        restoring::records::{FileKind, RestoreFile},
        schema::Parameter,
    },
};

pub const FILE: Parameter<RestoreFile> = Parameter::named("inputFile");
pub const OFFSET: Parameter<i64> = Parameter::named("readOffset");
pub const LENGTH: Parameter<i64> = Parameter::named("readLen");
const ODD_BYTES: Range<i64> = 262_144..10_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pace {
    AtLeastOnce,
    WhileRowsRemain,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Share {
    pub start: usize,
    pub bytes: i64,
}

impl Share {
    pub fn end(&self, sizes: impl Iterator<Item = usize>) -> Self {
        sizes.fold(
            Self {
                start: self.start,
                bytes: 0,
            },
            |taken, size| match taken.bytes < self.bytes {
                true => Self {
                    start: taken.start + 1,
                    bytes: taken.bytes + size as i64,
                },
                false => taken,
            },
        )
    }
}

pub fn write_limit<D: Depot>(shop: &Shop<D>, kind: FileKind) -> i64 {
    let number = match kind {
        FileKind::Range => 7,
        FileKind::Log => 8,
    };
    let odd = Site {
        component: "FileBackupAgent",
        number,
    };
    match shop.host().misbehaves(odd, Odds::Usual) {
        true => shop.host().between(ODD_BYTES),
        false => shop.knobs().restore_write_bytes,
    }
}

pub async fn write_shares<T: Transaction>(
    transaction: &T,
    rows: usize,
    limit: i64,
    pace: Pace,
    write: impl AsyncFn(Share) -> Result<usize, Fault>,
) -> Result<(), Fault> {
    transaction.reset()?;
    let mut share = Share {
        start: 0,
        bytes: limit,
    };
    let mut remaining = match pace {
        Pace::AtLeastOnce => true,
        Pace::WhileRowsRemain => rows > 0,
    };
    while remaining {
        let written = async {
            ACCESS
                .iter()
                .try_for_each(|privilege| transaction.claim(*privilege))?;
            write(share).await
        };
        match Attempt::on(transaction).settle(written).await {
            Ok(next) => {
                share.start = next;
                remaining = next < rows;
                match (remaining, pace) {
                    (false, Pace::AtLeastOnce) => {}
                    _ => transaction.reset()?,
                }
            }
            Err(fault) if fault.code == ErrorCode::TRANSACTION_TOO_LARGE => share.bytes /= 2,
            Err(fault) => transaction.recover(fault).await?,
        }
    }
    Ok(())
}
