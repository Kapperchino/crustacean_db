use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_storage_server::{
    delivery::{Arrival, Interest, Origin, Phase, Reader, Recipient, Scope},
    feed_copy::Custody,
};

use crate::flow::Outcome;

#[repr(C)]
pub struct RawRecipient {
    holding: u32,
    phase: u32,
    fetched: i64,
}

impl From<RawRecipient> for Recipient {
    fn from(raw: RawRecipient) -> Self {
        match raw.holding {
            0 => Self::Unassigned,
            1 => Self::Arriving {
                phase: match raw.phase {
                    0 => Phase::AwaitsPrevious,
                    1 => Phase::Fetching,
                    2 => Phase::FetchingFeeds,
                    _ => Phase::Waiting,
                },
                fetched: Version(raw.fetched),
            },
            2 => Self::MovingIn(match raw.phase {
                0..=2 => Arrival::Loading,
                3 => Arrival::Replaying,
                4 | 5 => Arrival::Served,
                _ => Arrival::Abandoned,
            }),
            _ => Self::Readable,
        }
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_storage_delivery_accept(
    recipient: RawRecipient,
    clears: u32,
    fetched: u32,
    version: i64,
) -> Outcome {
    let scope = match clears {
        0 => Scope::Key,
        _ => Scope::Range,
    };
    let origin = match fetched {
        0 => Origin::Log,
        _ => Origin::Fetch,
    };
    Recipient::from(recipient)
        .accept(scope, origin, Version(version))
        .map(|delivery| delivery as u64)
        .into()
}

#[exported]
pub extern "C-unwind" fn crustacean_storage_delivery_interests(
    emptied: i64,
    stopped: i64,
    removing: u32,
    version: i64,
) -> u32 {
    let reader = Reader {
        emptied: Version(emptied),
        stopped: Version(stopped),
        custody: match removing {
            0 => Custody::Kept,
            _ => Custody::Leaving,
        },
    };
    u32::from(reader.interest(Version(version)) == Interest::Wanted)
}
