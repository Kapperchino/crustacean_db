use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::fault::Fault;

use crate::{evaluation::Stamp, fence::Claim, lineage::GranuleId};

const RESHAPED: i64 = i64::MAX;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Mode {
    Serving,
    Restoring,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Lease {
    pub stamp: Stamp,
    pub granule: GranuleId,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Bid {
    pub stamp: Stamp,
    pub unused: GranuleId,
    pub mode: Mode,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum ChangeFeed {
    Kept,
    Created,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Files {
    Unneeded,
    Existing,
    Vacant,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Opening {
    pub granule: GranuleId,
    pub change_feed: ChangeFeed,
    pub files: Files,
}

fn granted(claim: Claim, opening: Opening) -> Result<Opening, ErrorCode> {
    match claim {
        Claim::Granted => Ok(opening),
        Claim::Refused => Err(ErrorCode::GRANULE_ASSIGNMENT_CONFLICT),
    }
}

impl Bid {
    fn new_feed(&self) -> ChangeFeed {
        match self.mode {
            Mode::Serving => ChangeFeed::Created,
            Mode::Restoring => ChangeFeed::Kept,
        }
    }

    fn first(&self, recorded: Option<GranuleId>) -> Opening {
        Opening {
            granule: recorded.unwrap_or(self.unused),
            change_feed: self.new_feed(),
            files: match self.mode {
                Mode::Serving => Files::Unneeded,
                Mode::Restoring => Files::Existing,
            },
        }
    }

    fn reshaped(&self, lease: &Lease, granule: GranuleId) -> Result<Opening, ErrorCode> {
        let any_seqno = Stamp {
            epoch: self.stamp.epoch,
            seqno: RESHAPED,
        };
        match lease.stamp.seqno {
            RESHAPED => granted(
                Claim::new(any_seqno, lease.stamp),
                Opening {
                    granule,
                    change_feed: ChangeFeed::Created,
                    files: Files::Vacant,
                },
            ),
            _ => Err(Fault::violated("an older manager only meets a reshaped lease").code),
        }
    }
}

impl Opening {
    pub fn new(
        bid: &Bid,
        lease: Option<&Lease>,
        recorded: Option<GranuleId>,
    ) -> Result<Self, ErrorCode> {
        match (lease, recorded) {
            (None, _) => Ok(bid.first(recorded)),
            (Some(lease), Some(granule)) if granule != lease.granule => {
                bid.reshaped(lease, granule)
            }
            (Some(lease), _) => granted(
                Claim::new(bid.stamp, lease.stamp),
                Self {
                    granule: lease.granule,
                    change_feed: ChangeFeed::Kept,
                    files: match recorded {
                        Some(_) => Files::Existing,
                        None => Files::Vacant,
                    },
                },
            ),
        }
    }

    pub fn durable(
        files: Files,
        snapshot: Option<Version>,
        delta: Option<Version>,
    ) -> Result<Option<Version>, ErrorCode> {
        match (files, snapshot, delta) {
            (_, None, None) => Ok(None),
            (Files::Existing, Some(snapshot), delta) => Ok(delta.or(Some(snapshot))),
            _ => Err(Fault::violated("an existing granule has a snapshot").code),
        }
    }
}
