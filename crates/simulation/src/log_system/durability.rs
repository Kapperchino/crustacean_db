use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_log_system::durability::{Durable, Inquest, Locked, Redundancy, Reply};
use crustacean_runtime::host::Host;

use crate::{
    host::FlowHost,
    log_system::{
        history::{UNKNOWN, known},
        placement::{Located, draw},
    },
    memory::Items,
};

#[repr(C)]
pub struct RawReply {
    pub end: i64,
    pub known_committed: i64,
}

impl RawReply {
    const SILENT: Self = Self {
        end: UNKNOWN,
        known_committed: UNKNOWN,
    };
}

impl From<RawReply> for Option<Durable> {
    fn from(raw: RawReply) -> Self {
        known(raw.end).map(|end| Durable {
            end,
            known_committed: Version(raw.known_committed),
        })
    }
}

impl From<RawReply> for Durable {
    fn from(raw: RawReply) -> Self {
        Self {
            end: Version(raw.end),
            known_committed: Version(raw.known_committed),
        }
    }
}

impl From<&RawReply> for Reply {
    fn from(reply: &RawReply) -> Self {
        match reply.end {
            UNKNOWN => Self::Silent,
            end => Self::Locked(Locked {
                end: Version(end),
                known_committed: Version(reply.known_committed),
            }),
        }
    }
}

#[repr(C)]
pub struct RawInquest {
    id: [u64; 2],
    replication: i32,
    anti_quorum: i32,
    replies: Items<RawReply>,
    epoch_end: i64,
    previous_end: i64,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_durable(
    located: &Located,
    inquest: RawInquest,
) -> RawReply {
    let replies: Vec<Reply> = unsafe { inquest.replies.as_slice() }
        .iter()
        .map(Reply::from)
        .collect();
    let (replication, anti_quorum) = (inquest.replication, inquest.anti_quorum);
    let conclusion = Inquest {
        roster: located.placement.roster(),
        redundancy: Redundancy::new(replies.len(), replication as usize, anti_quorum as usize),
        replies: &replies,
        epoch_end: Version(inquest.epoch_end),
    }
    .conclude(known(inquest.previous_end), &mut draw);
    let host = FlowHost { id: inquest.id };
    conclusion
        .events
        .into_iter()
        .for_each(|event| host.report(event));
    conclusion
        .durable
        .map_or(RawReply::SILENT, |durable| RawReply {
            end: durable.end.0,
            known_committed: durable.known_committed.0,
        })
}
