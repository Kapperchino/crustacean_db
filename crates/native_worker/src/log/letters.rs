use bytes::Bytes;
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_log::{
    commit::{Committer, Moment, Novelty, Submission},
    identity::LogId,
    peek::{Caller, Patience, Reply, Request, Scope},
    sessions::{Handoff, Turn},
};
use crustacean_native_network::service::Caller as Correspondent;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
};
use crustacean_wire::{
    domain::Flag,
    interface::log::{TLogCommitReply, TLogCommitRequest, TLogPeekReply, TLogPeekRequest},
};

use crate::voice::Voice;

pub struct PeekLetter(pub Correspondent<TLogPeekReply>);

fn told(reply: Reply) -> TLogPeekReply {
    let messages: Vec<&[u8]> = reply.messages.slices().collect();
    TLogPeekReply {
        messages: Bytes::from(messages.concat()),
        end: reply.end,
        popped: reply.popped,
        max_known: reply.latest,
        minimum_known_committed: reply.least_known_committed,
        begin: reply.begin,
        only_spilled: match reply.scope {
            Scope::Everything => Flag::Off,
            Scope::SpilledOnly => Flag::On,
        },
    }
}

impl Caller for PeekLetter {
    fn answer(self: Box<Self>, reply: Reply) {
        self.0.answer(Ok(told(reply)));
    }

    fn refuse(self: Box<Self>, fault: Fault) {
        self.0.answer(Err(fault.code));
    }
}

pub fn asked(request: &TLogPeekRequest) -> Request {
    Request {
        tag: request.tag,
        asked: Handoff {
            begin: request.begin,
            scope: match request.only_spilled {
                Flag::Off => Scope::Everything,
                Flag::On => Scope::SpilledOnly,
            },
        },
        patience: match request.return_if_blocked {
            Flag::Off => Patience::Wait,
            Flag::On => Patience::Refuse,
        },
        turn: request.sequence.as_ref().map(|sequence| Turn {
            session: LogId([sequence.peeker.first, sequence.peeker.second]),
            number: sequence.number,
        }),
    }
}

pub struct CommitLetter {
    pub voice: Voice,
    pub messages: Bytes,
    pub caller: Correspondent<TLogCommitReply>,
}

impl Committer for CommitLetter {
    fn messages(&self) -> Bytes {
        self.messages.clone()
    }

    fn witness(&self, moment: Moment) {
        if moment == Moment::Slow {
            let slow = Event::new(Severity::Warning, c"TLogQueueCommitSlow").once_per_second();
            self.voice.report(slow);
        }
    }

    fn answer(self: Box<Self>, known_committed: Version, _novelty: Novelty) {
        self.caller.answer(Ok(TLogCommitReply {
            version: known_committed,
        }));
    }

    fn refuse(self: Box<Self>, fault: Fault) {
        self.caller.answer(Err(fault.code));
    }
}

pub fn submitted(request: &TLogCommitRequest) -> Submission {
    Submission {
        previous: request.previous_version,
        version: request.version,
        known_committed: request.known_committed,
        least_known_committed: request.minimum_known_committed,
    }
}

pub const STOPPED: ErrorCode = ErrorCode::TLOG_STOPPED;
