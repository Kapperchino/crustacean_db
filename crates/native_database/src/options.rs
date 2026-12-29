use crustacean_native_client::{
    admission::Addressing, departure::Access, entrance::Claim, wishes::Right,
};
use crustacean_read_your_writes::view::Sight;
use crustacean_wire::{domain::Flag, interface::common::ReadOptions};

use crate::{
    knobs::{PAUSES, TRANSACTION_SIZE},
    proxies::Generation,
    versions::{CAUSAL_READ_RISKY, Terms, Urgency},
};

const EVERY_KEY: &[u8] = b"\xff\xff";
const ORDINARY_KEYS: &[u8] = b"\xff";

pub mod read_kind {
    pub const LOW: i32 = 2;
    pub const NORMAL: i32 = 3;
    pub const HIGH: i32 = 4;
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Lock {
    #[default]
    Respected,
    IgnoredByReads,
    Ignored,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Reach {
    #[default]
    Ordinary,
    ReadsSystem,
    WritesSystem,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Risk {
    #[default]
    Avoided,
    Taken,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Route {
    #[default]
    AnyProxy,
    FirstProxy,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Place {
    #[default]
    Anywhere,
    FirstInBatch,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Quota {
    #[default]
    Respected,
    Bypassed,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Conflicts {
    #[default]
    Counted,
    Reported,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SpecialKeys {
    #[default]
    ReadOnly,
    Writable,
}

#[derive(Clone, Debug)]
pub struct Options {
    pub urgency: Urgency,
    pub generation: Generation,
    pub reads: Risk,
    pub writes: Risk,
    pub route: Route,
    pub place: Place,
    pub quota: Quota,
    pub lock: Lock,
    pub reach: Reach,
    pub addressing: Addressing,
    pub conflicts: Conflicts,
    pub next_claim: Claim,
    pub sight: Sight,
    pub special_keys: SpecialKeys,
    pub read: Option<ReadOptions>,
    pub largest: i64,
    pub longest_pause: f64,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            urgency: Urgency::default(),
            generation: Generation::default(),
            reads: Risk::default(),
            writes: Risk::default(),
            route: Route::default(),
            place: Place::default(),
            quota: Quota::default(),
            lock: Lock::default(),
            reach: Reach::default(),
            addressing: Addressing::Plain,
            conflicts: Conflicts::default(),
            next_claim: Claim::Conflicting,
            sight: Sight::Guarded,
            special_keys: SpecialKeys::default(),
            read: None,
            largest: TRANSACTION_SIZE,
            longest_pause: PAUSES.longest,
        }
    }
}

const USUAL_READ: ReadOptions = ReadOptions {
    kind: read_kind::NORMAL,
    cache_result: Flag::On,
    debug_id: None,
    consistency_check_start: None,
    lock_aware: Flag::Off,
};

impl Options {
    pub fn first_forbidden_key(&self) -> &'static [u8] {
        match self.reach {
            Reach::WritesSystem => EVERY_KEY,
            Reach::Ordinary | Reach::ReadsSystem => ORDINARY_KEYS,
        }
    }

    pub fn end_of_reads(&self) -> &'static [u8] {
        match self.reach {
            Reach::WritesSystem | Reach::ReadsSystem => EVERY_KEY,
            Reach::Ordinary => ORDINARY_KEYS,
        }
    }

    pub fn access(&self) -> Access {
        match self.lock {
            Lock::IgnoredByReads => Access::ReadOnly,
            Lock::Respected | Lock::Ignored => Access::ReadWrite,
        }
    }

    pub fn terms(&self) -> Terms {
        let risks = match self.reads {
            Risk::Avoided => 0,
            Risk::Taken => CAUSAL_READ_RISKY,
        };
        Terms::new(self.urgency, self.generation, risks)
    }

    fn reading(self, change: impl FnOnce(ReadOptions) -> ReadOptions) -> Self {
        let read = self.read.clone().unwrap_or(USUAL_READ);
        Self {
            read: Some(change(read)),
            ..self
        }
    }

    fn at_read_priority(self, kind: i32) -> Self {
        self.reading(|read| ReadOptions { kind, ..read })
    }

    fn caching(self, cache_result: Flag) -> Self {
        self.reading(|read| ReadOptions {
            cache_result,
            ..read
        })
    }

    fn unlocked(self, lock: Lock) -> Self {
        Self { lock, ..self }.reading(|read| ReadOptions {
            lock_aware: Flag::On,
            ..read
        })
    }

    pub fn with(self, right: Right) -> Option<Self> {
        match right {
            Right::Nothing | Right::KeepLock | Right::IncludePort => Some(self),
            Right::RiskCausalReads => Some(Self {
                reads: Risk::Taken,
                ..self
            }),
            Right::RiskCausalWrites => Some(Self {
                writes: Risk::Taken,
                ..self
            }),
            Right::CommitOnFirstProxy => Some(Self {
                route: Route::FirstProxy,
                ..self
            }),
            Right::CacheReads => Some(self.caching(Flag::On)),
            Right::LeaveReadsUncached => Some(self.caching(Flag::Off)),
            Right::ReadNormally => Some(self.at_read_priority(read_kind::NORMAL)),
            Right::ReadPatiently => Some(self.at_read_priority(read_kind::LOW)),
            Right::ReadUrgently => Some(self.at_read_priority(read_kind::HIGH)),
            Right::ActImmediately => Some(Self {
                urgency: Urgency::Immediate,
                ..self
            }),
            Right::ActInBatch => Some(Self {
                urgency: Urgency::Batch,
                ..self
            }),
            Right::AccessRawKeys => Some(Self {
                addressing: Addressing::Raw,
                ..self
            }),
            Right::BypassStorageQuota => Some(Self {
                quota: Quota::Bypassed,
                ..self
            }),
            Right::WriteWhenLocked => Some(self.unlocked(Lock::Ignored)),
            Right::ReadWhenLocked => Some(self.unlocked(Lock::IgnoredByReads)),
            Right::GoFirstInBatch => Some(Self {
                place: Place::FirstInBatch,
                ..self
            }),
            Right::UseProvisionalProxies => Some(Self {
                generation: Generation::Provisional,
                ..self
            }),
            Right::ReportConflictingKeys => Some(Self {
                conflicts: Conflicts::Reported,
                ..self
            }),
            _ => None,
        }
    }
}
