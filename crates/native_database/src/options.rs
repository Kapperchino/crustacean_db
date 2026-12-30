use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_native_client::{
    admission::Addressing, departure::Access, entrance::Claim, wishes::Right,
};
use crustacean_read_your_writes::view::Sight;
use crustacean_runtime::fault::Fault;
use crustacean_special_keys::reading::Reach as SpecialReach;
use crustacean_wire::{domain::Flag, interface::common::ReadOptions, uid::Uid};

use crate::{
    proxies::Generation,
    tuning::Tuning,
    versions::{CAUSAL_READ_RISKY, Terms, Urgency},
};

const FIRST_API_WITH_PORTS: i32 = 630;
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Port {
    Omitted,
    Included,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CommitGuard {
    #[default]
    Strict,
    Lenient,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Counting {
    ByServers,
    ByEveryone,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tag {
    pub name: Bytes,
    pub counting: Counting,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Clears {
    #[default]
    ByShards,
    ByBytes,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SpecialKeys {
    #[default]
    ReadOnly,
    Writable,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Cache {
    #[default]
    Unused,
    Preferred,
    Refused,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Inspection {
    #[default]
    Omitted,
    Sampled,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Dump {
    #[default]
    Omitted,
    Written,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RetryLog {
    #[default]
    Silent,
    Kept,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Keeper {
    #[default]
    Application,
    Client,
}

#[derive(Clone, Debug)]
pub struct Options {
    pub cache: Cache,
    pub inspection: Inspection,
    pub dump: Dump,
    pub retry_log: RetryLog,
    pub keeper: Keeper,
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
    pub special_reach: SpecialReach,
    pub port: Port,
    pub guard: CommitGuard,
    pub tags: Vec<Tag>,
    pub clears: Clears,
    pub identity: Option<Bytes>,
    pub token: Option<Bytes>,
    pub read: Option<ReadOptions>,
    pub largest: i64,
    pub longest_pause: f64,
    pub patience: f64,
}

fn packed<'a>(tags: impl Iterator<Item = &'a Tag>) -> Option<Bytes> {
    let sized = |tag: &Tag| [&[tag.name.len() as u8][..], &tag.name].concat();
    let packed: Vec<u8> = tags.flat_map(sized).collect();
    (!packed.is_empty()).then(|| packed.into())
}

impl Options {
    pub fn new(api_version: i32, tuning: &Tuning) -> Self {
        Self {
            cache: Cache::default(),
            inspection: Inspection::default(),
            dump: Dump::default(),
            retry_log: RetryLog::default(),
            keeper: Keeper::default(),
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
            special_reach: SpecialReach::OneSection,
            port: match api_version >= FIRST_API_WITH_PORTS {
                true => Port::Included,
                false => Port::Omitted,
            },
            guard: CommitGuard::default(),
            tags: Vec::new(),
            clears: Clears::default(),
            identity: None,
            token: None,
            read: None,
            largest: tuning.transaction_size,
            longest_pause: tuning.pauses.longest,
            patience: 0.0,
        }
    }
}

pub const USUAL_READ: ReadOptions = ReadOptions {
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

    pub fn tag_names(&self) -> Vec<Bytes> {
        self.tags.iter().map(|tag| tag.name.clone()).collect()
    }

    pub fn packed_tags(&self) -> Option<Bytes> {
        packed(self.tags.iter())
    }

    pub fn packed_read_tags(&self) -> Option<Bytes> {
        let tags = self.tags.iter();
        packed(tags.filter(|tag| tag.counting == Counting::ByEveryone))
    }

    pub fn tagged(
        mut self,
        name: Bytes,
        counting: Counting,
        tuning: &Tuning,
    ) -> Result<Self, Fault> {
        let is_short = name.len() <= tuning.longest_tag;
        let has_room = self.tags.len() < tuning.most_tags;
        let known = self.tags.iter().position(|tag| tag.name == name);
        match (is_short, has_room, known) {
            (false, _, _) => Err(Fault::genuine(ErrorCode::TAG_TOO_LONG)),
            (true, false, _) => Err(Fault::genuine(ErrorCode::TOO_MANY_TAGS)),
            (true, true, None) => {
                self.tags.push(Tag { name, counting });
                Ok(self)
            }
            (true, true, Some(place)) => {
                if counting == Counting::ByEveryone {
                    self.tags[place].counting = counting;
                }
                Ok(self)
            }
        }
    }

    pub fn with(self, right: Right) -> Option<Self> {
        match right {
            Right::Nothing | Right::KeepLock | Right::KeepLog => Some(self),
            Right::TraceRequests => Some(self.reading(|read| ReadOptions {
                debug_id: Some(Uid::random()),
                ..read
            })),
            Right::DumpMutations => Some(Self {
                dump: Dump::Written,
                ..self
            }),
            Right::CheckWrites => Some(Self {
                inspection: Inspection::Sampled,
                ..self
            }),
            Right::UseVersionCache => Some(Self {
                cache: match self.cache {
                    Cache::Refused => Cache::Refused,
                    Cache::Unused | Cache::Preferred => Cache::Preferred,
                },
                ..self
            }),
            Right::SkipVersionCache => Some(Self {
                cache: Cache::Refused,
                ..self
            }),
            Right::KeepIdentity => Some(Self {
                keeper: Keeper::Client,
                ..self
            }),
            Right::DropToken => Some(Self {
                token: None,
                ..self
            }),
            Right::EstimateClearsExpensively => Some(Self {
                clears: Clears::ByBytes,
                ..self
            }),
            Right::IncludePort => Some(Self {
                port: Port::Included,
                ..self
            }),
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
            Right::ReadWhenLocked => {
                let lock = match self.lock {
                    Lock::Respected => Lock::IgnoredByReads,
                    Lock::IgnoredByReads | Lock::Ignored => self.lock,
                };
                Some(self.unlocked(lock))
            }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_tags_for_automatic_throttling_are_sent_with_reads() {
        let options = Options::new(730, &Tuning::default());
        assert_eq!(options.packed_tags(), None);
        let options = options
            .tagged("web".into(), Counting::ByServers, &Tuning::default())
            .unwrap();
        let options = options
            .tagged("batch".into(), Counting::ByEveryone, &Tuning::default())
            .unwrap();
        assert_eq!(options.tag_names(), ["web", "batch"]);
        assert_eq!(options.packed_tags(), Some("\u{3}web\u{5}batch".into()));
        assert_eq!(options.packed_read_tags(), Some("\u{5}batch".into()));
    }

    #[test]
    fn reading_when_locked_takes_no_right_to_write() {
        let after = |rights: &[Right]| {
            let options = Options::new(730, &Tuning::default());
            let claimed = |options: Options, right: &Right| options.with(*right).unwrap();
            rights.iter().fold(options, claimed).lock
        };
        let (reads, writes) = (Right::ReadWhenLocked, Right::WriteWhenLocked);
        assert_eq!(after(&[reads]), Lock::IgnoredByReads);
        assert_eq!(after(&[reads, writes]), Lock::Ignored);
        assert_eq!(after(&[writes, reads]), Lock::Ignored);
        assert_eq!(after(&[reads, reads]), Lock::IgnoredByReads);
    }

    #[test]
    fn tags_are_limited_in_length_and_number() {
        let tagged = |options: Options, name: &str| {
            let name = Bytes::copy_from_slice(name.as_bytes());
            options.tagged(name, Counting::ByServers, &Tuning::default())
        };
        let refused = |outcome: Result<Options, Fault>| outcome.err().map(|fault| fault.code);
        let longest = "a".repeat(255);
        assert!(tagged(Options::new(730, &Tuning::default()), &longest).is_ok());
        let longer = tagged(
            Options::new(730, &Tuning::default()),
            &format!("{longest}a"),
        );
        assert_eq!(refused(longer), Some(ErrorCode::TAG_TOO_LONG));
        let names = ["a", "b", "c", "a", "d", "e"];
        let full = names
            .into_iter()
            .try_fold(Options::new(730, &Tuning::default()), tagged);
        let full = full.unwrap();
        assert_eq!(full.tag_names(), ["a", "b", "c", "d", "e"]);
        assert_eq!(refused(tagged(full, "a")), Some(ErrorCode::TOO_MANY_TAGS));
    }

    #[test]
    fn terms_remember_their_urgency() {
        [Urgency::Batch, Urgency::Default, Urgency::Immediate]
            .into_iter()
            .for_each(|urgency| {
                let terms = Terms::new(urgency, Generation::Provisional, CAUSAL_READ_RISKY);
                assert_eq!(terms.urgency(), urgency);
            });
    }
}
