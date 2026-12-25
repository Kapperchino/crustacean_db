use std::{
    collections::{BTreeMap, BTreeSet, btree_map},
    ffi::CStr,
    ops::Bound,
};

use bytes::Bytes;
use crustacean_core::{atomic::AtomicOp, key::KeyRange, version::Version};
use crustacean_runtime::{
    event::{Event, Repetition, Severity},
    fault::Fault,
    host::Host,
};

use crate::{
    change::{Change, Kind},
    messages::Moment,
    trace::unsigned,
};

const OVERHEAD_BYTES: usize = 12;

const UNWRITTEN: Moment = Moment {
    version: Version(0),
    sub: 0,
};

const FETCHED: Moment = Moment {
    version: Version(1),
    sub: 0,
};

#[derive(Clone, Debug, PartialEq, Eq)]
enum Effect {
    Set,
    Clear,
    Modify(AtomicOp),
}

impl TryFrom<Kind> for Effect {
    type Error = Fault;

    fn try_from(kind: Kind) -> Result<Self, Fault> {
        match kind.0 {
            0 => Ok(Self::Set),
            1 => Ok(Self::Clear),
            2 => Ok(Self::Modify(AtomicOp::Add)),
            6 | 19 => Ok(Self::Modify(AtomicOp::And)),
            7 => Ok(Self::Modify(AtomicOp::Or)),
            8 => Ok(Self::Modify(AtomicOp::Xor)),
            9 => Ok(Self::Modify(AtomicOp::AppendIfFits)),
            12 => Ok(Self::Modify(AtomicOp::Max)),
            13 | 18 => Ok(Self::Modify(AtomicOp::Min)),
            16 => Ok(Self::Modify(AtomicOp::ByteMin)),
            17 => Ok(Self::Modify(AtomicOp::ByteMax)),
            20 => Ok(Self::Modify(AtomicOp::CompareAndClear)),
            _ => Err(Fault::violated("a staged mutation type is known")),
        }
    }
}

const NO_KIND: Kind = Kind(24);

#[derive(Clone, Debug, PartialEq, Eq)]
enum Buffered {
    Unknown,
    Set(Bytes),
    Cleared(Bytes),
}

impl Buffered {
    fn kind(&self) -> Kind {
        match self {
            Self::Unknown => NO_KIND,
            Self::Set(_) => Kind::SET,
            Self::Cleared(_) => Kind::CLEAR_RANGE,
        }
    }

    fn value(&self) -> Option<&Bytes> {
        match self {
            Self::Unknown => None,
            Self::Set(value) | Self::Cleared(value) => Some(value),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Occasion {
    MissingBase,
    FetchedBase,
    KnownBase,
}

impl Occasion {
    fn name(self) -> &'static str {
        match self {
            Self::MissingBase => "GetAndComputeStagingKeysNoBaseValueInDB",
            Self::FetchedBase => "GetAndComputeStagingKeys",
            Self::KnownBase => "HasBaseValue",
        }
    }
}

pub struct Observer<'a, H: Host> {
    pub host: &'a H,
    pub batch: i32,
    pub longest_value: usize,
}

impl<H: Host> Observer<'_, H> {
    fn event(&self, event: Event, occasion: Occasion) -> Event {
        event
            .detail(c"BatchIndex", i64::from(self.batch))
            .detail(c"Context", occasion.name())
    }

    fn report_unusable(
        &self,
        kind: &'static CStr,
        occasion: Occasion,
        at: Moment,
        change: &Change,
    ) {
        self.host.report(
            self.event(Event::error(kind), occasion)
                .detail(c"MutationType", change.kind.name())
                .detail(c"Version", at.to_string()),
        );
    }
}

#[derive(Clone, Debug)]
struct Staged {
    at: Moment,
    buffered: Buffered,
    pending: BTreeMap<Moment, Change>,
}

impl Default for Staged {
    fn default() -> Self {
        Self {
            at: UNWRITTEN,
            buffered: Buffered::Unknown,
            pending: BTreeMap::new(),
        }
    }
}

impl Staged {
    fn buffer(&mut self, host: &impl Host, at: Moment, key: &Bytes, buffered: Buffered) {
        match self.at.cmp(&at) {
            std::cmp::Ordering::Less => {
                self.at = at;
                self.buffered = buffered;
            }
            std::cmp::Ordering::Equal => {
                assert_eq!(self.buffered, buffered);
                let change = Change {
                    kind: buffered.kind(),
                    first: key.clone(),
                    second: buffered.value().cloned().unwrap_or_default(),
                };
                host.report(
                    unsigned(Severity::Info, c"SameVersion")
                        .detail(c"Version", at.to_string())
                        .detail(c"Mutation", &change),
                );
            }
            std::cmp::Ordering::Greater => {}
        }
    }

    fn postpone(&mut self, host: &impl Host, at: Moment, change: Change) {
        assert_ne!(self.at, at);
        match self.pending.entry(at) {
            btree_map::Entry::Vacant(slot) => {
                slot.insert(change);
            }
            btree_map::Entry::Occupied(known) => {
                host.report(
                    unsigned(Severity::Info, c"SameVersion")
                        .detail(c"Version", self.at.to_string())
                        .detail(c"NewVersion", at.to_string())
                        .detail(c"OldMutation", known.get())
                        .detail(c"NewMutation", &change),
                );
                assert_eq!(*known.get(), change);
            }
        }
    }

    fn modified(
        &self,
        key: &Bytes,
        op: AtomicOp,
        operand: &Bytes,
        longest_value: usize,
    ) -> Buffered {
        let result = op.apply(self.buffered.value(), operand, longest_value);
        match (op, result, &self.buffered) {
            (_, None, _) => Buffered::Cleared(key.clone()),
            (AtomicOp::CompareAndClear, Some(_), unchanged) => unchanged.clone(),
            (_, Some(value), _) => Buffered::Set(value),
        }
    }

    fn describe(&self, event: Event, key: &Bytes) -> Event {
        let kind = match self.buffered {
            Buffered::Unknown => "[Unset]",
            _ => self.buffered.kind().name(),
        };
        let largest = self.pending.last_key_value();
        let largest = largest.map_or("[none]".to_string(), |(at, _)| at.to_string());
        event
            .detail(c"Version", self.at.to_string())
            .detail(c"Key", key)
            .detail(c"Value", self.buffered.value().unwrap_or(&Bytes::new()))
            .detail(c"MType", kind)
            .detail(c"LargestPendingVersion", largest)
            .detail(c"PendingMutations", self.pending.len())
    }

    fn compare(&self, observer: &Observer<impl Host>, occasion: Occasion, change: &Change) {
        let kind = self.buffered.kind();
        let value = self.buffered.value().cloned().unwrap_or_default();
        let is_write = [Kind::SET, Kind::CLEAR_RANGE].contains(&change.kind);
        if is_write && (kind, &value) != (change.kind, &change.second) {
            let event = Event::error(c"FastRestoreApplierPrecomputeResultUnhandledSituation");
            observer.host.report(
                observer
                    .event(event, occasion)
                    .detail(c"BufferedType", kind.name())
                    .detail(c"PendingType", change.kind.name())
                    .detail(c"BufferedVal", value)
                    .detail(c"PendingVal", &change.second),
            );
        }
    }

    fn follow(
        &self,
        observer: &Observer<impl Host>,
        occasion: Occasion,
        at: Moment,
        change: &Change,
    ) -> Buffered {
        match Effect::try_from(change.kind) {
            Ok(Effect::Modify(op)) => {
                self.modified(&change.first, op, &change.second, observer.longest_value)
            }
            Ok(Effect::Set | Effect::Clear) => {
                let kind = c"FastRestoreApplierPrecomputeResultUnexpectedSet";
                observer.report_unusable(kind, occasion, at, change);
                Buffered::Set(self.buffered.value().cloned().unwrap_or_default())
            }
            Err(_) => {
                let kind = c"FastRestoreApplierPrecomputeResultSkipUnexpectedBackupMutation";
                observer.report_unusable(kind, occasion, at, change);
                self.buffered.clone()
            }
        }
    }

    fn settle(&mut self, observer: &Observer<impl Host>, occasion: Occasion, key: &Bytes) {
        observer.host.mention(
            Event::new(Severity::Verbose, c"FastRestoreApplierPrecomputeResult"),
            |event| self.describe(observer.event(event, occasion), key),
        );
        if let Some(change) = self.pending.get(&self.at) {
            self.compare(observer, occasion, change);
        }
        let pending = std::mem::take(&mut self.pending);
        pending
            .range((Bound::Excluded(self.at), Bound::Unbounded))
            .for_each(|(at, change)| {
                self.buffered = self.follow(observer, occasion, *at, change);
                self.at = *at;
            });
        self.pending = pending;
    }

    fn unsettled(&self, key: &Bytes) -> Option<Event> {
        self.pending
            .last_key_value()
            .filter(|(last, _)| self.at < **last)
            .map(|(last, _)| {
                unsigned(Severity::Info, c"FastRestoreApplierAllKeysPrecomputedFalse")
                    .detail(c"Key", key)
                    .detail(c"BufferedVersion", self.at.to_string())
                    .detail(c"MaxPendingVersion", last.to_string())
            })
    }

    fn report_missing(&self, observer: &Observer<impl Host>, key: &Bytes) {
        let kind = c"FastRestoreApplierGetAndComputeStagingKeysNoBaseValueInDB";
        observer.host.mention(
            Event::new(Severity::Debug, kind).repeated(Repetition::OncePerFiveSeconds),
            |event| {
                event
                    .detail(c"BatchIndex", i64::from(observer.batch))
                    .detail(c"Key", key)
                    .detail(c"IsReady", 1_i64)
                    .detail(c"PendingMutations", self.pending.len())
                    .detail(c"StagingKeyType", self.buffered.kind().name())
            },
        );
        self.pending.iter().for_each(|(at, change)| {
            observer
                .host
                .mention(unsigned(Severity::Debug, kind), |event| {
                    event
                        .detail(c"PendingMutationVersion", at.to_string())
                        .detail(c"PendingMutation", change.to_string())
                });
        });
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Update {
    Set(Bytes),
    Clear(Bytes),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Write {
    pub key: Bytes,
    pub at: Moment,
    pub update: Update,
}

impl Write {
    fn bytes(&self) -> usize {
        let (Update::Set(value) | Update::Clear(value)) = &self.update;
        OVERHEAD_BYTES + self.key.len() + value.len()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WriteBatch {
    pub begin: Bytes,
    pub writes: Vec<Write>,
}

impl WriteBatch {
    pub fn bytes(&self) -> usize {
        self.writes.iter().map(Write::bytes).sum()
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct WritePlan {
    pub batches: Vec<WriteBatch>,
    pub bytes: f64,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Cleared {
    at: Moment,
    begin: Bytes,
    end: Bytes,
}

impl Cleared {
    fn overrun(&self, key: &Bytes, bound: &Bytes) -> Event {
        let kind = c"FastRestoreApplerPhasePrecomputeMutationsResultIncorrectUpperBound";
        unsigned(Severity::Error, kind)
            .detail(c"Key", key)
            .detail(c"ClearRangeUpperBound", &self.end)
            .detail(c"UsedUpperBound", bound)
    }
}

#[derive(Default)]
pub struct Staging {
    keys: BTreeMap<Bytes, Staged>,
    cleared: BTreeSet<Cleared>,
}

impl Staging {
    pub fn add(&mut self, host: &impl Host, change: Change, at: Moment) -> Result<(), Fault> {
        match Effect::try_from(change.kind)? {
            Effect::Clear => {
                assert!(change.first <= change.second);
                self.cleared.insert(Cleared {
                    at,
                    begin: change.first,
                    end: change.second,
                });
            }
            Effect::Set => {
                let staged = self.keys.entry(change.first.clone()).or_default();
                staged.buffer(host, at, &change.first, Buffered::Set(change.second));
            }
            Effect::Modify(_) => {
                let staged = self.keys.entry(change.first.clone()).or_default();
                staged.postpone(host, at, change);
            }
        }
        Ok(())
    }

    pub fn keys(&self) -> usize {
        self.keys.len()
    }

    pub fn clears(&self) -> usize {
        self.cleared.len()
    }

    pub fn staged(&self) -> usize {
        self.keys.len()
    }

    pub fn clear_batches(&self, limit: f64) -> Vec<Vec<KeyRange>> {
        let mut bytes = 0.0;
        self.cleared
            .iter()
            .filter_map(|cleared| KeyRange::new(cleared.begin.clone(), cleared.end.clone()).ok())
            .fold(vec![Vec::new()], |mut batches, range| {
                bytes += (range.begin().len() + range.end().len()) as f64;
                batches.last_mut().expect("one batch is open").push(range);
                if bytes >= limit {
                    bytes = 0.0;
                    batches.push(Vec::new());
                }
                batches
            })
            .into_iter()
            .filter(|batch| !batch.is_empty())
            .collect()
    }

    pub fn spread_clears(&mut self, host: &impl Host) {
        let keys = &mut self.keys;
        self.cleared
            .iter()
            .filter(|cleared| cleared.begin < cleared.end)
            .for_each(|cleared| {
                let bound = keys.range(cleared.end.clone()..).next();
                let bound = bound.map(|(key, _)| key.clone()).unwrap_or_default();
                keys.range_mut(cleared.begin.clone()..cleared.end.clone())
                    .for_each(|(key, staged)| {
                        if *key >= cleared.end {
                            host.report(cleared.overrun(key, &bound));
                        }
                        staged.buffer(host, cleared.at, key, Buffered::Cleared(key.clone()));
                    });
            });
    }

    pub fn missing(&self) -> Vec<Bytes> {
        self.keys
            .iter()
            .filter(|(_, staged)| staged.buffered == Buffered::Unknown)
            .map(|(key, _)| key.clone())
            .collect()
    }

    pub fn fetched(&mut self, observer: &Observer<impl Host>, key: &Bytes, value: Option<Bytes>) {
        let staged = self.keys.get_mut(key).expect("the key is staged");
        let occasion = match value {
            None => {
                staged.report_missing(observer, key);
                Occasion::MissingBase
            }
            Some(value) => {
                staged.buffer(observer.host, FETCHED, key, Buffered::Set(value));
                Occasion::FetchedBase
            }
        };
        staged.settle(observer, occasion, key);
    }

    pub fn settle_known(&mut self, observer: &Observer<impl Host>) {
        self.keys
            .iter_mut()
            .filter(|(_, staged)| staged.buffered != Buffered::Unknown)
            .for_each(|(key, staged)| staged.settle(observer, Occasion::KnownBase, key));
    }

    pub fn unsettled(&self) -> Option<Event> {
        self.keys
            .iter()
            .find_map(|(key, staged)| staged.unsettled(key))
    }

    pub fn plan(&mut self, limit: f64) -> WritePlan {
        let mut plan = WritePlan::default();
        let mut open = WriteBatch {
            begin: Bytes::new(),
            writes: Vec::new(),
        };
        let mut bytes = 0.0;
        let mut writes = std::mem::take(&mut self.keys)
            .into_iter()
            .map(|(key, staged)| Write {
                key,
                at: staged.at,
                update: match staged.buffered {
                    Buffered::Set(value) => Update::Set(value),
                    Buffered::Cleared(value) => Update::Clear(value),
                    Buffered::Unknown => unreachable!("every staged key is settled"),
                },
            })
            .peekable();
        if let Some(first) = writes.peek() {
            open.begin = first.key.clone();
        }
        writes.for_each(|write| {
            bytes += write.bytes() as f64;
            if bytes > limit {
                let next = WriteBatch {
                    begin: write.key.clone(),
                    writes: Vec::new(),
                };
                plan.batches.push(std::mem::replace(&mut open, next));
                plan.bytes += bytes;
                bytes = 0.0;
            }
            open.writes.push(write);
        });
        if !open.writes.is_empty() {
            plan.batches.push(open);
            plan.bytes += bytes;
        }
        plan
    }
}
