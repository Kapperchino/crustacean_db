use std::{
    cell::{Cell, RefCell},
    ffi::CStr,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::change::{Change, Kind};
use crustacean_core::{error::ErrorCode, key::KeyRange, tuple::printable, version::Version};
use crustacean_native_client::profiling::Report;
use crustacean_runtime::{
    event::{Event, Length},
    host::Host,
};
use crustacean_wire::{
    domain::Flag,
    greeting::ProtocolVersion,
    interface::proxy::{CommitTransaction, MutationRecord},
};

use crate::{database::NativeDatabase, versions::Urgency};

const USUAL_LENGTH: i32 = 0;
const MUTATION_BYTES: usize = 44;

pub type Outbox = Rc<RefCell<Vec<Report>>>;

#[derive(Clone, Copy)]
pub enum Happening<'a> {
    Version {
        latency: f64,
        urgency: Urgency,
        version: Version,
    },
    Value {
        latency: f64,
        bytes: usize,
        key: &'a Bytes,
    },
    ValueFailed {
        code: ErrorCode,
        key: &'a Bytes,
    },
    Range {
        latency: f64,
        bytes: usize,
        begin: &'a Bytes,
        end: &'a Bytes,
    },
    RangeFailed {
        code: ErrorCode,
        begin: &'a Bytes,
        end: &'a Bytes,
    },
    Commit {
        latency: f64,
        version: Version,
        transaction: &'a CommitTransaction,
    },
    CommitFailed {
        code: ErrorCode,
        transaction: &'a CommitTransaction,
    },
}

struct Strokes {
    read: &'static CStr,
    write: &'static CStr,
    mutation: &'static CStr,
}

const COMMITTED: Strokes = Strokes {
    read: c"TransactionTrace_Commit_ReadConflictRange",
    write: c"TransactionTrace_Commit_WriteConflictRange",
    mutation: c"TransactionTrace_Commit_Mutation",
};
const FAILED: Strokes = Strokes {
    read: c"TransactionTrace_CommitError_ReadConflictRange",
    write: c"TransactionTrace_CommitError_WriteConflictRange",
    mutation: c"TransactionTrace_CommitError_Mutation",
};

#[derive(Default)]
struct Scroll(Vec<u8>);

impl Scroll {
    fn flag(&mut self, flag: Flag) {
        self.0.push(u8::from(flag == Flag::On));
    }

    fn whole(&mut self, number: i32) {
        self.0.extend(number.to_le_bytes());
    }

    fn long(&mut self, number: i64) {
        self.0.extend(number.to_le_bytes());
    }

    fn real(&mut self, number: f64) {
        self.0.extend(number.to_le_bytes());
    }

    fn text(&mut self, text: &[u8]) {
        self.whole(text.len() as i32);
        self.0.extend(text);
    }

    fn perhaps<T>(&mut self, value: Option<T>, write: impl FnOnce(&mut Self, T)) {
        self.flag(Flag::from(value.is_some()));
        if let Some(value) = value {
            write(self, value);
        }
    }

    fn range(&mut self, range: &KeyRange) {
        let (begin, end) = (range.begin(), range.end());
        match end.strip_suffix(b"\0") == Some(&begin[..]) {
            true => self.pair(end, b""),
            false => self.pair(begin, end),
        }
    }

    fn pair(&mut self, first: &[u8], second: &[u8]) {
        self.text(first);
        self.text(second);
    }

    fn mutation(&mut self, mutation: &MutationRecord) {
        self.0.push(mutation.kind);
        self.pair(&mutation.first, &mutation.second);
    }

    fn transaction(&mut self, transaction: &CommitTransaction) {
        [&transaction.read_conflicts, &transaction.write_conflicts]
            .into_iter()
            .for_each(|ranges| {
                self.whole(ranges.len() as i32);
                ranges.iter().for_each(|range| self.range(range));
            });
        self.whole(transaction.mutations.len() as i32);
        let mutations = transaction.mutations.iter();
        mutations.for_each(|mutation| self.mutation(mutation));
        self.long(transaction.read_snapshot.0);
        self.flag(transaction.report_conflicting_keys);
        self.flag(transaction.lock_aware);
        self.perhaps(transaction.span.as_ref(), |scroll, span| {
            scroll.0.extend(span.trace.to_bytes());
            scroll.0.extend(span.span.to_le_bytes());
            scroll.0.push(span.flags);
        });
    }
}

pub fn change_of(mutation: &MutationRecord) -> Change {
    let (kind, second) = (Kind(mutation.kind), mutation.second.clone());
    let shortened = match (kind, second.is_empty()) {
        (Kind::CLEAR_RANGE, true) => mutation.first.strip_suffix(b"\0"),
        _ => None,
    };
    match shortened {
        Some(key) => Change {
            kind,
            first: mutation.first.slice_ref(key),
            second: mutation.first.clone(),
        },
        None => Change {
            kind,
            first: mutation.first.clone(),
            second,
        },
    }
}

fn bytes_of(transaction: &CommitTransaction) -> usize {
    let changes = transaction.mutations.iter().map(change_of);
    let bytes = changes.map(|it| MUTATION_BYTES + it.first.len() + it.second.len());
    bytes.sum()
}

fn rank(urgency: Urgency) -> i32 {
    match urgency {
        Urgency::Default => 0,
        Urgency::Batch => 1,
        Urgency::Immediate => 2,
    }
}

impl Happening<'_> {
    fn kind(&self) -> i32 {
        match self {
            Self::Version { .. } => 0,
            Self::Value { .. } => 1,
            Self::Range { .. } => 2,
            Self::Commit { .. } => 3,
            Self::ValueFailed { .. } => 4,
            Self::RangeFailed { .. } => 5,
            Self::CommitFailed { .. } => 6,
        }
    }

    fn write(&self, scroll: &mut Scroll) {
        match self {
            Self::Version {
                latency,
                urgency,
                version,
            } => {
                scroll.real(*latency);
                scroll.whole(rank(*urgency));
                scroll.long(version.0);
            }
            Self::Value {
                latency,
                bytes,
                key,
            } => {
                scroll.real(*latency);
                scroll.whole(*bytes as i32);
                scroll.text(key);
            }
            Self::ValueFailed { code, key } => {
                scroll.whole(code.0);
                scroll.text(key);
            }
            Self::Range {
                latency,
                bytes,
                begin,
                end,
            } => {
                scroll.real(*latency);
                scroll.whole(*bytes as i32);
                scroll.pair(begin, end);
            }
            Self::RangeFailed { code, begin, end } => {
                scroll.whole(code.0);
                scroll.pair(begin, end);
            }
            Self::Commit {
                latency,
                version,
                transaction,
            } => {
                scroll.real(*latency);
                scroll.whole(transaction.mutations.len() as i32);
                scroll.whole(bytes_of(transaction) as i32);
                scroll.long(version.0);
                scroll.transaction(transaction);
            }
            Self::CommitFailed { code, transaction } => {
                scroll.whole(code.0);
                scroll.transaction(transaction);
            }
        }
    }

    fn events(&self, title: &Title) -> Vec<Event> {
        let failed = |event: Event, code: &ErrorCode| event.detail(c"ErrCode", i64::from(code.0));
        match self {
            Self::Version {
                latency,
                urgency,
                version,
            } => {
                let event = title.short(c"TransactionTrace_GetVersion");
                vec![
                    event
                        .detail(c"Latency", *latency)
                        .detail(c"PriorityType", i64::from(rank(*urgency)))
                        .detail(c"ReadVersion", version.0),
                ]
            }
            Self::Value {
                latency,
                bytes,
                key,
            } => {
                let event = title.long(c"TransactionTrace_Get");
                vec![
                    event
                        .detail(c"Latency", *latency)
                        .detail(c"ValueSizeBytes", *bytes)
                        .detail(c"Key", *key),
                ]
            }
            Self::ValueFailed { code, key } => {
                let event = failed(title.long(c"TransactionTrace_GetError"), code);
                vec![event.detail(c"Key", *key)]
            }
            Self::Range {
                latency,
                bytes,
                begin,
                end,
            } => {
                let event = title.long(c"TransactionTrace_GetRange");
                vec![
                    event
                        .detail(c"Latency", *latency)
                        .detail(c"RangeSizeBytes", *bytes)
                        .detail(c"StartKey", *begin)
                        .detail(c"EndKey", *end),
                ]
            }
            Self::RangeFailed { code, begin, end } => {
                let event = failed(title.long(c"TransactionTrace_GetRangeError"), code);
                vec![event.detail(c"StartKey", *begin).detail(c"EndKey", *end)]
            }
            Self::Commit {
                latency,
                version,
                transaction,
            } => {
                let event = title.short(c"TransactionTrace_Commit");
                let event = event
                    .detail(c"CommitVersion", version.0)
                    .detail(c"Latency", *latency)
                    .detail(c"NumMutations", transaction.mutations.len())
                    .detail(c"CommitSizeBytes", bytes_of(transaction));
                let strokes = title.strokes(&COMMITTED, transaction);
                strokes.into_iter().chain([event]).collect()
            }
            Self::CommitFailed { code, transaction } => {
                let event = failed(title.short(c"TransactionTrace_CommitError"), code);
                let strokes = title.strokes(&FAILED, transaction);
                strokes.into_iter().chain([event]).collect()
            }
        }
    }
}

struct Title {
    name: String,
    longest_field: i32,
}

impl Title {
    fn short(&self, kind: &'static CStr) -> Event {
        let event = Event::info(kind).unnamed();
        event.detail(c"TransactionID", self.name.clone())
    }

    fn long(&self, kind: &'static CStr) -> Event {
        let length = Length::AnyWithDetailsUpTo(self.longest_field);
        self.short(kind).limited_to(length)
    }

    fn strokes(&self, kinds: &Strokes, transaction: &CommitTransaction) -> Vec<Event> {
        let range = |kind: &'static CStr| {
            move |range: &KeyRange| {
                let event = self.long(kind).detail(c"Begin", range.begin());
                event.detail(c"End", range.end())
            }
        };
        let reads = transaction.read_conflicts.iter().map(range(kinds.read));
        let writes = transaction.write_conflicts.iter().map(range(kinds.write));
        let changes = transaction.mutations.iter().map(change_of);
        let mutations =
            changes.map(|change| self.long(kinds.mutation).detail(c"Mutation", &change));
        reads.chain(writes).chain(mutations).collect()
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Tracing {
    Off,
    On,
}

struct Sample {
    scroll: RefCell<Scroll>,
    outbox: Outbox,
}

pub struct Chronicle {
    tenant: Option<Bytes>,
    name: RefCell<Option<Bytes>>,
    tracing: Cell<Tracing>,
    longest_field: Cell<i32>,
    sample: Option<Sample>,
}

impl Drop for Chronicle {
    fn drop(&mut self) {
        if let Some(Sample { scroll, outbox }) = self.sample.take() {
            let Scroll(body) = scroll.into_inner();
            if !body.is_empty() {
                let name = self.name.take().unwrap_or_default();
                let version = ProtocolVersion::PLAIN.0.to_le_bytes();
                outbox.borrow_mut().push(Report {
                    name: printable(&name).into(),
                    body: [&version[..], &body].concat().into(),
                });
            }
        }
    }
}

impl Chronicle {
    pub fn new(tenant: Option<Bytes>, outbox: Option<Outbox>) -> Self {
        Self {
            tenant,
            name: RefCell::default(),
            tracing: Cell::new(Tracing::Off),
            longest_field: Cell::new(USUAL_LENGTH),
            sample: outbox.map(|outbox| Sample {
                scroll: RefCell::default(),
                outbox,
            }),
        }
    }

    pub fn is_open(&self) -> bool {
        self.sample.is_some() || self.name().is_some()
    }

    pub fn name(&self) -> Option<Bytes> {
        self.name.borrow().clone()
    }

    pub fn rename(&self, name: Bytes) {
        self.name.replace(Some(name));
    }

    pub fn limit_fields(&self, longest: i32) {
        self.longest_field.set(longest);
    }

    pub fn trace(&self) {
        self.tracing.set(Tracing::On);
    }

    pub fn record(&self, database: &NativeDatabase, began: f64, happening: Happening<'_>) {
        if let (Tracing::On, Some(name)) = (self.tracing.get(), &self.name()) {
            let title = Title {
                name: printable(name),
                longest_field: self.longest_field.get(),
            };
            happening.events(&title).into_iter().for_each(|event| {
                let event = event.detail(c"Tenant", self.tenant.as_ref());
                database.host().report(event);
            });
        }
        if let Some(Sample { scroll, .. }) = &self.sample {
            let mut scroll = scroll.borrow_mut();
            scroll.whole(happening.kind());
            scroll.real(began);
            scroll.text(&database.datacenter().unwrap_or_default());
            scroll.perhaps(self.tenant.as_ref(), |scroll, tenant| scroll.text(tenant));
            happening.write(&mut scroll);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn transaction() -> CommitTransaction {
        let range = |begin: &str, end: &str| {
            let end = Bytes::copy_from_slice(end.as_bytes());
            KeyRange::new(Bytes::copy_from_slice(begin.as_bytes()), end).unwrap()
        };
        CommitTransaction {
            read_conflicts: vec![range("a", "a\0")],
            write_conflicts: vec![range("a", "c")],
            mutations: vec![MutationRecord::set("a".into(), "one".into())],
            read_snapshot: Version(7),
            report_conflicting_keys: Flag::Off,
            lock_aware: Flag::Off,
            span: None,
            tenants: None,
        }
    }

    #[test]
    fn a_commit_is_written_as_the_analyzer_reads_it() {
        let mut scroll = Scroll::default();
        scroll.transaction(&transaction());
        let expected: Vec<u8> = [
            &[1, 0, 0, 0, 2, 0, 0, 0, b'a', 0, 0, 0, 0, 0][..],
            &[1, 0, 0, 0, 1, 0, 0, 0, b'a', 1, 0, 0, 0, b'c'],
            &[1, 0, 0, 0, 0, 1, 0, 0, 0, b'a', 3, 0, 0, 0],
            b"one",
            &7_i64.to_le_bytes(),
            &[0, 0, 0],
        ]
        .concat();
        assert_eq!(scroll.0, expected);
    }

    #[test]
    fn a_cleared_key_is_shown_as_a_range() {
        let cleared = MutationRecord {
            kind: Kind::CLEAR_RANGE.0,
            first: "gone\0".into(),
            second: Bytes::new(),
        };
        let shown = change_of(&cleared).to_string();
        assert_eq!(shown, "code: ClearRange param1: gone param2: gone\\x00");
    }

    #[test]
    fn a_traced_commit_names_its_ranges_and_mutations_first() {
        let transaction = transaction();
        let commit = Happening::Commit {
            latency: 0.5,
            version: Version(9),
            transaction: &transaction,
        };
        let title = Title {
            name: "mine".to_owned(),
            longest_field: USUAL_LENGTH,
        };
        let kinds: Vec<&CStr> = commit
            .events(&title)
            .iter()
            .map(|event| event.kind)
            .collect();
        let expected = [
            COMMITTED.read,
            COMMITTED.write,
            COMMITTED.mutation,
            c"TransactionTrace_Commit",
        ];
        assert_eq!(kinds, expected);
    }

    #[test]
    fn a_sampled_transaction_is_reported_when_it_ends() {
        let outbox = Outbox::default();
        let chronicle = Chronicle::new(None, Some(outbox.clone()));
        assert!(chronicle.is_open() && chronicle.name().is_none());
        drop(chronicle);
        assert!(outbox.borrow().is_empty());
        let chronicle = Chronicle::new(None, Some(outbox.clone()));
        chronicle.rename("web".into());
        let sample = chronicle.sample.as_ref().unwrap();
        sample.scroll.borrow_mut().whole(4);
        drop(chronicle);
        let reports = outbox.take();
        assert_eq!(&reports[0].name[..], b"web");
        assert_eq!(reports[0].body[8..], [4, 0, 0, 0]);
    }
}
