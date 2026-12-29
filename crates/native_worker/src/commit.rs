use std::cell::RefCell;

use bytes::{Bytes, BytesMut};
use crustacean_commit_proxy::{
    access::{RawAccess, Refusal, Split},
    batch::{
        Domain,
        effects::{Awareness, Reach},
        queueing::Lead,
    },
    change::Change,
    stamp::fill,
    system::{CHANGE_FEEDS, DATABASE_LOCKED, SYSTEM, SYSTEM_BEGIN},
    tenants::Tenants,
};
use crustacean_core::{
    error::ErrorCode,
    key::KeyRange,
    version::{Version, Versionstamp},
};
use crustacean_native_network::service::Caller;
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::{NO_TENANT, SpanContext},
        proxy::{CommitCostEstimate, CommitId, CommitTransaction, MutationRecord},
    },
    uid::Uid,
};

use crate::{
    commit_call::{CommitCall, change_of, range_bytes, text_bytes},
    proxy_data::unpacked,
};

const RANGE_BYTES: usize = 24;
const MUTATION_BYTES: usize = 44;
const SET: u8 = 0;
const CLEAR: u8 = 1;
const NOTHING: u8 = 5;
const STAMP_KEY: u8 = 14;
const STAMP_VALUE: u8 = 15;
const UNSEEN_BEGIN: &[u8] = b"\xff\x02";
const UNSEEN_END: &[u8] = b"\xff\x03";

pub fn is_metadata(mutation: &MutationRecord) -> bool {
    let (first, second) = (mutation.first.as_ref(), mutation.second.as_ref());
    match mutation.kind {
        SET => {
            let is_seen = first.starts_with(SYSTEM_BEGIN) && !first.starts_with(UNSEEN_BEGIN);
            is_seen || first.starts_with(CHANGE_FEEDS)
        }
        CLEAR => {
            let is_unseen = first >= UNSEEN_BEGIN && second <= UNSEEN_END;
            second.len() > 1 && second[0] == SYSTEM && !is_unseen
        }
        _ => false,
    }
}

fn reaches_system(mutation: &MutationRecord) -> bool {
    let reached = match mutation.kind {
        CLEAR => &mutation.second,
        _ => &mutation.first,
    };
    reached.as_ref() >= UNSEEN_END
}

pub fn expected_bytes(mutations: &[MutationRecord]) -> usize {
    let texts: usize = mutations.iter().map(text_bytes).sum();
    MUTATION_BYTES * mutations.len() + texts
}

fn expected_range_bytes(ranges: &[KeyRange]) -> usize {
    let texts: usize = ranges.iter().map(range_bytes).sum();
    RANGE_BYTES * ranges.len() + texts
}

fn stamped(text: &Bytes, stamp: Versionstamp) -> Bytes {
    let mut stamped = BytesMut::from(text.as_ref());
    let length = fill(&mut stamped, stamp);
    stamped.truncate(length);
    stamped.freeze()
}

pub struct Commit {
    pub transaction: RefCell<CommitTransaction>,
    pub estimate: RefCell<Option<CommitCostEstimate>>,
    pub tags: Vec<Bytes>,
    pub span: SpanContext,
    pub tenant: Option<Domain>,
    pub awareness: Awareness,
    pub identity: Bytes,
    pub debug_id: Option<Uid>,
    pub asked_at: f64,
    caller: RefCell<Option<Caller<CommitId>>>,
}

impl From<CommitCall> for Commit {
    fn from(call: CommitCall) -> Self {
        let awareness = match call.is_lock_aware() {
            true => Awareness::Aware,
            false => Awareness::Unaware,
        };
        let request = call.request;
        Self {
            awareness,
            tags: request.tags.as_ref().map(unpacked).unwrap_or_default(),
            transaction: RefCell::new(request.transaction),
            estimate: RefCell::new(request.cost),
            span: request.span,
            tenant: Some(request.tenant.id)
                .filter(|id| *id != NO_TENANT)
                .map(Domain),
            identity: request.idempotency_id,
            debug_id: request.debug_id,
            asked_at: call.asked_at,
            caller: RefCell::new(Some(call.caller)),
        }
    }
}

impl Commit {
    pub fn answer(&self, answer: Result<CommitId, ErrorCode>) {
        let caller = self.caller.take();
        caller.into_iter().for_each(|caller| {
            caller.answer(answer.clone());
        });
    }

    pub fn is_answered(&self) -> bool {
        self.caller.borrow().is_none()
    }

    pub fn operations(&self) -> usize {
        self.transaction.borrow().mutations.len()
    }

    pub fn mutation_bytes(&self) -> usize {
        expected_bytes(&self.transaction.borrow().mutations)
    }

    pub fn claimed_ranges(&self) -> usize {
        let transaction = self.transaction.borrow();
        transaction.read_conflicts.len() + transaction.write_conflicts.len()
    }

    pub fn expected_bytes(&self) -> usize {
        let transaction = self.transaction.borrow();
        expected_range_bytes(&transaction.read_conflicts)
            + expected_range_bytes(&transaction.write_conflicts)
            + expected_bytes(&transaction.mutations)
    }

    pub fn lead(&self) -> Lead {
        let transaction = self.transaction.borrow();
        match (transaction.mutations.first(), self.tenant) {
            (None, _) => Lead::Nothing,
            (Some(_), Some(_)) => Lead::Tenant,
            (Some(first), None) if first.first.starts_with(SYSTEM_BEGIN) => Lead::SystemKey,
            (Some(_), None) if transaction.read_conflicts.is_empty() => Lead::Blind,
            (Some(_), None) => Lead::Checked,
        }
    }

    pub fn reach(&self) -> Reach {
        let transaction = self.transaction.borrow();
        match transaction.mutations.iter().any(reaches_system) {
            true => Reach::System,
            false => Reach::Data,
        }
    }

    pub fn changes_metadata(&self) -> bool {
        self.transaction.borrow().mutations.iter().any(is_metadata)
    }

    pub fn stamp(&self, version: Version, batch: u16) {
        let stamp = Versionstamp { version, batch };
        let transaction = &mut *self.transaction.borrow_mut();
        let written = &mut transaction.write_conflicts;
        transaction.mutations.iter_mut().for_each(|mutation| {
            match mutation.kind {
                STAMP_KEY => {
                    let key = stamped(&mutation.first, stamp);
                    written.push(KeyRange::single(key.clone()));
                    *mutation = MutationRecord::set(key, mutation.second.clone());
                }
                STAMP_VALUE => {
                    let value = stamped(&mutation.second, stamp);
                    *mutation = MutationRecord::set(mutation.first.clone(), value);
                }
                _ => {}
            };
        });
    }

    pub fn respect_the_lock(&self) {
        let lock = KeyRange::single(Bytes::from_static(DATABASE_LOCKED));
        self.transaction.borrow_mut().read_conflicts.push(lock);
    }

    pub fn split_raw_access(&self, tenants: &Tenants) -> Result<Vec<i64>, Refusal> {
        let mut transaction = self.transaction.borrow_mut();
        let changes = transaction.mutations.iter().map(change_of);
        let access = RawAccess::check(tenants, changes)?;
        transaction.mutations = split(&transaction.mutations, &access.splits);
        Ok(access.tenants)
    }

    pub fn owners(&self) -> Vec<i64> {
        let transaction = self.transaction.borrow();
        let written = transaction.mutations.iter().filter(|mutation| {
            let is_system = mutation.first.starts_with(SYSTEM_BEGIN);
            !is_system && !is_metadata(mutation) && mutation.kind != CLEAR
        });
        written
            .map(|mutation| change_of(mutation).owner().unwrap_or(NO_TENANT))
            .collect()
    }

    pub fn reports_conflicts(&self) -> bool {
        self.transaction.borrow().report_conflicting_keys == Flag::On
    }
}

fn nothing(mutation: &MutationRecord) -> MutationRecord {
    MutationRecord {
        kind: NOTHING,
        ..mutation.clone()
    }
}

fn split(mutations: &[MutationRecord], splits: &[Split]) -> Vec<MutationRecord> {
    let mut splits = splits.iter().peekable();
    let parts = mutations.iter().enumerate().flat_map(|(index, mutation)| {
        match splits.next_if(|split| split.position == index) {
            None => vec![mutation.clone()],
            Some(Split { clears, .. }) if clears.is_empty() => vec![nothing(mutation)],
            Some(Split { clears, .. }) => clears.iter().map(cleared).collect(),
        }
    });
    parts.collect()
}

fn cleared(range: &KeyRange) -> MutationRecord {
    MutationRecord::clear(range).expanded()
}

pub fn is_nothing(mutation: &MutationRecord) -> bool {
    mutation.kind == NOTHING
}

pub fn is_clear(mutation: &MutationRecord) -> bool {
    matches!(
        change_of(mutation),
        Change::Clear(_) | Change::InvertedClear { .. }
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn clear(begin: &'static str, end: &'static str) -> MutationRecord {
        MutationRecord {
            kind: CLEAR,
            first: begin.into(),
            second: end.into(),
        }
    }

    fn set(key: &'static [u8]) -> MutationRecord {
        MutationRecord::set(Bytes::from_static(key), Bytes::new())
    }

    #[test]
    fn metadata_is_everything_seen_by_the_proxies() {
        assert!(is_metadata(&set(b"\xff/conf/logs")));
        assert!(is_metadata(&set(b"\xff\x02/feed/a")));
        assert!(!is_metadata(&set(b"\xff\x02/idmp/a")));
        assert!(!is_metadata(&set(b"apple")));
        let system = |first, second: &'static [u8]| MutationRecord {
            kind: CLEAR,
            first: Bytes::from_static(first),
            second: Bytes::from_static(second),
        };
        assert!(is_metadata(&system(b"\xff/a", b"\xff/b")));
        assert!(!is_metadata(&system(b"\xff\x02/a", b"\xff\x02/b")));
        assert!(!is_metadata(&system(b"a", b"\xff")));
    }

    #[test]
    fn a_clear_is_replaced_by_its_parts() {
        let mutations = [set(b"a"), clear("b", "e"), clear("f", "g"), set(b"h")];
        let part = |begin: &'static str, end: &'static str| {
            KeyRange::new(begin.into(), end.into()).unwrap()
        };
        let splits = [
            Split {
                position: 1,
                clears: vec![part("b", "c"), part("d", "e")],
            },
            Split {
                position: 2,
                clears: Vec::new(),
            },
        ];
        let expected = [
            set(b"a"),
            clear("b", "c"),
            clear("d", "e"),
            nothing(&clear("f", "g")),
            set(b"h"),
        ];
        let kinds = |mutations: &[MutationRecord]| -> Vec<(u8, Bytes)> {
            let mutations = mutations.iter();
            mutations
                .map(|mutation| (mutation.kind, mutation.first.clone()))
                .collect()
        };
        assert_eq!(kinds(&split(&mutations, &splits)), kinds(&expected));
    }

    #[test]
    fn a_stamp_replaces_its_placeholder() {
        let stamp = Versionstamp {
            version: Version(0x0102),
            batch: 3,
        };
        let text = [&b"k"[..], &[0; 10], &1_u32.to_le_bytes()].concat();
        let expected = b"k\0\0\0\0\0\0\x01\x02\0\x03";
        assert_eq!(stamped(&text.into(), stamp), expected[..]);
    }
}
