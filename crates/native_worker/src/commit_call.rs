use bytes::Bytes;
use crustacean_commit_proxy::{
    admission::{CommitQuery, Occupant, Standing},
    batcher::Position,
    change::Change,
    queries::Question,
    scope::{Breach, Scope},
    system::is_system,
};
use crustacean_core::{interval::Interval, key::KeyRange};
use crustacean_native_network::service::{Asked, Caller};
use crustacean_runtime::{fault::Fault, host::Host};
use crustacean_wire::interface::{
    common::NO_TENANT,
    proxy::{CommitId, CommitTransactionRequest, MutationRecord},
};

const REQUEST_BYTES: usize = 448;
const MUTATION_OVERHEAD: usize = 23;
const LOCK_AWARE: u32 = 1;
const FIRST_IN_BATCH: u32 = 2;
const BYPASSES_QUOTA: u32 = 4;
const SET: u8 = 0;
const CLEAR: u8 = 1;
const STAMP_KEY: u8 = 14;

pub fn change_of(mutation: &MutationRecord) -> Change<'_> {
    let (key, operand) = (mutation.first.as_ref(), mutation.second.as_ref());
    match mutation.kind {
        SET => Change::Set {
            key,
            value: operand,
        },
        CLEAR => Change::clear(key, operand),
        STAMP_KEY => Change::StampKey {
            key,
            value: operand,
        },
        2 | 6..=9 | 12..=20 => Change::Update { key, operand },
        _ => Change::Other { key },
    }
}

pub fn concerns_state(change: Change) -> bool {
    match change {
        Change::Set { key, .. } => is_system(key),
        Change::Clear(interval) => is_system(interval.end()),
        Change::InvertedClear { end, .. } => is_system(end),
        Change::Update { .. } | Change::StampKey { .. } | Change::Other { .. } => false,
    }
}

pub fn text_bytes(mutation: &MutationRecord) -> usize {
    mutation.first.len() + mutation.second.len()
}

pub fn range_bytes(range: &KeyRange) -> usize {
    range.begin().len() + range.end().len()
}

pub struct CommitCall {
    pub request: CommitTransactionRequest,
    pub caller: Caller<CommitId>,
    pub asked_at: f64,
    prefix: [u8; 8],
}

impl CommitCall {
    pub fn new(host: &impl Host, asked: Asked<CommitTransactionRequest>) -> Self {
        let Asked {
            mut request,
            caller,
        } = asked;
        let mutations = request.transaction.mutations.iter();
        request.transaction.mutations = mutations.map(MutationRecord::expanded).collect();
        Self {
            prefix: request.tenant.id.to_be_bytes(),
            asked_at: host.timer(),
            request,
            caller,
        }
    }

    pub fn is_lock_aware(&self) -> bool {
        self.request.flags & LOCK_AWARE != 0
    }
}

impl Question for CommitCall {
    fn refuse(self, fault: Fault) {
        self.caller.answer(Err(fault.code));
    }
}

impl CommitQuery for CommitCall {
    fn bytes(&self) -> i64 {
        let transaction = &self.request.transaction;
        let mutations = transaction.mutations.iter();
        let ranges = [&transaction.read_conflicts, &transaction.write_conflicts];
        let written: usize = mutations
            .map(|mutation| text_bytes(mutation) + MUTATION_OVERHEAD)
            .sum();
        let claimed: usize = ranges.into_iter().flatten().map(range_bytes).sum();
        (REQUEST_BYTES + written + claimed) as i64
    }

    fn position(&self) -> Position {
        match self.request.flags & FIRST_IN_BATCH {
            0 => Position::Anywhere,
            _ => Position::First,
        }
    }

    fn standing(&self) -> Standing {
        match self.request.flags & BYPASSES_QUOTA {
            0 => Standing::Bound,
            _ => Standing::Exempt,
        }
    }

    fn client(&self) -> Bytes {
        let place = self.caller.place();
        let client = place.map(|place| place.contact.primary.to_string());
        client.unwrap_or_default().into()
    }

    fn occupant(&self) -> Option<Occupant<'_>> {
        let tenant = self.request.tenant.id;
        (tenant != NO_TENANT).then_some(Occupant {
            tenant,
            prefix: &self.prefix,
        })
    }

    fn breach(&self, scope: Scope<'_>) -> Option<Breach<'_>> {
        let transaction = &self.request.transaction;
        scope.breach(
            transaction.mutations.iter().map(change_of),
            transaction.read_conflicts.iter().map(Interval::from),
            transaction.write_conflicts.iter().map(Interval::from),
        )
    }
}
