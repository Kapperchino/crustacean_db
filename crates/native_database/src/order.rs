use bytes::Bytes;
use crustacean_core::{interval::Interval, key::KeyRange, version::Version};
use crustacean_native_client::{
    admission::Limits,
    commit::first_overlap,
    departure::{Access, Counted, Departure, Load},
};
use crustacean_read_your_writes::{change::Change, ledger::Step};
use crustacean_runtime::fault::Fault;
use crustacean_wire::{
    domain::Flag,
    interface::proxy::{CommitTransaction, MutationRecord},
    uid::Uid,
};

use crate::{knobs::LIMITS, options::Conflicts};

const SELF_CONFLICT: &[u8] = b"\xff/SC/";
pub const MUTATION_SIZE: usize = 40;
pub const RANGE_SIZE: usize = 24;

#[derive(Clone, Debug, Default)]
pub struct Order {
    pub reads: Vec<KeyRange>,
    pub writes: Vec<KeyRange>,
    pub mutations: Vec<MutationRecord>,
}

fn record(key: Bytes, change: &Change) -> Result<MutationRecord, Fault> {
    match change.clone() {
        Change::Set(None) => Ok(MutationRecord::clear(&KeyRange::single(key))),
        Change::Set(Some(value)) => Ok(MutationRecord::set(key, value)),
        Change::StampedKey(value) => Ok(MutationRecord::stamped_key(key, value)),
        Change::StampedValue(value) => Ok(MutationRecord::stamped_value(key, value)),
        Change::Atomic { op, operand } => MutationRecord::atomic(op, key, operand)
            .ok_or_else(|| Fault::violated("every atomic operation has a code")),
    }
}

fn shortened(range: &KeyRange) -> Option<KeyRange> {
    let limits: Limits = LIMITS;
    let (begin, end) = limits.shortened(range.begin(), range.end())?;
    let clip = |key: &Bytes, clipped: &[u8]| key.slice(..clipped.len());
    KeyRange::new(clip(range.begin(), begin), clip(range.end(), end)).ok()
}

impl Order {
    pub fn overlap(&self) -> Option<Bytes> {
        let sorted = |ranges: &'_ [KeyRange]| {
            let mut ranges = ranges.to_vec();
            ranges.sort_by(|left, right| left.begin().cmp(right.begin()));
            ranges
        };
        let (writes, reads) = (sorted(&self.writes), sorted(&self.reads));
        let writes: Vec<Interval> = writes.iter().map(Interval::from).collect();
        let reads: Vec<Interval> = reads.iter().map(Interval::from).collect();
        first_overlap(&writes, &reads).map(Bytes::copy_from_slice)
    }

    pub fn conflicting_with_itself(mut self) -> Self {
        if self.overlap().is_none() {
            let unique = Uid::random().to_bytes();
            let key = Bytes::from([SELF_CONFLICT, &unique].concat());
            let range = KeyRange::single(key);
            self.reads.push(range.clone());
            self.writes.push(range);
        }
        self
    }

    pub fn change(&mut self, key: Bytes, change: &Change) -> Result<(), Fault> {
        self.mutations.push(record(key, change)?);
        Ok(())
    }

    pub fn clear(&mut self, range: &KeyRange) {
        let cleared = shortened(range);
        self.mutations
            .extend(cleared.as_ref().map(MutationRecord::clear));
    }

    pub fn claim(&mut self, range: &KeyRange) {
        self.writes.extend(shortened(range));
    }

    pub fn depend(&mut self, range: &KeyRange) {
        self.reads.extend(shortened(range));
    }

    pub fn replay(&mut self, steps: &[Step]) -> Result<(), Fault> {
        steps.iter().try_for_each(|step| match step {
            Step::Clear(range) => {
                self.clear(range);
                Ok(())
            }
            Step::Claim(range) => {
                self.claim(range);
                Ok(())
            }
            Step::Apply { key, change } => self.change(key.clone(), change),
        })
    }

    fn mutation_bytes(&self) -> usize {
        let mutations = self.mutations.iter();
        mutations
            .map(|record| MUTATION_SIZE + record.first.len() + record.second.len())
            .sum()
    }

    fn conflict_bytes(&self) -> usize {
        let ranges = self.reads.iter().chain(&self.writes);
        ranges
            .map(|range| RANGE_SIZE + range.begin().len() + range.end().len())
            .sum()
    }

    pub fn departure(&self, limit: i64, access: Access) -> Departure {
        let mutation_bytes = self.mutation_bytes() as u64;
        Departure::from(Load {
            mutations: self.mutations.len(),
            write_conflicts: self.writes.len(),
            bytes: mutation_bytes + self.conflict_bytes() as u64,
            mutation_bytes,
            counted: Counted::Everything,
            limit: limit as u64,
            access,
        })
    }

    pub fn transaction(self, snapshot: Version, conflicts: Conflicts) -> CommitTransaction {
        CommitTransaction {
            read_conflicts: self.reads,
            write_conflicts: self.writes,
            mutations: self.mutations,
            read_snapshot: snapshot,
            report_conflicting_keys: match conflicts {
                Conflicts::Counted => Flag::Off,
                Conflicts::Reported => Flag::On,
            },
            lock_aware: Flag::Off,
            span: None,
            tenants: None,
        }
    }
}
