use bytes::Bytes;
use crustacean_core::{interval::Interval, key::KeyRange, version::Version};
use crustacean_native_client::{
    admission::Limits,
    commit::{Operands, TenantSpace, first_overlap},
    departure::{Access, Counted, Departure, Load},
};
use crustacean_read_your_writes::{change::Change, ledger::Step};
use crustacean_runtime::fault::Fault;
use crustacean_wire::{
    domain::Flag,
    interface::proxy::{CommitTransaction, MutationRecord},
    uid::Uid,
};

use crate::{options::Conflicts, tenant::Domain};

const SELF_CONFLICT: &[u8] = b"\xff/SC/";
pub const MUTATION_SIZE: usize = 40;
pub const RANGE_SIZE: usize = 24;

#[derive(Clone, Debug)]
pub struct Order {
    pub reads: Vec<KeyRange>,
    pub writes: Vec<KeyRange>,
    pub mutations: Vec<MutationRecord>,
    limits: Limits,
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

fn shortened(limits: &Limits, range: &KeyRange) -> Option<KeyRange> {
    let (begin, end) = limits.shortened(range.begin(), range.end())?;
    let clip = |key: &Bytes, clipped: &[u8]| key.slice(..clipped.len());
    KeyRange::new(clip(range.begin(), begin), clip(range.end(), end)).ok()
}

fn placed_range(space: &TenantSpace<'_>, range: &KeyRange) -> Result<KeyRange, Fault> {
    let placed = space.conflict(Interval::from(range));
    let [begin, end] = [placed.first, placed.second].map(|key| Bytes::from(key.into_owned()));
    KeyRange::new(begin, end).map_err(Fault::genuine)
}

fn placed_mutation(space: &TenantSpace<'_>, record: &MutationRecord) -> MutationRecord {
    let placed = space.mutation(Operands {
        kind: record.kind,
        first: &record.first,
        second: &record.second,
    });
    MutationRecord {
        kind: record.kind,
        first: placed.first.into_owned().into(),
        second: placed.second.into_owned().into(),
    }
    .abbreviated()
}

impl Order {
    pub fn within(limits: Limits) -> Self {
        Self {
            reads: Vec::new(),
            writes: Vec::new(),
            mutations: Vec::new(),
            limits,
        }
    }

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

    pub fn identified(mut self, id: &[u8]) -> Self {
        let range = KeyRange::single(Bytes::from([SELF_CONFLICT, id].concat()));
        self.reads.push(range.clone());
        self.writes.push(range);
        self
    }

    pub fn conflicting_with_itself(self) -> Self {
        match self.overlap() {
            Some(_) => self,
            None => self.identified(&Uid::random().to_bytes()),
        }
    }

    pub fn depending_on_its_writes(mut self) -> Self {
        self.reads.extend(self.writes.iter().cloned());
        self
    }

    pub fn change(&mut self, key: Bytes, change: &Change) -> Result<(), Fault> {
        self.mutations.push(record(key, change)?);
        Ok(())
    }

    pub fn clear(&mut self, range: &KeyRange) {
        let cleared = shortened(&self.limits, range);
        self.mutations
            .extend(cleared.as_ref().map(MutationRecord::clear));
    }

    pub fn claim(&mut self, range: &KeyRange) {
        self.writes.extend(shortened(&self.limits, range));
    }

    pub fn depend(&mut self, range: &KeyRange) {
        self.reads.extend(shortened(&self.limits, range));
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
        let mutations = self.mutations.iter().map(MutationRecord::expanded);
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

    pub fn placed(self, domain: &Domain) -> Result<Self, Fault> {
        match domain {
            Domain::Cluster => Ok(self),
            Domain::Tenant(_) => {
                let prefix = domain.prefix();
                let space = TenantSpace(&prefix);
                let ranges = |ranges: &[KeyRange]| {
                    let ranges = ranges.iter();
                    ranges
                        .map(|range| placed_range(&space, range))
                        .collect::<Result<Vec<_>, Fault>>()
                };
                let mutations = self.mutations.iter();
                Ok(Self {
                    reads: ranges(&self.reads)?,
                    writes: ranges(&self.writes)?,
                    mutations: mutations
                        .map(|record| placed_mutation(&space, &record.expanded()))
                        .collect(),
                    limits: self.limits,
                })
            }
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tuning::Tuning;

    fn cleared(range: KeyRange) -> Order {
        let mut order = Order::within(Tuning::default().limits);
        order.clear(&range);
        order
    }

    #[test]
    fn a_single_key_is_cleared_inside_its_tenant() {
        let order = cleared(KeyRange::single("k".into()));
        let placed = order.placed(&Domain::from(1)).unwrap();
        let expected = KeyRange::single("\0\0\0\0\0\0\0\u{1}k".into());
        assert_eq!(placed.mutations, [MutationRecord::clear(&expected)]);
    }

    #[test]
    fn a_single_key_counts_with_both_of_its_ends() {
        let order = cleared(KeyRange::single("key".into()));
        assert_eq!(order.mutation_bytes(), MUTATION_SIZE + 3 + 4);
    }
}
