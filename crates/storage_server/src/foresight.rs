use std::cmp::Reverse;

use bytes::Bytes;
use crustacean_core::{
    atomic::AtomicOp,
    key::{KeyRange, successor},
    mutation::Mutation,
};
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::window::{Reach, Sighting, Window};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClearPolicy {
    Exact,
    Widening,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Glimpse {
    pub key: Bytes,
    pub prefix: usize,
}

pub struct Wishes {
    policy: ClearPolicy,
    longest_value: usize,
    ends: Vec<Bytes>,
    glimpses: Vec<Glimpse>,
}

impl Wishes {
    const UNREADABLE: &[u8] = b"\xff\xff";

    pub fn new(policy: ClearPolicy, longest_value: usize) -> Self {
        Self {
            policy,
            longest_value,
            ends: Vec::new(),
            glimpses: Vec::new(),
        }
    }

    pub fn expect(&mut self, mutation: &Mutation) {
        match mutation {
            Mutation::Set { .. } => {}
            Mutation::ClearRange(range) if range.end().starts_with(Self::UNREADABLE) => {}
            Mutation::ClearRange(range) => self.wish_for_end(range.end().clone()),
            Mutation::Atomic { op, key, operand } => {
                if *op == AtomicOp::CompareAndClear {
                    self.wish_for_end(successor(key));
                }
                self.wish_for_value(key.clone(), self.prefix_needed(*op, operand));
            }
        }
    }

    pub fn wish_for_value(&mut self, key: Bytes, prefix: usize) {
        self.glimpses.push(Glimpse { key, prefix });
    }

    fn wish_for_end(&mut self, end: Bytes) {
        match self.policy {
            ClearPolicy::Exact => {}
            ClearPolicy::Widening => self.ends.push(end),
        }
    }

    fn prefix_needed(&self, op: AtomicOp, operand: &Bytes) -> usize {
        match op {
            AtomicOp::CompareAndClear => operand.len() + 1,
            AtomicOp::AppendIfFits | AtomicOp::ByteMin | AtomicOp::ByteMax => self.longest_value,
            AtomicOp::Add
            | AtomicOp::And
            | AtomicOp::LegacyAnd
            | AtomicOp::Or
            | AtomicOp::Xor
            | AtomicOp::Max
            | AtomicOp::Min
            | AtomicOp::LegacyMin => operand.len(),
        }
    }

    pub fn settle(mut self) -> Foresight {
        self.ends.sort_unstable();
        self.ends.dedup();
        self.glimpses.sort_unstable_by(|left, right| {
            (&left.key, Reverse(left.prefix)).cmp(&(&right.key, Reverse(right.prefix)))
        });
        self.glimpses.dedup_by(|next, kept| next.key == kept.key);
        Foresight {
            policy: self.policy,
            longest_value: self.longest_value,
            next_keys: Vec::with_capacity(self.ends.len()),
            values: Vec::with_capacity(self.glimpses.len()),
            ends: self.ends,
            glimpses: self.glimpses,
        }
    }
}

pub struct Foresight {
    policy: ClearPolicy,
    longest_value: usize,
    ends: Vec<Bytes>,
    next_keys: Vec<Bytes>,
    glimpses: Vec<Glimpse>,
    values: Vec<Option<Bytes>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Effect {
    Nothing,
    Set {
        key: Bytes,
        value: Bytes,
    },
    Clear {
        requested: KeyRange,
        widened: KeyRange,
    },
}

impl Foresight {
    pub fn ends(&self) -> &[Bytes] {
        &self.ends
    }

    pub fn glimpses(&self) -> &[Glimpse] {
        &self.glimpses
    }

    pub fn learn_next_key(&mut self, key: Bytes) {
        self.next_keys.push(key);
    }

    pub fn learn_value(&mut self, value: Option<Bytes>) {
        self.values.push(value);
    }

    fn stored_end(&self, end: &Bytes) -> Result<&Bytes, Fault> {
        self.ends
            .binary_search(end)
            .ok()
            .and_then(|index| self.next_keys.get(index))
            .ok_or_else(|| Fault::violated("the key after the clear was read ahead"))
    }
}

impl Backing for Foresight {
    fn longest_value(&self) -> usize {
        self.longest_value
    }

    fn stored_value(&self, key: &Bytes) -> Result<Option<&Bytes>, Fault> {
        self.glimpses
            .binary_search_by(|glimpse| glimpse.key.cmp(key))
            .ok()
            .and_then(|index| self.values.get(index))
            .map(Option::as_ref)
            .ok_or_else(|| Fault::violated("the value was read ahead"))
    }

    fn farthest<'a>(
        &'a self,
        end: &Bytes,
        trusted_end: &'a Bytes,
    ) -> Result<Option<&'a Bytes>, Fault> {
        match (self.policy, end == trusted_end) {
            (ClearPolicy::Exact, _) => Ok(None),
            (ClearPolicy::Widening, true) => Ok(Some(trusted_end)),
            (ClearPolicy::Widening, false) => self
                .stored_end(end)
                .map(|stored| Some(stored.min(trusted_end))),
        }
    }
}

pub struct Unbacked {
    pub longest_value: usize,
}

impl Backing for Unbacked {
    fn longest_value(&self) -> usize {
        self.longest_value
    }

    fn stored_value(&self, _: &Bytes) -> Result<Option<&Bytes>, Fault> {
        Ok(None)
    }

    fn farthest<'a>(
        &'a self,
        _: &Bytes,
        trusted_end: &'a Bytes,
    ) -> Result<Option<&'a Bytes>, Fault> {
        Ok(Some(trusted_end))
    }
}

pub trait Backing {
    fn longest_value(&self) -> usize;
    fn stored_value(&self, key: &Bytes) -> Result<Option<&Bytes>, Fault>;
    fn farthest<'a>(
        &'a self,
        end: &Bytes,
        trusted_end: &'a Bytes,
    ) -> Result<Option<&'a Bytes>, Fault>;

    fn effect(
        &self,
        mutation: Mutation,
        window: &Window,
        trusted_end: &Bytes,
    ) -> Result<Effect, Fault> {
        match mutation {
            Mutation::Set { key, value } => Ok(Effect::Set { key, value }),
            Mutation::ClearRange(range) => self.clear(range, window, trusted_end),
            Mutation::Atomic { op, key, operand } => {
                let recent = window.find_latest(&key);
                let existing = self.existing(&key, &recent)?;
                match (op, existing) {
                    (AtomicOp::CompareAndClear, Some(value)) if *value == operand => {
                        self.clear(KeyRange::single(key), window, trusted_end)
                    }
                    (AtomicOp::CompareAndClear, _) => Ok(Effect::Nothing),
                    (_, existing) => Ok(op
                        .apply(existing, &operand, self.longest_value())
                        .map_or(Effect::Nothing, |value| Effect::Set { key, value })),
                }
            }
        }
    }

    fn unknown_effect(&self, key: Bytes, operand: Bytes, window: &Window) -> Result<Effect, Fault> {
        let recent = window.find_latest(&key);
        self.existing(&key, &recent)?;
        Ok(Effect::Set {
            key,
            value: operand,
        })
    }

    fn existing<'a>(
        &'a self,
        key: &Bytes,
        recent: &'a Sighting,
    ) -> Result<Option<&'a Bytes>, Fault> {
        match recent {
            Sighting::Value(value) => Ok(Some(value)),
            Sighting::Cleared => Ok(None),
            Sighting::Unseen => self.stored_value(key),
        }
    }

    fn clear(
        &self,
        requested: KeyRange,
        window: &Window,
        trusted_end: &Bytes,
    ) -> Result<Effect, Fault> {
        let widened = window.widen(requested.begin(), requested.end());
        let begin = widened.begin.unwrap_or_else(|| requested.begin().clone());
        let end = match (widened.reach, self.farthest(requested.end(), trusted_end)?) {
            (Reach::Engulfing(end), _) => end,
            (_, None) => requested.end().clone(),
            (Reach::Until { key, resume }, Some(stored)) if *stored >= key => resume,
            (_, Some(stored)) => stored.clone(),
        };
        KeyRange::new(begin, end)
            .map(|widened| Effect::Clear { requested, widened })
            .map_err(|_| Fault::violated("a widened clear covers the requested one"))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Gaze {
    NextKeys,
    Values,
}

pub trait Seer: 'static {
    fn look(&self, gaze: Gaze) -> Operation<()>;
    fn learn(&self, gaze: Gaze);
}

pub async fn foresee(seer: impl Seer, policy: ClearPolicy) -> Result<(), Fault> {
    match policy {
        ClearPolicy::Exact => {}
        ClearPolicy::Widening => {
            seer.look(Gaze::NextKeys).await?;
            seer.learn(Gaze::NextKeys);
        }
    }
    seer.look(Gaze::Values).await?;
    seer.learn(Gaze::Values);
    Ok(())
}
