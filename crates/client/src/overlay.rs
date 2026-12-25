use bytes::Bytes;
use crustacean_core::{
    atomic::{AtomicOp, VALUE_SIZE_LIMIT},
    error::ErrorCode,
    key::KeyRange,
    mutation::{Mutation, Operation, StampTemplate},
    protocol::{Direction, Row},
    range_map::RangeMap,
    treap::Treap,
    version::Version,
};
use itertools::{EitherOrBoth, Itertools};

use crate::write::Write;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Coverage {
    #[default]
    Untouched,
    Cleared,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Access {
    #[default]
    Readable,
    Unreadable,
}

#[derive(Clone, Debug)]
struct Step {
    op: AtomicOp,
    operand: Bytes,
}

impl Step {
    fn follow(self, earlier: &[Self]) -> Vec<Self> {
        let combined = earlier.split_last().and_then(|(last, before)| {
            Some(last)
                .filter(|last| last.op == self.op)
                .and_then(|last| last.op.combine(&last.operand, &self.operand))
                .map(|operand| {
                    (
                        before,
                        Self {
                            op: self.op,
                            operand,
                        },
                    )
                })
        });
        let (before, next) = combined.unwrap_or((earlier, self));
        before.iter().cloned().chain([next]).collect()
    }
}

#[derive(Clone, Debug)]
enum Cell {
    Known(Option<Bytes>),
    Pending(Vec<Step>),
    StampedKey {
        key: StampTemplate,
        value: Bytes,
    },
    StampedValue {
        value: StampTemplate,
        steps: Vec<Step>,
    },
}

impl Cell {
    fn then(&self, step: Step) -> Self {
        match self {
            Self::Known(value) => Self::Known(step.op.apply(
                value.as_ref(),
                &step.operand,
                VALUE_SIZE_LIMIT,
            )),
            Self::Pending(steps) => Self::Pending(step.follow(steps)),
            Self::StampedKey { value, .. } => {
                Self::Known(step.op.apply(Some(value), &step.operand, VALUE_SIZE_LIMIT))
            }
            Self::StampedValue { value, steps } => Self::StampedValue {
                value: value.clone(),
                steps: step.follow(steps),
            },
        }
    }

    fn resolve(&self, base: Option<&Bytes>) -> Option<Bytes> {
        let (start, steps) = match self {
            Self::Known(value) => (value.clone(), [].as_slice()),
            Self::Pending(steps) => (base.cloned(), steps.as_slice()),
            Self::StampedKey { value, .. } => (Some(value.clone()), [].as_slice()),
            Self::StampedValue { value, steps } => (Some(value.encoded()), steps.as_slice()),
        };
        steps.iter().fold(start, |value, step| {
            step.op
                .apply(value.as_ref(), &step.operand, VALUE_SIZE_LIMIT)
        })
    }

    fn operations(&self, key: &Bytes) -> Vec<Operation> {
        let follow = |steps: &[Step]| -> Vec<Operation> {
            steps
                .iter()
                .cloned()
                .map(|Step { op, operand }| {
                    Operation::Plain(Mutation::Atomic {
                        op,
                        key: key.clone(),
                        operand,
                    })
                })
                .collect()
        };
        match self {
            Self::Known(Some(value)) => vec![Operation::Plain(Mutation::Set {
                key: key.clone(),
                value: value.clone(),
            })],
            Self::Known(None) => vec![Operation::Plain(Mutation::ClearRange(KeyRange::single(
                key.clone(),
            )))],
            Self::Pending(steps) => follow(steps),
            Self::StampedKey { key, value } => vec![Operation::StampedKey {
                key: key.clone(),
                value: value.clone(),
            }],
            Self::StampedValue { value, steps } => std::iter::once(Operation::StampedValue {
                key: key.clone(),
                value: value.clone(),
            })
            .chain(follow(steps))
            .collect(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Lookup {
    Unreadable,
    Known(Option<Bytes>),
    NeedsDatabase,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Boundary {
    Open,
    Unreadable,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reach {
    pub range: KeyRange,
    pub boundary: Boundary,
}

#[derive(Clone, Default)]
pub struct Overlay {
    cells: Treap<Cell, ()>,
    coverage: RangeMap<Coverage, ()>,
    access: RangeMap<Access, ()>,
}

impl Overlay {
    pub fn is_empty(&self) -> bool {
        self.cells.is_empty() && self.coverage.boundaries() + self.access.boundaries() == 0
    }

    pub fn write(&self, write: &Write, floor: Version) -> Result<Self, ErrorCode> {
        match write {
            Write::Set { key, value } => {
                Ok(self.with_cell(key.clone(), Cell::Known(Some(value.clone()))))
            }
            Write::Clear(key) => Ok(self.clear(&KeyRange::single(key.clone()))),
            Write::ClearRange(range) => Ok(self.clear(range)),
            Write::Atomic { op, key, operand } => {
                let step = Step {
                    op: *op,
                    operand: operand.clone(),
                };
                Ok(self.with_cell(key.clone(), self.cell(key).then(step)))
            }
            Write::StampedKey { key, value } => {
                let cell = Cell::StampedKey {
                    key: key.clone(),
                    value: value.clone(),
                };
                key.possible_keys(floor)
                    .map(|range| self.obscure(&range).with_cell(key.placeholder(floor), cell))
            }
            Write::StampedValue { key, value } => {
                let cell = Cell::StampedValue {
                    value: value.clone(),
                    steps: Vec::new(),
                };
                Ok(self
                    .obscure(&KeyRange::single(key.clone()))
                    .with_cell(key.clone(), cell))
            }
        }
    }

    pub fn operations(&self) -> Vec<Operation> {
        let clears = self
            .coverage
            .segments(&KeyRange::everything())
            .filter(|segment| segment.value == Coverage::Cleared)
            .map(|segment| Operation::Plain(Mutation::ClearRange(segment.range)));
        let writes = self
            .cells
            .iter()
            .flat_map(|entry| entry.value.operations(entry.key));
        clears.chain(writes).collect()
    }

    fn clear(&self, range: &KeyRange) -> Self {
        Self {
            cells: self.cells.clone().without(range),
            coverage: self.coverage.assign(range, Coverage::Cleared),
            access: self.access.assign(range, Access::Readable),
        }
    }

    fn obscure(&self, range: &KeyRange) -> Self {
        Self {
            access: self.access.assign(range, Access::Unreadable),
            ..self.clone()
        }
    }

    pub fn lookup(&self, key: &[u8]) -> Lookup {
        match (self.access.at(key), self.cell(key)) {
            (Access::Unreadable, _) => Lookup::Unreadable,
            (Access::Readable, Cell::Pending(_)) => Lookup::NeedsDatabase,
            (Access::Readable, cell) => Lookup::Known(cell.resolve(None)),
        }
    }

    pub fn unobscured(&self) -> Self {
        Self {
            access: RangeMap::default(),
            ..self.clone()
        }
    }

    pub fn resolve(&self, key: &[u8], base: Option<&Bytes>) -> Option<Bytes> {
        self.cell(key).resolve(base)
    }

    pub fn reach(&self, range: &KeyRange, direction: Direction) -> Reach {
        direction
            .over(self.access.segments(range))
            .find(|segment| segment.value == Access::Unreadable)
            .map_or_else(
                || Reach {
                    range: range.clone(),
                    boundary: Boundary::Open,
                },
                |blocked| Reach {
                    range: direction.passed(range, direction.entrance(&blocked.range)),
                    boundary: Boundary::Unreadable,
                },
            )
    }

    pub fn merge<I: IntoIterator<Item = Row>>(
        &self,
        range: &KeyRange,
        base: I,
        direction: Direction,
    ) -> impl Iterator<Item = Row> + use<'_, I> {
        base.into_iter()
            .filter(|row| self.coverage.at(&row.key) == Coverage::Untouched)
            .merge_join_by(
                direction.over(self.cells.within(range)),
                move |row, written| direction.compare(&row.key, written.key),
            )
            .filter_map(|source| match source {
                EitherOrBoth::Left(row) => Some(row),
                EitherOrBoth::Right(written) => written.value.resolve(None).map(|value| Row {
                    key: written.key.clone(),
                    value,
                }),
                EitherOrBoth::Both(Row { key, value }, written) => written
                    .value
                    .resolve(Some(&value))
                    .map(|value| Row { key, value }),
            })
    }

    pub fn database_dependencies(
        &self,
        range: &KeyRange,
        direction: Direction,
    ) -> impl Iterator<Item = KeyRange> + use<'_> {
        direction
            .over(self.coverage.segments(range))
            .filter(|segment| segment.value == Coverage::Untouched)
            .flat_map(move |segment| self.gaps(segment.range, direction))
    }

    pub fn known(&self, range: &KeyRange, direction: Direction) -> KeyRange {
        self.database_dependencies(range, direction)
            .next()
            .map_or_else(
                || range.clone(),
                |gap| direction.passed(range, direction.entrance(&gap)),
            )
    }

    fn gaps(&self, range: KeyRange, direction: Direction) -> impl Iterator<Item = KeyRange> {
        direction
            .over(self.cells.within(&range))
            .filter(|entry| !matches!(entry.value, Cell::Pending(_)))
            .map(|entry| KeyRange::single(entry.key.clone()))
            .chain([direction.ahead(&range, direction.exit(&range))])
            .scan(range, move |remaining, known| {
                let gap = direction.passed(remaining, direction.entrance(&known));
                *remaining = direction.ahead(remaining, direction.exit(&known));
                Some(gap)
            })
            .filter(|gap| !gap.is_empty())
    }

    pub fn modifies(&self, range: &KeyRange) -> bool {
        self.cells.within(range).len() > 0
            || self
                .coverage
                .segments(range)
                .any(|segment| segment.value == Coverage::Cleared)
    }

    fn cell(&self, key: &[u8]) -> Cell {
        self.cells
            .get(key)
            .cloned()
            .unwrap_or_else(|| match self.coverage.at(key) {
                Coverage::Cleared => Cell::Known(None),
                Coverage::Untouched => Cell::Pending(Vec::new()),
            })
    }

    fn with_cell(&self, key: Bytes, cell: Cell) -> Self {
        Self {
            cells: self.cells.clone().insert(key, cell),
            ..self.clone()
        }
    }
}
