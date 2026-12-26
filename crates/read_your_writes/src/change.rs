use bytes::Bytes;
use crustacean_core::{
    atomic::{AtomicOp, VALUE_SIZE_LIMIT},
    error::ErrorCode,
};
use crustacean_runtime::fault::Fault;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Change {
    Set(Option<Bytes>),
    Atomic { op: AtomicOp, operand: Bytes },
    StampedKey(Bytes),
    StampedValue(Bytes),
}

impl Change {
    pub fn depends(&self) -> bool {
        matches!(self, Self::Atomic { .. })
    }

    pub fn is_stamped(&self) -> bool {
        matches!(self, Self::StampedKey(_) | Self::StampedValue(_))
    }

    pub fn value(self) -> Option<Bytes> {
        match self {
            Self::Set(value) => value,
            Self::Atomic { operand, .. } => Some(operand),
            Self::StampedKey(value) | Self::StampedValue(value) => Some(value),
        }
    }

    fn after(&self, earlier: &Self) -> Result<Self, Fault> {
        match (earlier, self) {
            (_, Self::Set(None)) => Err(Fault::violated("a later change has a value")),
            (_, Self::Set(_) | Self::StampedValue(_)) => Ok(self.clone()),
            (Self::Set(value), Self::Atomic { op, operand }) => Ok(Self::Set(op.apply(
                value.as_ref(),
                operand,
                VALUE_SIZE_LIMIT,
            ))),
            (
                Self::Atomic {
                    op: earlier,
                    operand: first,
                },
                Self::Atomic { op, operand },
            ) if earlier == op && *op != AtomicOp::CompareAndClear => Ok(Self::Atomic {
                op: *op,
                operand: op
                    .apply(Some(first), operand, VALUE_SIZE_LIMIT)
                    .unwrap_or_default(),
            }),
            _ => Err(Fault::genuine(ErrorCode::OPERATION_FAILED)),
        }
    }

    fn joins(&self, earlier: &Self) -> bool {
        match (earlier, self) {
            (
                Self::Atomic {
                    op: earlier,
                    operand: first,
                },
                Self::Atomic { op, operand },
            ) => earlier == op && (is_associative(*op) || first.len() == operand.len()),
            (Self::Set(_), _) | (_, Self::Set(_)) => true,
            _ => false,
        }
    }
}

fn is_associative(op: AtomicOp) -> bool {
    match op {
        AtomicOp::And
        | AtomicOp::LegacyAnd
        | AtomicOp::AppendIfFits
        | AtomicOp::ByteMin
        | AtomicOp::ByteMax => true,
        AtomicOp::Add
        | AtomicOp::Or
        | AtomicOp::Xor
        | AtomicOp::Max
        | AtomicOp::Min
        | AtomicOp::LegacyMin
        | AtomicOp::CompareAndClear => false,
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Changes(Vec<Change>);

impl From<Change> for Changes {
    fn from(change: Change) -> Self {
        Self(vec![change])
    }
}

impl Changes {
    pub fn erased() -> Self {
        Change::Set(None).into()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn iter(&self) -> std::slice::Iter<'_, Change> {
        self.0.iter()
    }

    pub fn depend(&self) -> bool {
        self.0.first().is_some_and(Change::depends)
    }

    pub fn stacked(mut self, change: Change) -> Self {
        self.0.push(change);
        self
    }

    pub fn merged(mut self, change: Change) -> Result<Self, Fault> {
        let combined = self
            .0
            .last()
            .filter(|top| match change {
                Change::Atomic {
                    op: AtomicOp::CompareAndClear,
                    ..
                } => !top.depends() && !top.is_stamped(),
                _ => change.joins(top),
            })
            .map(|top| change.after(top))
            .transpose()?;
        let kept = self.0.len() - usize::from(combined.is_some());
        self.0.truncate(kept);
        Ok(self.stacked(combined.unwrap_or(change)))
    }

    pub fn resolve(&self, base: Option<&Bytes>) -> Result<Option<Bytes>, Fault> {
        let settled = match self.0.as_slice() {
            [only] if !only.depends() => Ok(only.clone()),
            changes => changes
                .iter()
                .try_fold(Change::Set(base.cloned()), |earlier, change| {
                    change.after(&earlier)
                }),
        };
        settled.map(Change::value)
    }
}
