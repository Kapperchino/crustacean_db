use std::collections::BTreeSet;

use anyhow::{Context, Result, bail};
use bytes::{Buf, Bytes};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Policy {
    One,
    Across(Across),
    All(Vec<Policy>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Across {
    pub count: usize,
    pub attribute: Bytes,
    pub each: Box<Policy>,
}

impl Policy {
    pub fn across(count: usize, attribute: &'static [u8], each: Self) -> Self {
        Self::Across(Across {
            count,
            attribute: Bytes::from_static(attribute),
            each: Box::new(each),
        })
    }

    pub fn all(policies: Vec<Self>) -> Self {
        let mut policies = policies;
        policies.sort_by_key(|policy| std::cmp::Reverse((policy.replicas(), policy.depth())));
        Self::All(policies)
    }

    pub fn decode(encoded: &mut Bytes) -> Result<Self> {
        let name = text(encoded)?;
        match name.as_ref() {
            b"One" => Ok(Self::One),
            b"Across" => {
                let attribute = text(encoded)?;
                let count = number(encoded)?;
                Ok(Self::Across(Across {
                    count,
                    attribute,
                    each: Box::new(Self::decode(encoded)?),
                }))
            }
            b"And" => (0..number(encoded)?)
                .map(|_| Self::decode(encoded))
                .collect::<Result<_>>()
                .map(Self::all),
            _ => bail!("unknown replication policy {name:?}"),
        }
    }

    pub fn attributes(&self) -> BTreeSet<Bytes> {
        match self {
            Self::One => BTreeSet::new(),
            Self::Across(across) => std::iter::once(across.attribute.clone())
                .chain(across.each.attributes())
                .collect(),
            Self::All(policies) => policies.iter().flat_map(Self::attributes).collect(),
        }
    }

    fn replicas(&self) -> usize {
        match self {
            Self::One => 1,
            Self::Across(across) => across.count * across.each.replicas(),
            Self::All(policies) => policies.iter().map(Self::replicas).sum(),
        }
    }

    fn depth(&self) -> usize {
        match self {
            Self::One => 1,
            Self::Across(across) => 1 + across.each.depth(),
            Self::All(policies) => policies.iter().map(Self::depth).max().unwrap_or(0),
        }
    }
}

fn number(encoded: &mut Bytes) -> Result<usize> {
    let number = encoded.try_get_i32_le()?;
    Ok(usize::try_from(number)?)
}

fn text(encoded: &mut Bytes) -> Result<Bytes> {
    let length = number(encoded)?;
    (length <= encoded.len())
        .then(|| encoded.split_to(length))
        .context("a replication policy is cut short")
}
