use std::{
    cmp::Reverse,
    collections::BTreeMap,
    fmt::{Display, Formatter, Result},
};

use crate::locality::{Locality, ZONE};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Spread {
    pub count: usize,
    pub attribute: Vec<u8>,
    pub within: Policy,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Policy {
    One,
    Across(Box<Spread>),
    Every(Vec<Policy>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shape<'p> {
    Anywhere,
    AcrossZones(usize),
    AcrossFields {
        attribute: &'p [u8],
        fields: usize,
        zones: usize,
    },
    Irregular,
}

impl Policy {
    pub const UNCONSTRAINED: Self = Self::Every(Vec::new());

    pub fn across(count: usize, attribute: &[u8], within: Self) -> Self {
        Self::Across(Box::new(Spread {
            count,
            attribute: attribute.to_vec(),
            within,
        }))
    }

    pub fn every(mut policies: Vec<Self>) -> Self {
        policies.sort_by_key(|policy| Reverse((policy.replicas(), policy.depth())));
        Self::Every(policies)
    }

    pub fn parse(text: &str) -> Option<Self> {
        match text
            .strip_prefix('(')
            .and_then(|rest| rest.strip_suffix(')'))
        {
            Some(members) => members_of(members)
                .map(Self::parse)
                .collect::<Option<Vec<_>>>()
                .map(Self::every),
            None => Self::parse_chain(text),
        }
    }

    fn parse_chain(text: &str) -> Option<Self> {
        match text.split_once(" x ") {
            Some((spread, within)) => {
                let (attribute, count) = spread.split_once('^')?;
                let within = Self::parse(within)?;
                Some(Self::across(
                    count.parse().ok()?,
                    attribute.as_bytes(),
                    within,
                ))
            }
            None => (text == "1").then_some(Self::One),
        }
    }

    pub fn shape(&self) -> Shape<'_> {
        match self {
            Self::One => Shape::Anywhere,
            Self::Across(outer) => match &outer.within {
                Self::One if outer.attribute == ZONE => Shape::AcrossZones(outer.count),
                Self::Across(inner) if inner.attribute == ZONE && inner.within == Self::One => {
                    Shape::AcrossFields {
                        attribute: &outer.attribute,
                        fields: outer.count,
                        zones: inner.count,
                    }
                }
                _ => Shape::Irregular,
            },
            Self::Every(_) => Shape::Irregular,
        }
    }

    pub fn accepts(&self, team: &[&Locality]) -> bool {
        match self {
            Self::One => !team.is_empty(),
            Self::Across(spread) => spread.accepts(team),
            Self::Every(policies) => policies.iter().all(|policy| policy.accepts(team)),
        }
    }

    fn replicas(&self) -> usize {
        match self {
            Self::One => 1,
            Self::Across(spread) => spread.count * spread.within.replicas(),
            Self::Every(policies) => policies.iter().map(Self::replicas).sum(),
        }
    }

    fn depth(&self) -> usize {
        match self {
            Self::One => 1,
            Self::Across(spread) => 1 + spread.within.depth(),
            Self::Every(policies) => policies.iter().map(Self::depth).max().unwrap_or(0),
        }
    }
}

impl Display for Policy {
    fn fmt(&self, formatter: &mut Formatter) -> Result {
        match self {
            Self::One => formatter.write_str("1"),
            Self::Across(spread) => write!(
                formatter,
                "{}^{} x {}",
                String::from_utf8_lossy(&spread.attribute),
                spread.count,
                spread.within
            ),
            Self::Every(policies) => {
                let members: Vec<String> = policies
                    .iter()
                    .map(|policy| format!("({policy})"))
                    .collect();
                match members.as_slice() {
                    [] => Ok(()),
                    _ => write!(formatter, "({})", members.join(" & ")),
                }
            }
        }
    }
}

impl Spread {
    fn accepts(&self, team: &[&Locality]) -> bool {
        let mut groups: BTreeMap<&[u8], Vec<&Locality>> = BTreeMap::new();
        team.iter().for_each(|locality| {
            if let Some(tag) = locality.tag(&self.attribute) {
                groups.entry(tag).or_default().push(locality);
            }
        });
        let accepted = groups.values().filter(|group| self.within.accepts(group));
        accepted.count() >= self.count
    }
}

fn members_of(text: &str) -> impl Iterator<Item = &str> {
    let mut depth = 0_usize;
    let mut start = 0_usize;
    text.char_indices().filter_map(move |(index, letter)| {
        let before = depth;
        depth = match letter {
            '(' => depth + 1,
            ')' => depth.saturating_sub(1),
            _ => depth,
        };
        match (before, depth) {
            (0, 1) => {
                start = index + 1;
                None
            }
            (1, 0) => Some(&text[start..index]),
            _ => None,
        }
    })
}
