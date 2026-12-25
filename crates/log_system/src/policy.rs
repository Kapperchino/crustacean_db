use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::{self, Display, Formatter},
};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use itertools::Itertools;

use crate::roster::{Column, Draw, Group, Quality, Table, Value};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fit {
    Met,
    Unmet,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Across {
    pub attribute: Bytes,
    pub count: usize,
    pub each: Policy,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Policy {
    One,
    Across(Box<Across>),
    All(Vec<Policy>),
}

impl Policy {
    pub fn across(count: usize, attribute: &'static [u8], each: Self) -> Self {
        Self::Across(Box::new(Across {
            attribute: Bytes::from_static(attribute),
            count,
            each,
        }))
    }

    pub fn decode(encoded: &mut impl Buf) -> Option<Self> {
        match text(encoded)?.as_ref() {
            b"One" => Some(Self::One),
            b"Across" => Some(Self::Across(Box::new(Across {
                attribute: text(encoded)?,
                count: number(encoded)?,
                each: Self::decode(encoded)?,
            }))),
            b"And" => (0..number(encoded)?)
                .map(|_| Self::decode(encoded))
                .collect::<Option<_>>()
                .map(Self::All),
            _ => None,
        }
    }

    pub fn encode(&self, encoded: &mut BytesMut) {
        match self {
            Self::One => write_text(encoded, b"One"),
            Self::Across(across) => {
                write_text(encoded, b"Across");
                write_text(encoded, &across.attribute);
                encoded.put_u32_le(across.count as u32);
                across.each.encode(encoded);
            }
            Self::All(policies) => {
                write_text(encoded, b"And");
                encoded.put_u32_le(policies.len() as u32);
                policies.iter().for_each(|policy| policy.encode(encoded));
            }
        }
    }

    pub fn attributes(&self) -> BTreeSet<Bytes> {
        match self {
            Self::One => BTreeSet::new(),
            Self::Across(across) => {
                let mut attributes = across.each.attributes();
                attributes.insert(across.attribute.clone());
                attributes
            }
            Self::All(policies) => policies.iter().flat_map(Self::attributes).collect(),
        }
    }

    pub fn largest_choice(&self) -> usize {
        match self {
            Self::One => 1,
            Self::Across(across) => across.count * across.each.largest_choice(),
            Self::All(policies) => policies.iter().map(Self::largest_choice).sum(),
        }
    }

    pub fn depth(&self) -> usize {
        match self {
            Self::One => 1,
            Self::Across(across) => 1 + across.each.depth(),
            Self::All(policies) => policies.iter().map(Self::depth).max().unwrap_or(0),
        }
    }

    pub fn is_satisfied_by(&self, servers: &[usize], table: &Table) -> bool {
        match self {
            Self::One => !servers.is_empty(),
            Self::Across(across) => across.is_satisfied_by(servers, table),
            Self::All(policies) => policies
                .iter()
                .all(|policy| policy.is_satisfied_by(servers, table)),
        }
    }

    pub fn complete(
        &self,
        table: &Table,
        group: &mut Group,
        held: &[usize],
        chosen: &mut Vec<usize>,
        draw: &mut Draw,
    ) -> Fit {
        match self {
            Self::One => complete_one(group, held, chosen, draw),
            Self::Across(across) => across.complete(table, group, held, chosen, draw),
            Self::All(policies) => complete_all(policies, table, group, held, chosen, draw),
        }
    }
}

impl Display for Policy {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::One => write!(formatter, "1"),
            Self::Across(across) => write!(
                formatter,
                "{}^{} x {}",
                across.attribute.escape_ascii(),
                across.count,
                across.each
            ),
            Self::All(policies) => {
                let parts = policies.iter().map(|policy| format!("({policy})"));
                write!(formatter, "({})", parts.format(" & "))
            }
        }
    }
}

fn number(encoded: &mut impl Buf) -> Option<usize> {
    encoded.try_get_u32_le().ok().map(|number| number as usize)
}

fn text(encoded: &mut impl Buf) -> Option<Bytes> {
    let length = number(encoded)?;
    (length <= encoded.remaining()).then(|| encoded.copy_to_bytes(length))
}

fn write_text(encoded: &mut BytesMut, text: &[u8]) {
    encoded.put_u32_le(text.len() as u32);
    encoded.put_slice(text);
}

fn complete_one(group: &Group, held: &[usize], chosen: &mut Vec<usize>, draw: &mut Draw) -> Fit {
    let any = match held.first() {
        Some(_) => None,
        None => group.any(draw),
    };
    chosen.extend(any);
    match held.first().copied().or(any) {
        Some(_) => Fit::Met,
        None => Fit::Unmet,
    }
}

fn complete_all(
    policies: &[Policy],
    table: &Table,
    group: &mut Group,
    held: &[usize],
    chosen: &mut Vec<usize>,
    draw: &mut Draw,
) -> Fit {
    let hardest_first = policies
        .iter()
        .sorted_by_key(|policy| std::cmp::Reverse((policy.largest_choice(), policy.depth())));
    let mut gathered = held.to_vec();
    let mut fits = hardest_first.map(|policy| {
        let already = gathered.clone();
        policy.complete(table, group, &already, &mut gathered, draw)
    });
    let fit = fits.find(|fit| *fit == Fit::Unmet).unwrap_or(Fit::Met);
    drop(fits);
    if fit == Fit::Met {
        chosen.extend_from_slice(&gathered[held.len()..]);
    }
    fit
}

impl Across {
    fn is_satisfied_by(&self, servers: &[usize], table: &Table) -> bool {
        let column = table.column(&self.attribute);
        let mut parts: BTreeMap<Value, Vec<usize>> = BTreeMap::new();
        servers
            .iter()
            .filter_map(|server| Some((*server, table.quality(*server, column)?)))
            .for_each(|(server, quality)| parts.entry(quality.value).or_default().push(server));
        let satisfied = parts
            .values()
            .filter(|part| self.each.is_satisfied_by(part, table));
        satisfied.count() >= self.count
    }

    fn complete(
        &self,
        table: &Table,
        group: &mut Group,
        held: &[usize],
        chosen: &mut Vec<usize>,
        draw: &mut Draw,
    ) -> Fit {
        let before = chosen.len();
        let mut crossing = Crossing::new(self, table);
        crossing.keep(group, held, chosen, draw);
        crossing.draw(group, chosen, draw);
        let fit = crossing.fit();
        if fit == Fit::Unmet {
            chosen.truncate(before);
        }
        fit
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Offer {
    added: usize,
    start: usize,
}

struct Crossing<'a> {
    across: &'a Across,
    table: &'a Table,
    column: Column,
    used: Vec<Value>,
    met: usize,
}

impl<'a> Crossing<'a> {
    fn new(across: &'a Across, table: &'a Table) -> Self {
        Self {
            across,
            table,
            column: table.column(&across.attribute),
            used: Vec::new(),
            met: 0,
        }
    }

    fn fit(&self) -> Fit {
        match self.met >= self.across.count {
            true => Fit::Met,
            false => Fit::Unmet,
        }
    }

    fn unused(&self, server: usize) -> Option<Quality> {
        self.table
            .quality(server, self.column)
            .filter(|quality| !self.used.contains(&quality.value))
    }

    fn keep(
        &mut self,
        group: &mut Group,
        held: &[usize],
        chosen: &mut Vec<usize>,
        draw: &mut Draw,
    ) {
        let mut additions = Vec::new();
        let mut offers = Vec::new();
        held.iter().for_each(|server| {
            if self.fit() == Fit::Unmet {
                offers.extend(self.keep_one(group, *server, held, &mut additions, draw));
            }
        });
        offers.sort_unstable();
        offers
            .iter()
            .take(self.across.count.saturating_sub(self.met))
            .for_each(|offer| {
                self.met += 1;
                chosen.extend_from_slice(&additions[offer.start..offer.start + offer.added]);
            });
    }

    fn keep_one(
        &mut self,
        group: &mut Group,
        server: usize,
        held: &[usize],
        additions: &mut Vec<usize>,
        draw: &mut Draw,
    ) -> Option<Offer> {
        let quality = self.unused(server)?;
        let start = additions.len();
        self.settle(quality, group, held, additions, draw)?;
        match additions.len() - start {
            0 => {
                self.met += 1;
                None
            }
            added => Some(Offer { added, start }),
        }
    }

    fn draw(&mut self, group: &mut Group, chosen: &mut Vec<usize>, draw: &mut Draw) {
        (1..=group.len()).rev().for_each(|left| {
            if self.fit() == Fit::Unmet {
                self.draw_one(left, group, chosen, draw);
            }
        });
    }

    fn draw_one(
        &mut self,
        left: usize,
        group: &mut Group,
        chosen: &mut Vec<usize>,
        draw: &mut Draw,
    ) {
        let place = draw(left);
        let settled = self
            .unused(group.shuffled(place))
            .and_then(|quality| self.settle(quality, group, &[], chosen, draw));
        self.met += usize::from(settled.is_some());
        if self.fit() == Fit::Unmet {
            group.swap(place, left - 1);
        }
    }

    fn settle(
        &mut self,
        quality: Quality,
        group: &mut Group,
        held: &[usize],
        chosen: &mut Vec<usize>,
        draw: &mut Draw,
    ) -> Option<()> {
        let part = Some(group.sharing(quality, self.table)).filter(|part| !part.is_empty())?;
        let fit = self
            .across
            .each
            .complete(self.table, part, held, chosen, draw);
        (fit == Fit::Met).then(|| self.used.push(quality.value))
    }
}
