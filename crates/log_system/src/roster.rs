use std::collections::{BTreeMap, HashMap};

use bytes::Bytes;

use crate::policy::{Fit, Policy};

pub type Draw<'a> = dyn FnMut(usize) -> usize + 'a;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Attributes(BTreeMap<Bytes, Option<Bytes>>);

impl Attributes {
    pub const ZONE: &'static [u8] = b"zoneid";
    pub const DATACENTER: &'static [u8] = b"dcid";

    pub fn set(&mut self, name: Bytes, value: Option<Bytes>) {
        self.0.insert(name, value);
    }

    pub fn get(&self, name: &[u8]) -> Option<&Bytes> {
        self.0.get(name).and_then(Option::as_ref)
    }
}

impl FromIterator<(Bytes, Option<Bytes>)> for Attributes {
    fn from_iter<I: IntoIterator<Item = (Bytes, Option<Bytes>)>>(attributes: I) -> Self {
        Self(attributes.into_iter().collect())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Value(usize);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Column(usize);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Quality {
    pub column: Column,
    pub value: Value,
}

#[derive(Debug, Default)]
pub struct Table {
    names: Vec<Bytes>,
    cells: Vec<Option<Value>>,
    known: HashMap<Option<Bytes>, Value>,
}

impl Table {
    fn for_policy(policy: &Policy) -> Self {
        Self {
            names: policy.attributes().into_iter().collect(),
            ..Self::default()
        }
    }

    fn enter(&mut self, attributes: &Attributes) {
        let row = self.names.iter().map(|name| {
            let value = attributes.0.get(name)?;
            let next = Value(self.known.len());
            Some(*self.known.entry(value.clone()).or_insert(next))
        });
        self.cells.extend(row);
    }

    pub fn column(&self, name: &[u8]) -> Column {
        self.names
            .iter()
            .position(|known| known == name)
            .map(Column)
            .expect("the table covers the attributes of its policy")
    }

    pub fn quality(&self, server: usize, column: Column) -> Option<Quality> {
        self.cells[server * self.names.len() + column.0].map(|value| Quality { column, value })
    }
}

#[derive(Debug, Default)]
pub struct Group {
    members: Vec<usize>,
    shuffled: Vec<usize>,
    parts: BTreeMap<Quality, Group>,
}

impl Group {
    fn admit(&mut self, server: usize) {
        self.members.push(server);
        self.shuffled.push(server);
        self.parts.clear();
    }

    pub fn len(&self) -> usize {
        self.members.len()
    }

    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    pub fn any(&self, draw: &mut Draw) -> Option<usize> {
        (!self.is_empty()).then(|| self.members[draw(self.len())])
    }

    pub fn shuffled(&self, place: usize) -> usize {
        self.shuffled[place]
    }

    pub fn swap(&mut self, first: usize, second: usize) {
        self.shuffled.swap(first, second);
    }

    pub fn sharing(&mut self, quality: Quality, table: &Table) -> &mut Self {
        self.parts.entry(quality).or_insert_with(|| {
            self.members
                .iter()
                .copied()
                .filter(|member| table.quality(*member, quality.column) == Some(quality))
                .collect()
        })
    }
}

impl FromIterator<usize> for Group {
    fn from_iter<I: IntoIterator<Item = usize>>(servers: I) -> Self {
        let members: Vec<usize> = servers.into_iter().collect();
        Self {
            shuffled: members.clone(),
            members,
            parts: BTreeMap::new(),
        }
    }
}

#[derive(Debug)]
pub struct Roster {
    policy: Policy,
    table: Table,
    everyone: Group,
}

impl Roster {
    pub fn new<'a>(policy: Policy, servers: impl IntoIterator<Item = &'a Attributes>) -> Self {
        let empty = Self {
            table: Table::for_policy(&policy),
            everyone: Group::default(),
            policy,
        };
        servers.into_iter().fold(empty, |mut roster, attributes| {
            roster.admit(attributes);
            roster
        })
    }

    pub fn admit(&mut self, attributes: &Attributes) -> usize {
        let server = self.len();
        self.table.enter(attributes);
        self.everyone.admit(server);
        server
    }

    pub fn len(&self) -> usize {
        self.everyone.len()
    }

    pub fn is_empty(&self) -> bool {
        self.everyone.is_empty()
    }

    pub fn policy(&self) -> &Policy {
        &self.policy
    }

    pub fn satisfied_by(&self, servers: &[usize]) -> bool {
        !self.is_empty() && self.policy.is_satisfied_by(servers, &self.table)
    }

    pub fn missing(&mut self, held: &[usize], draw: &mut Draw) -> Option<Vec<usize>> {
        missing(&self.policy, &self.table, &mut self.everyone, held, draw)
    }

    pub fn missing_among(
        &self,
        group: &mut Group,
        held: &[usize],
        draw: &mut Draw,
    ) -> Option<Vec<usize>> {
        missing(&self.policy, &self.table, group, held, draw)
    }
}

fn missing(
    policy: &Policy,
    table: &Table,
    group: &mut Group,
    held: &[usize],
    draw: &mut Draw,
) -> Option<Vec<usize>> {
    let mut chosen = Vec::new();
    match policy.complete(table, group, held, &mut chosen, draw) {
        Fit::Met => Some(chosen),
        Fit::Unmet => None,
    }
}
