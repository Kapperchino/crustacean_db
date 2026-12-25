use std::{
    collections::{BTreeSet, HashMap},
    hash::Hash,
};

use bytes::Bytes;
use crustacean_runtime::host::Host;

use crate::{
    locality::Locality,
    policy::{Across, Policy},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Entry(pub usize);

struct Numbering<T>(HashMap<T, usize>);

impl<T> Default for Numbering<T> {
    fn default() -> Self {
        Self(HashMap::new())
    }
}

impl<T: Clone + Eq + Hash> Numbering<T> {
    fn of(&mut self, item: &T) -> usize {
        let next = self.0.len();
        *self.0.entry(item.clone()).or_insert(next)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct Attribute {
    name: usize,
    value: usize,
}

struct Site(Vec<Attribute>);

impl Site {
    fn value(&self, name: usize) -> Option<usize> {
        self.0
            .iter()
            .find(|attribute| attribute.name == name)
            .map(|attribute| attribute.value)
    }
}

#[derive(Default)]
struct Catalog {
    names: Numbering<Bytes>,
    values: Numbering<Option<Bytes>>,
    sites: Vec<Site>,
}

impl Catalog {
    fn add(&mut self, locality: &Locality) -> Entry {
        let mut attributes: Vec<_> = locality
            .iter()
            .map(|(name, value)| Attribute {
                name: self.names.of(name),
                value: self.values.of(value),
            })
            .collect();
        attributes.sort();
        self.sites.push(Site(attributes));
        Entry(self.sites.len() - 1)
    }

    fn site(&self, entry: Entry) -> &Site {
        &self.sites[entry.0]
    }
}

#[derive(Default)]
struct Region {
    members: Vec<Entry>,
    shuffled: Vec<Entry>,
    parts: HashMap<Attribute, Region>,
    names_seen: usize,
    names_missed: BTreeSet<usize>,
}

impl Region {
    fn of(members: Vec<Entry>) -> Self {
        Self {
            shuffled: members.clone(),
            members,
            ..Self::default()
        }
    }

    fn add(&mut self, entry: Entry, site: &Site) {
        self.members.push(entry);
        self.shuffled.push(entry);
        self.parts.clear();
        for Attribute { name, .. } in &site.0 {
            self.names_missed.extend(self.names_seen..*name);
            self.names_seen = self.names_seen.max(name + 1);
        }
    }

    fn part(&mut self, attribute: Attribute, catalog: &Catalog) -> &mut Self {
        let members = &self.members;
        let missed = self.names_missed.contains(&attribute.name);
        self.parts.entry(attribute).or_insert_with(|| {
            let matching = members.iter().filter(|entry| {
                !missed && catalog.site(**entry).value(attribute.name) == Some(attribute.value)
            });
            Self::of(matching.copied().collect())
        })
    }
}

struct Search<'a, H> {
    catalog: &'a mut Catalog,
    host: &'a H,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Addition {
    count: usize,
    start: usize,
}

impl<H: Host> Search<'_, H> {
    fn select(
        &mut self,
        policy: &Policy,
        region: &mut Region,
        chosen: &[Entry],
    ) -> Option<Vec<Entry>> {
        match policy {
            Policy::One => self.select_one(region, chosen),
            Policy::Across(across) => self.select_across(across, region, chosen),
            Policy::All(policies) => self.select_all(policies, region, chosen),
        }
    }

    fn select_one(&self, region: &Region, chosen: &[Entry]) -> Option<Vec<Entry>> {
        match (chosen, region.members.as_slice()) {
            ([], []) => None,
            ([], members) => {
                let drawn = self.host.between(0..members.len() as i64);
                Some(vec![members[drawn as usize]])
            }
            _ => Some(Vec::new()),
        }
    }

    fn select_all(
        &mut self,
        policies: &[Policy],
        region: &mut Region,
        chosen: &[Entry],
    ) -> Option<Vec<Entry>> {
        policies
            .iter()
            .try_fold(chosen.to_vec(), |mut entries, policy| {
                let added = self.select(policy, region, &entries)?;
                entries.extend(added);
                Some(entries)
            })
            .map(|entries| entries[chosen.len()..].to_vec())
    }

    fn select_across(
        &mut self,
        across: &Across,
        region: &mut Region,
        chosen: &[Entry],
    ) -> Option<Vec<Entry>> {
        let name = self.catalog.names.of(&across.attribute);
        let mut covered = BTreeSet::new();
        let mut found = 0;
        let mut extra = Vec::new();
        let mut additions = Vec::new();
        let mut waiting = chosen.iter();
        while let Some(entry) = waiting.next().filter(|_| found < across.count) {
            let unseen = self.uncovered(*entry, name, &covered);
            if let Some(value) = unseen
                && let Some(added) = self.select_within(across, region, name, value, chosen)
            {
                match added.len() {
                    0 => found += 1,
                    count => additions.push(Addition {
                        count,
                        start: extra.len(),
                    }),
                }
                extra.extend(added);
                covered.insert(value);
            }
        }
        additions.sort();
        additions.truncate(across.count - found);
        found += additions.len();
        let mut results: Vec<_> = additions
            .iter()
            .flat_map(|addition| &extra[addition.start..addition.start + addition.count])
            .copied()
            .collect();
        let mut remaining = region.members.len();
        while remaining > 0 && found < across.count {
            let drawn = self.host.between(0..remaining as i64) as usize;
            let unseen = self.uncovered(region.shuffled[drawn], name, &covered);
            if let Some(value) = unseen
                && let Some(added) = self.select_within(across, region, name, value, &[])
            {
                found += 1;
                results.extend(added);
                covered.insert(value);
            }
            remaining -= 1;
            if found < across.count {
                region.shuffled.swap(drawn, remaining);
            }
        }
        (found == across.count).then_some(results)
    }

    fn uncovered(&self, entry: Entry, name: usize, covered: &BTreeSet<usize>) -> Option<usize> {
        self.catalog
            .site(entry)
            .value(name)
            .filter(|value| !covered.contains(value))
    }

    fn select_within(
        &mut self,
        across: &Across,
        region: &mut Region,
        name: usize,
        value: usize,
        chosen: &[Entry],
    ) -> Option<Vec<Entry>> {
        let part = region.part(Attribute { name, value }, self.catalog);
        match part.members.len() {
            0 => None,
            _ => self.select(&across.each, part, chosen),
        }
    }
}

#[derive(Default)]
pub struct Atlas {
    catalog: Catalog,
    whole: Region,
}

impl Atlas {
    pub fn add(&mut self, locality: &Locality) -> Entry {
        let entry = self.catalog.add(locality);
        self.whole.add(entry, self.catalog.site(entry));
        entry
    }

    pub fn select(
        &mut self,
        policy: &Policy,
        host: &impl Host,
        chosen: &[Entry],
    ) -> Option<Vec<Entry>> {
        let mut search = Search {
            catalog: &mut self.catalog,
            host,
        };
        search.select(policy, &mut self.whole, chosen)
    }

    pub fn satisfies(&mut self, policy: &Policy, host: &impl Host, chosen: &[Entry]) -> bool {
        self.select(policy, host, chosen)
            .is_some_and(|added| added.is_empty())
    }
}
