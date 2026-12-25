use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use crustacean_runtime::{
    event::{Event, Reporter},
    host::{Host, Setting},
};

use crate::{
    chance::{Judgement, index_below, judgement, shuffle},
    locality::{Locality, ZONE},
    policy::{Policy, Shape, Spread},
    refusal::Refusal,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct Tag(usize);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct Entry(usize);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Effort {
    pub selections: usize,
    pub generations: usize,
}

#[derive(Debug, Default)]
struct Column(Vec<Option<Tag>>);

impl Column {
    fn tag(&self, entry: Entry) -> Option<Tag> {
        self.0.get(entry.0).copied().flatten()
    }

    fn put(&mut self, entry: Entry, tag: Tag) {
        self.0.resize(entry.0, None);
        self.0.push(Some(tag));
    }
}

#[derive(Debug, Default)]
struct Table<'a> {
    tags: HashMap<&'a [u8], Tag>,
    columns: BTreeMap<&'a [u8], Column>,
}

impl<'a> Table<'a> {
    fn add(&mut self, entry: Entry, locality: &Locality<'a>) {
        locality.attributes().iter().for_each(|attribute| {
            let next = Tag(self.tags.len());
            let tag = *self.tags.entry(attribute.tag()).or_insert(next);
            self.columns
                .entry(attribute.name)
                .or_default()
                .put(entry, tag);
        });
    }

    fn tag(&self, entry: Entry, attribute: &[u8]) -> Option<Tag> {
        self.columns.get(attribute)?.tag(entry)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Slice<'p> {
    attribute: &'p [u8],
    tag: Tag,
}

#[derive(Debug, Default)]
struct Pool<'p> {
    entries: Vec<Entry>,
    deck: Vec<Entry>,
    parts: BTreeMap<Slice<'p>, Pool<'p>>,
}

impl<'p> Pool<'p> {
    fn add(&mut self, entry: Entry) {
        self.entries.push(entry);
        self.deck.push(entry);
        self.parts.clear();
    }

    fn select(
        &mut self,
        policy: &'p Policy,
        table: &Table,
        already: &[Entry],
        host: &impl Host,
    ) -> Option<Vec<Entry>> {
        match policy {
            Policy::One if !already.is_empty() => Some(Vec::new()),
            Policy::One if self.entries.is_empty() => None,
            Policy::One => Some(vec![self.entries[index_below(host, self.entries.len())]]),
            Policy::Across(spread) => self.select_across(spread, table, already, host),
            Policy::Every(policies) => {
                let mut chosen = already.to_vec();
                let satisfied = policies.iter().all(|policy| {
                    let additions = self.select(policy, table, &chosen, host);
                    let selected = additions.is_some();
                    chosen.extend(additions.into_iter().flatten());
                    selected
                });
                satisfied.then(|| chosen.split_off(already.len()))
            }
        }
    }

    fn select_across(
        &mut self,
        spread: &'p Spread,
        table: &Table,
        already: &[Entry],
        host: &impl Host,
    ) -> Option<Vec<Entry>> {
        let attribute = spread.attribute.as_slice();
        let mut used = BTreeSet::new();
        let mut covered = 0;
        let mut offers: Vec<Vec<Entry>> = Vec::new();
        let mut tags = already
            .iter()
            .filter_map(|entry| table.tag(*entry, attribute));
        while covered < spread.count
            && let Some(tag) = tags.next()
        {
            let slice = Slice { attribute, tag };
            let additions = self.select_unused(slice, &used, &spread.within, table, already, host);
            if let Some(additions) = additions {
                used.insert(tag);
                match additions.is_empty() {
                    true => covered += 1,
                    false => offers.push(additions),
                }
            }
        }
        offers.sort_by_key(Vec::len);
        let accepted = offers.len().min(spread.count.saturating_sub(covered));
        covered += accepted;
        let mut chosen: Vec<Entry> = offers.into_iter().take(accepted).flatten().collect();
        let mut left = self.deck.len();
        while covered < spread.count && left > 0 {
            let position = index_below(host, left);
            left -= 1;
            let additions = table.tag(self.deck[position], attribute).and_then(|tag| {
                let slice = Slice { attribute, tag };
                let additions =
                    self.select_unused(slice, &used, &spread.within, table, &[], host)?;
                used.insert(tag);
                Some(additions)
            });
            covered += usize::from(additions.is_some());
            chosen.extend(additions.into_iter().flatten());
            if covered < spread.count {
                self.deck.swap(position, left);
            }
        }
        (covered >= spread.count).then_some(chosen)
    }

    fn select_unused(
        &mut self,
        slice: Slice<'p>,
        used: &BTreeSet<Tag>,
        policy: &'p Policy,
        table: &Table,
        already: &[Entry],
        host: &impl Host,
    ) -> Option<Vec<Entry>> {
        let part = (!used.contains(&slice.tag)).then(|| self.part(slice, table))?;
        (!part.entries.is_empty())
            .then(|| part.select(policy, table, already, host))
            .flatten()
    }

    fn part(&mut self, slice: Slice<'p>, table: &Table) -> &mut Self {
        let entries = &self.entries;
        self.parts.entry(slice).or_insert_with(|| {
            let matches = |entry: &Entry| table.tag(*entry, slice.attribute) == Some(slice.tag);
            entries.iter().copied().filter(matches).collect()
        })
    }

    fn draw_others(&mut self, count: usize, chosen: &mut Vec<Entry>, host: &impl Host) -> bool {
        let mut left = self.deck.len();
        (0..count).all(|drawn| {
            let fresh = (count - drawn <= left)
                .then(|| self.draw_other(&mut left, chosen, host))
                .flatten();
            chosen.extend(fresh);
            fresh.is_some()
        })
    }

    fn draw_other(
        &mut self,
        left: &mut usize,
        chosen: &[Entry],
        host: &impl Host,
    ) -> Option<Entry> {
        let mut fresh = None;
        while fresh.is_none() && *left > 0 {
            let position = index_below(host, *left);
            *left -= 1;
            self.deck.swap(position, *left);
            fresh = Some(self.deck[*left]).filter(|entry| !chosen.contains(entry));
        }
        fresh
    }

    fn rate(
        &mut self,
        policy: &'p Policy,
        table: &Table,
        selections: usize,
        host: &impl Host,
    ) -> Option<f64> {
        let mut known = HashSet::new();
        let mut appearances: HashMap<Entry, u32> = HashMap::new();
        let satisfied = (0..selections).all(|_| {
            let selected = self.select(policy, table, &[], host);
            let satisfied = selected.is_some();
            if let Some(team) = selected
                && known.insert(sorted(&team))
            {
                team.iter()
                    .for_each(|entry| *appearances.entry(*entry).or_default() += 1);
            }
            satisfied
        });
        let most = appearances.values().max().copied().unwrap_or(0);
        satisfied.then(|| f64::from(most) / known.len() as f64)
    }
}

impl FromIterator<Entry> for Pool<'_> {
    fn from_iter<I: IntoIterator<Item = Entry>>(entries: I) -> Self {
        let entries: Vec<Entry> = entries.into_iter().collect();
        Self {
            deck: entries.clone(),
            entries,
            parts: BTreeMap::new(),
        }
    }
}

fn sorted(team: &[Entry]) -> Vec<Entry> {
    let mut members = team.to_vec();
    members.sort_unstable();
    members.dedup();
    members
}

struct Generation {
    team: Vec<Entry>,
    rating: f64,
}

#[derive(Debug)]
pub struct Candidates<'p, 'a, T> {
    items: Vec<T>,
    table: Table<'a>,
    pool: Pool<'p>,
}

impl<'p, 'a, T: Copy> Candidates<'p, 'a, T> {
    pub fn add(&mut self, item: T, locality: &Locality<'a>) {
        let entry = Entry(self.items.len());
        self.items.push(item);
        self.table.add(entry, locality);
        self.pool.add(entry);
    }

    pub fn select(&mut self, policy: &'p Policy, host: &impl Host) -> Option<Vec<T>> {
        let team = self.pool.select(policy, &self.table, &[], host)?;
        Some(self.members(&team))
    }

    pub fn select_diverse(
        &mut self,
        policy: &'p Policy,
        count: usize,
        effort: Effort,
        host: &impl Host,
    ) -> Result<Vec<T>, Refusal> {
        let team = match policy.shape() {
            Shape::Anywhere => {
                shuffle(host, &mut self.pool.deck);
                self.pool.deck.iter().copied().take(count).collect()
            }
            Shape::AcrossZones(zones) => {
                self.checked_round_robin(policy, zones, count, effort, host)?
            }
            Shape::AcrossFields { .. } | Shape::Irregular => self
                .best_generation(policy, count, effort, host)
                .ok_or_else(|| Refusal::contradiction("some generation satisfies the policy"))?,
        };
        Ok(self.members(&team))
    }

    fn checked_round_robin(
        &mut self,
        policy: &'p Policy,
        zones: usize,
        count: usize,
        effort: Effort,
        host: &impl Host,
    ) -> Result<Vec<Entry>, Refusal> {
        let team = self
            .round_robin(zones, count, host)
            .ok_or_else(|| Refusal::contradiction("enough zones are available"))?;
        let reference = match host.setting() {
            Setting::Real => Some(team.clone()),
            Setting::Simulated => self.best_generation(policy, count, effort, host),
        };
        match reference {
            Some(reference) if self.crowding(&team) > self.crowding(&reference) => Err(
                Refusal::contradiction("the team is spread as well as the reference"),
            ),
            Some(_) => Ok(team),
            None => {
                let event = Event::error(c"FBPSMissmatch").by(Reporter::Nobody);
                host.report(event.detail(c"Policy", policy.to_string()));
                Ok(team)
            }
        }
    }

    fn round_robin(&self, zones: usize, count: usize, host: &impl Host) -> Option<Vec<Entry>> {
        let mut groups: BTreeMap<Tag, Vec<Entry>> = BTreeMap::new();
        self.pool.deck.iter().for_each(|entry| {
            if let Some(tag) = self.table.tag(*entry, ZONE) {
                groups.entry(tag).or_default().push(*entry);
            }
        });
        let mut hands = vec![Vec::new(); groups.len()];
        hands.extend(groups.into_values());
        let satisfiable = hands.len() >= 2 * zones;
        satisfiable.then(|| {
            shuffle(host, &mut hands);
            let turns = hands.iter().map(Vec::len).max().unwrap_or(0);
            let hands = &hands;
            (0..turns)
                .flat_map(|turn| {
                    hands
                        .iter()
                        .filter_map(move |hand| hand.iter().rev().nth(turn))
                })
                .copied()
                .take(count.max(zones))
                .collect()
        })
    }

    fn best_generation(
        &mut self,
        policy: &'p Policy,
        count: usize,
        effort: Effort,
        host: &impl Host,
    ) -> Option<Vec<Entry>> {
        let mut best: Option<Generation> = None;
        let satisfied = (0..effort.generations).all(|_| {
            let generation = self.generation(policy, count, effort, host);
            let satisfied = generation.is_some();
            best = match (best.take(), generation) {
                (Some(best), Some(next)) => Some(match judgement(host) {
                    Judgement::Sound if next.rating < best.rating => next,
                    Judgement::Perverse if next.rating > best.rating => next,
                    Judgement::Sound | Judgement::Perverse => best,
                }),
                (best, next) => best.or(next),
            };
            satisfied
        });
        satisfied.then(|| best.map_or_else(Vec::new, |best| best.team))
    }

    fn generation(
        &mut self,
        policy: &'p Policy,
        count: usize,
        effort: Effort,
        host: &impl Host,
    ) -> Option<Generation> {
        let mut team = self.pool.select(policy, &self.table, &[], host)?;
        let missing = count.saturating_sub(team.len());
        let complete = self.pool.draw_others(missing, &mut team, host);
        complete.then(|| {
            let mut trial: Pool = team.iter().copied().collect();
            let rating = trial
                .rate(policy, &self.table, effort.selections, host)
                .expect("a team that follows the policy can be selected from again");
            Generation { team, rating }
        })
    }

    fn crowding(&self, team: &[Entry]) -> usize {
        let mut zones: BTreeMap<Tag, usize> = BTreeMap::new();
        team.iter()
            .filter_map(|entry| self.table.tag(*entry, ZONE))
            .for_each(|tag| *zones.entry(tag).or_default() += 1);
        zones.into_values().max().unwrap_or(0)
    }

    fn members(&self, team: &[Entry]) -> Vec<T> {
        team.iter().map(|entry| self.items[entry.0]).collect()
    }
}

impl<T> Default for Candidates<'_, '_, T> {
    fn default() -> Self {
        Self {
            items: Vec::new(),
            table: Table::default(),
            pool: Pool::default(),
        }
    }
}
