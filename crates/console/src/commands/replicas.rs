use std::cmp::Ordering;

use bytes::Bytes;
use crustacean_backup::database::{Privilege, Row, Rows, Transaction};
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{fault::Fault, host::Host, priority::Priority};
use futures::future::{join_all, try_join_all};

use crate::{
    commands::attempts::attempt,
    desk::{Desk, Place, Shard, Store, Verdict},
    text::{printable, printable_range},
};

const PATIENCE: f64 = 1.0;
const LOCATION_USAGE: &str = "getlocation <KEY> [<KEY2>]\n\
    fetch the storage server address for a given key or range.\n\
    Displays the addresses of storage servers, or `not found' if location is not found.";
const VALUES_USAGE: &str = "getall <KEY>\n\
    fetch values from all storage servers that have the given key.\n\
    Displays the value and the addresses of storage servers, or `not found' if key is not found.";
const CHECK_USAGE: &str = "checkall [<KEY> <KEY2>] (all)\n\
    Check inconsistency of the input range by comparing all replicas and print any corruptions.\n\
    The default behavior is to stop on the first subrange where corruption is found\n\
    `all` is optional. When `all` is appended, the checker does not stop until all subranges have checked.\n\
    Note this is intended to check a small range of keys, not the entire database (consider consistencycheck for that purpose).\n";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Thoroughness {
    FirstDifference,
    EveryDifference,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Agreement {
    Same,
    Different,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Position {
    current: usize,
    reference: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Finding {
    Equal,
    Mismatched(Bytes),
    OnlyCurrent(Bytes),
    OnlyReference(Bytes),
}

struct Replica<'a> {
    machine: String,
    rows: &'a [Row],
}

struct Comparison<'a> {
    version: Version,
    limit: Option<&'a Bytes>,
    current: Replica<'a>,
    reference: Replica<'a>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Scope {
    first_end: Bytes,
    last_end: Bytes,
    is_partial: bool,
}

struct Checker<'a, D> {
    desk: &'a D,
    thoroughness: Thoroughness,
}

fn hexadecimal(key: &[u8]) -> String {
    key.iter().map(|byte| format!("\\x{byte:02x}")).collect()
}

fn machine(store: &Store) -> String {
    format!("{} {}", store.locality, store.address)
}

fn rows_of(rows: &Rows) -> &[Row] {
    match rows {
        Rows::Complete(rows) | Rows::Limited(rows) => rows,
    }
}

impl Agreement {
    fn and(self, other: Self) -> Self {
        match self {
            Self::Same => other,
            Self::Different => Self::Different,
        }
    }

    fn digit(self) -> i32 {
        i32::from(self == Self::Same)
    }
}

impl Position {
    fn past(self, finding: &Finding) -> Self {
        let (current, reference) = match finding {
            Finding::Equal | Finding::Mismatched(_) => (1, 1),
            Finding::OnlyCurrent(_) => (1, 0),
            Finding::OnlyReference(_) => (0, 1),
        };
        Self {
            current: self.current + current,
            reference: self.reference + reference,
        }
    }
}

impl Scope {
    fn of(pages: &[Rows]) -> Self {
        let ends = || {
            let ends = pages.iter().filter_map(|page| rows_of(page).last());
            ends.map(|row| row.key.clone())
        };
        let is_continued = |page: &Rows| matches!(page, Rows::Limited(rows) if !rows.is_empty());
        Self {
            first_end: ends().fold(Bytes::new(), |least, end| match least.is_empty() {
                true => end,
                false => least.min(end),
            }),
            last_end: ends().max().unwrap_or_default(),
            is_partial: pages.iter().any(is_continued),
        }
    }
}

impl Comparison<'_> {
    fn finding(&self, position: Position) -> Option<Finding> {
        let current = self.current.rows.get(position.current);
        let reference = self.reference.rows.get(position.reference);
        let is_beyond = |row: Option<&Row>| {
            row.zip(self.limit)
                .is_some_and(|(row, limit)| row.key >= *limit)
        };
        match (current, reference) {
            _ if is_beyond(reference) || is_beyond(current) => None,
            (None, None) => None,
            (Some(current), None) => Some(Finding::OnlyCurrent(current.key.clone())),
            (None, Some(reference)) => Some(Finding::OnlyReference(reference.key.clone())),
            (Some(current), Some(reference)) => Some(match current.key.cmp(&reference.key) {
                Ordering::Less => Finding::OnlyCurrent(current.key.clone()),
                Ordering::Greater => Finding::OnlyReference(reference.key.clone()),
                Ordering::Equal if current.value == reference.value => Finding::Equal,
                Ordering::Equal => Finding::Mismatched(current.key.clone()),
            }),
        }
    }

    fn findings(&self) -> impl Iterator<Item = (Position, Finding)> {
        let look = |position| Some((position, self.finding(position)?));
        std::iter::successors(look(Position::default()), move |(position, finding)| {
            look(position.past(finding))
        })
    }

    fn line(&self, position: Position, finding: &Finding) -> Option<String> {
        let (current, reference) = (&self.current.machine, &self.reference.machine);
        let (kind, key) = match finding {
            Finding::Equal => None,
            Finding::Mismatched(key) => {
                Some((format!("MismatchValue, {reference}(1), {current}(1)"), key))
            }
            Finding::OnlyCurrent(key) => {
                Some((format!("UniqueKey, {current}(1), {reference}(0)"), key))
            }
            Finding::OnlyReference(key) => {
                Some((format!("UniqueKey, {reference}(1), {current}(0)"), key))
            }
        }?;
        Some(format!(
            "Inconsistency: {kind}, CurrentIndex {}, ReferenceIndex {}, Version {}, Key {}\n",
            position.current,
            position.reference,
            self.version.0,
            hexadecimal(key)
        ))
    }

    fn lines(&self) -> Vec<String> {
        self.findings()
            .filter_map(|(position, finding)| self.line(position, &finding))
            .collect()
    }
}

async fn rest(desk: &impl Desk) -> Result<(), Fault> {
    desk.host().pause(PATIENCE, Priority::DEFAULT_DELAY).await
}

async fn shards(desk: &impl Desk, range: &KeyRange) -> Result<Vec<Shard>, Fault> {
    let mut shards = Vec::new();
    let mut begin = range.begin().clone();
    while begin < *range.end() {
        let left = KeyRange::new(begin.clone(), range.end().clone()).map_err(Fault::genuine)?;
        let found = desk.shards(&left).await?.unwrap_or_default();
        match found.last() {
            Some(last) => begin = last.range.end().clone(),
            None => rest(desk).await?,
        }
        shards.extend(found);
    }
    Ok(shards)
}

fn range(words: [&Bytes; 2]) -> Result<KeyRange, Fault> {
    let [begin, end] = words.map(Bytes::clone);
    KeyRange::new(begin, end).map_err(Fault::genuine)
}

async fn show_location(desk: &impl Desk, range: &KeyRange) -> Result<Verdict, Fault> {
    let shards = shards(desk, range).await?;
    shards.iter().for_each(|shard| {
        desk.tell(&format!("Key range: {}\n", printable_range(&shard.range)));
        let tell = |store: &Store| desk.tell(&format!("  {}\n", store.address));
        shard.stores.iter().for_each(tell);
    });
    Ok(Verdict::Done)
}

pub async fn locate(desk: &impl Desk, words: &[Bytes]) -> Result<Verdict, Fault> {
    match words {
        [_, key] => show_location(desk, &KeyRange::single(key.clone())).await,
        [_, begin, end] => show_location(desk, &range([begin, end])?).await,
        _ => {
            desk.tell(LOCATION_USAGE);
            Ok(Verdict::Failed)
        }
    }
}

async fn show_values(desk: &impl Desk, key: &Bytes, version: Version) -> Result<Verdict, Fault> {
    let name = printable(key);
    match desk.holders(key, version).await? {
        None => desk.tell(&format!("`{name}': location not found\n")),
        Some(holders) => {
            desk.tell(&format!("version is {}\n`{name}' is at:\n", version.0));
            let values = holders.iter().map(|holder| desk.held(holder, key, version));
            let values = try_join_all(values).await?;
            holders.iter().zip(values).for_each(|(holder, value)| {
                let value = value.map_or_else(|| "(not found)".into(), |value| printable(&value));
                desk.tell(&format!(" {} {value}\n", holder.address));
            });
        }
    }
    Ok(Verdict::Done)
}

pub async fn values(desk: &impl Desk, words: &[Bytes], version: Version) -> Result<Verdict, Fault> {
    match words {
        [_, key] => show_values(desk, key, version).await,
        _ => {
            desk.tell(VALUES_USAGE);
            Ok(Verdict::Failed)
        }
    }
}

impl<D: Desk> Checker<'_, D> {
    fn is_over(&self, agreement: Agreement) -> bool {
        (self.thoroughness, agreement) == (Thoroughness::FirstDifference, Agreement::Different)
    }

    fn compare(
        &self,
        stores: &[Store],
        pages: &[Rows],
        version: Version,
        scope: &Scope,
    ) -> Agreement {
        let machines: Vec<_> = stores.iter().map(machine).collect();
        let reference = machines.first().zip(pages.first());
        let agreements = reference.into_iter().flat_map(|(first, page)| {
            self.desk.tell(&format!(
                "CheckResult: servers: {}, reference server: {first}\n",
                machines.join("; ")
            ));
            let others = machines.iter().zip(pages).skip(1);
            others.map(move |(other, current)| match current == page {
                true => Agreement::Same,
                false => {
                    let comparison = Comparison {
                        version,
                        limit: scope.is_partial.then_some(&scope.first_end),
                        current: Replica {
                            machine: other.clone(),
                            rows: rows_of(current),
                        },
                        reference: Replica {
                            machine: first.clone(),
                            rows: rows_of(page),
                        },
                    };
                    let lines = comparison.lines();
                    lines.iter().for_each(|line| self.desk.tell(line));
                    Agreement::Different
                }
            })
        });
        agreements.fold(Agreement::Same, Agreement::and)
    }

    async fn read(
        &self,
        stores: &[Store],
        left: &KeyRange,
        version: Version,
    ) -> Result<Vec<Rows>, Fault> {
        let pages = stores
            .iter()
            .map(|store| self.desk.held_rows(store, left, version));
        let pages = join_all(pages).await.into_iter();
        let pages = pages.map(|page| {
            page.inspect_err(|fault| {
                let reason = self.desk.reason(*fault);
                self.desk.tell(&format!("checkResults error: {reason}\n"));
            })
        });
        pages.collect()
    }

    async fn check_part(
        &self,
        shard: &Shard,
        left: &KeyRange,
        round: usize,
        agreement: &mut Agreement,
    ) -> Result<Option<Bytes>, Fault> {
        let desk = self.desk;
        let version = attempt(desk, &[Privilege::LockAware], async |transaction| {
            transaction.read_version().await
        })
        .await?;
        let begin = hexadecimal(left.begin());
        desk.tell(&format!(
            "Round {round}: {begin} - {}\n",
            hexadecimal(left.end())
        ));
        let pages = self.read(&shard.stores, left, version).await?;
        let scope = Scope::of(&pages);
        let end = hexadecimal(&scope.first_end);
        let is_partial = i32::from(scope.is_partial);
        desk.tell(&format!(
            "Compare scope has been decided\n\tBeginKey: {begin}\n\tEndKey: {end}\n\tHasMore: {is_partial}\n"
        ));
        match scope.is_partial && *left.begin() == scope.first_end {
            _ if scope.first_end.is_empty() => Ok(None),
            true => {
                let stuck = range([left.begin(), &scope.last_end])?;
                desk.tell(&format!(
                    "Spawn new checkall for range {}\n",
                    printable_range(&stuck)
                ));
                *agreement = agreement.and(Box::pin(self.check(&stuck)).await?);
                Ok(Some(scope.last_end))
            }
            false => {
                let found = self.compare(&shard.stores, &pages, version, &scope);
                let is_thorough = i32::from(self.thoroughness == Thoroughness::EveryDifference);
                desk.tell(&format!(
                    "Result: compared {begin} - {end}\nallSame {}, hasMore {is_partial}, checkAll {is_thorough}\n",
                    found.digit()
                ));
                *agreement = agreement.and(found);
                Ok(scope.is_partial.then_some(scope.first_end))
            }
        }
    }

    async fn check_shard(
        &self,
        shard: &Shard,
        part: &KeyRange,
        agreement: &mut Agreement,
    ) -> Result<(), Fault> {
        self.desk
            .tell(&format!("Key range to check: {}\n", printable_range(part)));
        let tell = |store: &Store| self.desk.tell(&format!("\t{}\n", store.address));
        shard.stores.iter().for_each(tell);
        let mut next = Some(part.begin().clone());
        let mut round = 0;
        while let Some(begin) = next {
            let left = range([&begin, part.end()])?;
            let reached = self.check_part(shard, &left, round, agreement).await?;
            next = reached.filter(|_| !self.is_over(*agreement));
            round += 1;
        }
        Ok(())
    }

    async fn pass(&self, wanted: &KeyRange, agreement: &mut Agreement) -> Result<(), Fault> {
        self.desk.tell(&format!(
            "Start checking for range: {}\n",
            printable_range(wanted)
        ));
        let shards = shards(self.desk, wanted).await?;
        let mut shards = shards.iter().filter(|shard| shard.range.intersects(wanted));
        while let Some(shard) = shards.next().filter(|_| !self.is_over(*agreement)) {
            let part = shard.range.since(wanted.begin()).until(wanted.end());
            self.check_shard(shard, &part, agreement).await?;
        }
        Ok(())
    }

    async fn check(&self, wanted: &KeyRange) -> Result<Agreement, Fault> {
        let transaction = self.desk.begin(Place::Cluster);
        let mut agreement = Agreement::Same;
        let mut settled = None;
        while settled.is_none() {
            match self.pass(wanted, &mut agreement).await {
                Ok(()) => settled = Some(agreement),
                Err(fault) => {
                    let reason = self.desk.reason(fault);
                    self.desk.tell(&format!("Error: {reason}"));
                    transaction.recover(fault).await?;
                    self.desk.tell(", retrying in 1s...\n");
                    rest(self.desk).await?;
                }
            }
        }
        settled.ok_or_else(|| Fault::violated("a check is settled"))
    }
}

async fn show_agreement(
    desk: &impl Desk,
    wanted: &KeyRange,
    thoroughness: Thoroughness,
) -> Result<Verdict, Fault> {
    match wanted.is_empty() {
        true => {
            desk.tell(&format!(
                "Input empty range: {}.\nImmediately exit.\n",
                printable_range(wanted)
            ));
            Ok(Verdict::Failed)
        }
        false => {
            let agreement = Checker { desk, thoroughness }.check(wanted).await?;
            desk.tell(&format!(
                "Checking complete. AllSame: {}\n",
                agreement.digit()
            ));
            Ok(Verdict::Done)
        }
    }
}

pub async fn check(desk: &impl Desk, words: &[Bytes]) -> Result<Verdict, Fault> {
    match words {
        [_, begin, end] => {
            show_agreement(desk, &range([begin, end])?, Thoroughness::FirstDifference).await
        }
        [_, begin, end, all] if all == "all" => {
            show_agreement(desk, &range([begin, end])?, Thoroughness::EveryDifference).await
        }
        _ => {
            desk.tell(CHECK_USAGE);
            Ok(Verdict::Failed)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows(pairs: &[(&'static str, &'static str)]) -> Vec<Row> {
        let row = |(key, value): &(&'static str, &'static str)| Row {
            key: Bytes::from_static(key.as_bytes()),
            value: Bytes::from_static(value.as_bytes()),
        };
        pairs.iter().map(row).collect()
    }

    fn lines(current: &[Row], reference: &[Row], limit: Option<&Bytes>) -> Vec<String> {
        let replica = |name: &str, rows| Replica {
            machine: name.into(),
            rows,
        };
        Comparison {
            version: Version(7),
            limit,
            current: Replica {
                rows: current,
                ..replica("current", &[])
            },
            reference: Replica {
                rows: reference,
                ..replica("reference", &[])
            },
        }
        .lines()
    }

    #[test]
    fn every_difference_is_named_with_its_holder() {
        let current = rows(&[("a", "1"), ("b", "2"), ("d", "4")]);
        let reference = rows(&[("b", "3"), ("c", "5"), ("d", "4"), ("e", "6")]);
        let line = |kind: &str, current, reference, key| {
            format!(
                "Inconsistency: {kind}, CurrentIndex {current}, ReferenceIndex {reference}, Version 7, Key \\x{key}\n"
            )
        };
        assert_eq!(
            lines(&current, &reference, None),
            [
                line("UniqueKey, current(1), reference(0)", 0, 0, "61"),
                line("MismatchValue, reference(1), current(1)", 1, 0, "62"),
                line("UniqueKey, reference(1), current(0)", 2, 1, "63"),
                line("UniqueKey, reference(1), current(0)", 3, 3, "65"),
            ]
        );
    }

    #[test]
    fn keys_from_the_limit_on_wait_for_the_next_round() {
        let current = rows(&[("a", "1"), ("c", "2")]);
        let reference = rows(&[("a", "1"), ("b", "2")]);
        let limit = Bytes::from_static(b"b");
        assert!(lines(&current, &reference, Some(&limit)).is_empty());
    }

    #[test]
    fn a_scope_ends_at_the_least_last_key() {
        let pages = [
            Rows::Limited(rows(&[("a", "1"), ("c", "2")])),
            Rows::Complete(rows(&[("a", "1"), ("b", "2")])),
            Rows::Limited(rows(&[])),
        ];
        let scope = Scope::of(&pages);
        assert_eq!(
            (&scope.first_end[..], &scope.last_end[..]),
            (&b"b"[..], &b"c"[..])
        );
        assert!(scope.is_partial);
        assert!(!Scope::of(&pages[1..]).is_partial);
    }
}
