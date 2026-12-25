use std::collections::BTreeMap;

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_shard_movement::{
    identity::Id,
    partition::span,
    queue::whole,
    region_map::{Boundary, RegionMap, Rewrite, Rows, uniform},
};

use crate::dice::Dice;

const PLACES: usize = 12;

struct Table(BTreeMap<Bytes, Bytes>);

impl Table {
    fn holding(map: &RegionMap, value: &Bytes) -> Self {
        let neighbours = [
            (Bytes::from_static(b"\xff/a"), Bytes::from_static(b"left")),
            (Bytes::from_static(b"\xff/z"), Bytes::from_static(b"right")),
        ];
        let ends = [
            (map.place(whole().begin()), value.clone()),
            (map.place(whole().end()), Bytes::new()),
        ];
        Self(neighbours.into_iter().chain(ends).collect())
    }

    fn row((key, value): (&Bytes, &Bytes)) -> Boundary {
        Boundary {
            key: key.clone(),
            value: value.clone(),
        }
    }

    fn below(&self, key: &Bytes) -> Option<Boundary> {
        self.0.range(..key.clone()).next_back().map(Self::row)
    }

    fn at_or_below(&self, key: &Bytes) -> Option<Boundary> {
        self.0.range(..=key.clone()).next_back().map(Self::row)
    }

    fn above(&self, key: &Bytes) -> Option<Boundary> {
        self.0
            .range(key.clone()..)
            .find(|row| row.0 > key)
            .map(Self::row)
    }

    fn read(&self, located: &KeyRange, limit: usize) -> Rows {
        let last = self.above(located.end()).map(|row| row.key);
        let first = self.at_or_below(located.begin()).map(|row| row.key);
        let first = first.unwrap_or_else(|| located.begin().clone());
        let rows: Vec<Boundary> = self
            .0
            .range(first..)
            .take_while(|row| Some(row.0) != last.as_ref())
            .map(Self::row)
            .collect();
        match rows.len() > limit {
            true => Rows::Limited(rows[..limit].to_vec()),
            false => Rows::Complete(rows),
        }
    }

    fn assign(&mut self, map: &RegionMap, keys: &KeyRange, pieces: &[Boundary]) -> Rewrite {
        let located = map.locate(keys);
        let before = self.below(located.begin());
        let end = located.end();
        let after = [self.at_or_below(end), self.above(end)];
        let around = map.surroundings(
            keys,
            &Rows::Complete(before.into_iter().collect()),
            &Rows::Complete(after.into_iter().flatten().collect()),
        );
        let rewrite = map.rewrite(keys, &whole(), pieces, &around);
        self.0.retain(|key, _| !rewrite.cleared.contains(key));
        rewrite.boundaries.iter().for_each(|boundary| {
            self.0.insert(boundary.key.clone(), boundary.value.clone());
        });
        rewrite
    }
}

fn place(number: usize) -> Bytes {
    match number {
        0 => Bytes::new(),
        PLACES => whole().end().clone(),
        _ => Bytes::copy_from_slice(&[number as u8]),
    }
}

fn value(number: u64) -> Bytes {
    match number {
        0 => Bytes::new(),
        _ => Bytes::from(number.to_string()),
    }
}

fn check(table: &Table, map: &RegionMap, model: &[Bytes]) {
    let regions = map.regions(&whole(), &table.read(&map.locate(&whole()), usize::MAX));
    let told: Vec<Bytes> = (0..PLACES)
        .map(|number| {
            let holding = regions
                .iter()
                .find(|region| region.keys.contains(&place(number)));
            holding.expect("the map is complete").value.clone()
        })
        .collect();
    assert_eq!(told, model);
    assert!(
        regions
            .windows(2)
            .all(|pair| pair[0].value != pair[1].value),
        "equal neighbours are joined"
    );
    assert_eq!(table.0.get(&Bytes::from_static(b"\xff/a")).unwrap(), "left");
    assert_eq!(
        table.0.get(&Bytes::from_static(b"\xff/z")).unwrap(),
        "right"
    );
}

#[test]
fn assignments_keep_the_map_joined() {
    (1..=300).for_each(|seed| {
        let dice = Dice::seeded(seed);
        let map = RegionMap::server_keys(Id([7, 9]));
        let mut table = Table::holding(&map, &value(1));
        let mut model = vec![value(1); PLACES];
        (0..60).for_each(|_| {
            let begin = dice.below(PLACES as u64) as usize;
            let end = begin + 1 + dice.below((PLACES - begin) as u64) as usize;
            let cut = begin + dice.below((end - begin) as u64) as usize;
            let (first, second) = (value(dice.below(3)), value(dice.below(3)));
            let mut pieces = uniform(&span(&place(begin), &place(end)), first.clone());
            pieces.push(Boundary {
                key: place(cut),
                value: second.clone(),
            });
            let pieces = &pieces[usize::from(cut == begin)..];
            let rewrite = table.assign(&map, &span(&place(begin), &place(end)), pieces);
            assert!(rewrite.cleared.contains(&map.place(&place(begin))));
            model[begin..cut].fill(first);
            model[cut..end].fill(second);
            check(&table, &map, &model);
        });
    });
}

#[test]
fn limited_reads_resume_where_they_stopped() {
    (1..=100).for_each(|seed| {
        let dice = Dice::seeded(seed);
        let map = RegionMap::key_servers();
        let mut table = Table::holding(&map, &value(1));
        (0..PLACES).for_each(|number| {
            let keys = span(&place(number), &place(number + 1));
            table.assign(&map, &keys, &uniform(&keys, value(dice.below(9))));
        });
        let all = map.regions(&whole(), &table.read(&map.locate(&whole()), usize::MAX));
        let limit = 2 + dice.below(4) as usize;
        let mut found = Vec::new();
        let mut rest = whole();
        while !rest.is_empty() {
            let regions = map.regions(&rest, &table.read(&map.locate(&rest), limit));
            let reached = regions.last().expect("a read makes progress").keys.end();
            rest = whole().since(reached);
            found.extend(regions);
        }
        assert_eq!(found, all);
    });
}
