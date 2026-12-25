mod bench;

use std::ops::Range;

use bench::Dice;
use bytes::Bytes;
use crustacean_backup::file::shards::{Board, Coverage, LAST, Shards};
use crustacean_core::key::KeyRange;

const KEYS: u64 = 40;

fn key(place: u64) -> Bytes {
    match place {
        0 => Bytes::new(),
        KEYS => Bytes::from_static(LAST),
        _ => Bytes::from(format!("{place:03}")),
    }
}

fn keys(places: &Range<u64>) -> KeyRange {
    KeyRange::new(key(places.start), key(places.end)).unwrap()
}

fn some_range(dice: &Dice) -> Range<u64> {
    let start = dice.below(KEYS);
    start..start + 1 + dice.below(KEYS - start)
}

fn runs(cells: &[Coverage]) -> Vec<Range<u64>> {
    let starts = (0..cells.len()).filter(|&at| at == 0 || cells[at] != cells[at - 1]);
    let starts: Vec<u64> = starts.map(|at| at as u64).collect();
    let ends = starts.iter().skip(1).copied().chain([KEYS]);
    starts
        .iter()
        .copied()
        .zip(ends)
        .map(|(a, b)| a..b)
        .collect()
}

#[test]
fn the_board_agrees_with_a_plain_list_of_cells() {
    (0..300).for_each(|seed| {
        let dice = Dice::seeded(seed);
        let mut cells = vec![Coverage::Pending(0); KEYS as usize];
        let mut shards = Shards::default();
        (1..KEYS)
            .filter(|_| dice.one_in(2))
            .enumerate()
            .for_each(|(index, place)| {
                shards.split(key(place));
                cells[place as usize..].fill(Coverage::Pending(index as u64 + 1));
            });
        (0..dice.below(6)).for_each(|_| {
            let places = some_range(&dice);
            shards
                .within(&keys(&places))
                .for_each(|coverage| *coverage = Coverage::Done);
            cells[places.start as usize..places.end as usize].fill(Coverage::Done);
        });
        (0..dice.below(4)).for_each(|_| {
            let places = some_range(&dice);
            shards.skip(&keys(&places));
            cells[places.start as usize..places.end as usize].fill(Coverage::Skipped);
        });
        let mut board = Board::from(shards);
        let mut pending = true;
        while pending {
            let runs = runs(&cells);
            assert_eq!(board.size(), runs.len(), "seed {seed}");
            let place = dice.below(runs.len() as u64) as usize;
            let next = runs[place..]
                .iter()
                .find(|run| matches!(cells[run.start as usize], Coverage::Pending(_)));
            assert_eq!(
                board.take_from(place).unwrap(),
                next.map(keys),
                "seed {seed}"
            );
            next.into_iter().for_each(|run| {
                cells[run.start as usize..run.end as usize].fill(Coverage::Done);
            });
            pending = cells
                .iter()
                .any(|cell| matches!(cell, Coverage::Pending(_)));
        }
    });
}
