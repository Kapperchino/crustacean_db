use std::collections::HashSet;

use crustacean_commit_proxy::assembly::{Assembly, Part, Place, Progress};
use fastrand::Rng;

fn place(sequence: i64, parts: i64) -> Place {
    match sequence + 1 == parts {
        true => Place::Last,
        false => Place::Within,
    }
}

#[test]
fn a_store_is_whole_exactly_once_whatever_the_order() {
    let mut rng = Rng::with_seed(17);
    for _ in 0..500 {
        let parts = rng.i64(1..12);
        let mut deliveries: Vec<i64> = (0..parts)
            .chain((0..rng.usize(0..20)).map(|_| rng.i64(0..parts)))
            .collect();
        rng.shuffle(&mut deliveries);
        let mut assembly = Assembly::default();
        let mut seen = HashSet::new();
        for sequence in deliveries {
            let fresh = seen.insert(sequence);
            let progress = match seen.len() as i64 == parts {
                true => Progress::Whole,
                false => Progress::Partial,
            };
            let expected = match fresh {
                true => Part::New(progress),
                false => Part::Repeated(progress),
            };
            assert_eq!(assembly.receive(sequence, place(sequence, parts)), expected);
        }
    }
}

#[test]
fn the_last_part_does_not_complete_a_store_with_gaps() {
    let mut assembly = Assembly::default();
    assert_eq!(
        assembly.receive(2, Place::Last),
        Part::New(Progress::Partial)
    );
    assert_eq!(
        assembly.receive(0, Place::Within),
        Part::New(Progress::Partial)
    );
    assert_eq!(
        assembly.receive(0, Place::Within),
        Part::Repeated(Progress::Partial)
    );
    assert_eq!(
        assembly.receive(1, Place::Within),
        Part::New(Progress::Whole)
    );
}
