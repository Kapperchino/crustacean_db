mod dice;

use std::collections::BTreeMap;

use crustacean_core::tag::{Locality, Tag};
use crustacean_log_system::{
    frame::Frame,
    regions::{Regions, Resident},
    takeover::Site,
};
use dice::Dice;

const NOWHERE: i8 = Locality::INVALID.0;

#[derive(Clone, Copy)]
struct Tally {
    locality: i8,
    count: i64,
}

const NONE: Tally = Tally {
    locality: NOWHERE,
    count: -1,
};

fn as_foundationdb_does(logs: &[Resident]) -> Regions {
    let mut counts = [BTreeMap::new(), BTreeMap::new()];
    logs.iter()
        .filter(|log| log.locality.0 >= 0)
        .for_each(|log| {
            *counts[usize::from(log.site == Site::Elsewhere)]
                .entry(log.locality.0)
                .or_insert(0) += 1;
        });
    let tallies = |side: usize| {
        let counts = counts[side].iter();
        counts.map(|(&locality, &count)| Tally { locality, count })
    };
    let best = tallies(0).fold(NONE, |best, tally| match tally.count > best.count {
        true => tally,
        false => best,
    });
    let others = tallies(1).filter(|tally| tally.locality != best.locality);
    let [second, third] = others.fold([NONE, NONE], |[second, third], tally| {
        match (tally.count > second.count, tally.count > third.count) {
            (true, _) => [tally, second],
            (false, true) => [second, tally],
            (false, false) => [second, third],
        }
    });
    let (primary, remote) = match best.locality {
        NOWHERE => (second, third),
        _ => (best, second),
    };
    Regions {
        primary: Locality(primary.locality),
        remote: Locality(remote.locality),
    }
}

#[test]
fn the_home_region_is_the_one_with_most_logs_here() {
    (0..20_000).for_each(|seed| {
        let mut dice = Dice::seeded(seed);
        let logs: Vec<Resident> = (0..dice.below(10))
            .map(|_| Resident {
                locality: Locality(dice.below(5) as i8 - 1),
                site: match dice.below(3) {
                    0 => Site::Here,
                    _ => Site::Elsewhere,
                },
            })
            .collect();
        let regions = Regions::seen_from_here(logs.iter().copied());
        assert_eq!(regions, as_foundationdb_does(&logs), "seed {seed}");
    });
}

#[test]
fn a_header_counts_everything_after_the_length() {
    let tags = [
        Tag {
            locality: Locality::LOG_ROUTER,
            id: 0x0102,
        },
        Tag {
            locality: Locality(3),
            id: 9,
        },
    ];
    let frame = Frame {
        subsequence: 0x0a0b_0c0d,
        tags: &tags,
        message_length: 5,
    };
    let expected = [
        17, 0, 0, 0, 0x0d, 0x0c, 0x0b, 0x0a, 2, 0, 254, 2, 1, 3, 9, 0,
    ];
    assert_eq!(frame.header(), expected);
}
