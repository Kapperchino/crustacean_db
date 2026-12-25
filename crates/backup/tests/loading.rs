mod bench;

use std::collections::BTreeMap;

use bench::Dice;
use bytes::Bytes;
use crustacean_backup::{
    change::{Change, Kind},
    messages::Moment,
    restore::{
        block::{self, Damage, Entry, Record},
        commits::{Commits, Continuity, Position},
        routes::{Portion, Routes},
    },
    uid::Uid,
};
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::fault::Fault;

fn text(dice: &Dice, limit: u64) -> Bytes {
    (0..1 + dice.below(limit))
        .map(|_| b"0123456789abcdefghijklmnopqrstuvwxyz"[dice.below(36) as usize])
        .collect()
}

fn id(dice: &Dice) -> Uid {
    Uid([dice.roll(), dice.roll()])
}

fn upstream_split(routes: &BTreeMap<Bytes, Uid>, clear: &Change) -> Vec<Portion> {
    let starts: Vec<&Bytes> = routes.keys().collect();
    let position = starts.partition_point(|start| *start < &clear.first);
    let is_exact = starts.get(position) == Some(&&clear.first);
    let first = match is_exact {
        true => position,
        false => position.saturating_sub(1),
    };
    let last = starts.partition_point(|start| *start <= &clear.second);
    (first..last)
        .map(|index| {
            let limit = match index + 1 == last {
                true => clear.second.clone(),
                false => starts[index + 1].clone(),
            };
            Portion {
                applier: routes[starts[index]],
                change: Change {
                    kind: clear.kind,
                    first: starts[index].max(&clear.first).clone(),
                    second: limit,
                },
            }
        })
        .filter(|portion| {
            clear.first < portion.change.second && clear.second > portion.change.first
        })
        .collect()
}

#[test]
fn clears_split_at_applier_boundaries_like_upstream() {
    (1..=5_000).for_each(|seed| {
        let dice = Dice::seeded(seed);
        let routes: BTreeMap<Bytes, Uid> = std::iter::once((Bytes::new(), id(&dice)))
            .chain((0..1 + dice.below(49)).map(|_| (text(&dice, 6), id(&dice))))
            .collect();
        let end = [text(&dice, 6).as_ref(), b"~"].concat().into();
        let clear = Change::clearing(&KeyRange::covering(text(&dice, 5), [end]));
        let portions = Routes::from_iter(routes.clone()).split(&clear);
        assert_eq!(portions, upstream_split(&routes, &clear), "seed {seed}");
        assert_eq!(
            portions.first().map(|portion| &portion.change.first),
            Some(&clear.first)
        );
        portions.windows(2).for_each(|pair| {
            assert_eq!(pair[0].change.second, pair[1].change.first);
        });
    });
}

#[test]
fn keys_belong_to_the_route_that_covers_them() {
    let (low, high) = (Uid([1, 0]), Uid([2, 0]));
    let routes = Routes::from_iter([(Bytes::new(), low), (Bytes::from_static(b"m"), high)]);
    let applier = |key: &'static [u8]| routes.applier_of(&Bytes::from_static(key));
    assert_eq!(
        [applier(b"a"), applier(b"m"), applier(b"z")],
        [low, high, high]
    );
    assert_eq!(routes.appliers().collect::<Vec<_>>(), [low, high]);
}

#[test]
fn an_empty_clear_reaches_the_applier_inside_whose_range_it_lies() {
    let routes = [
        (Bytes::new(), Uid([1, 0])),
        (Bytes::from_static(b"m"), Uid([2, 0])),
    ];
    let routes = Routes::from_iter(routes);
    let split = |key: &'static [u8]| {
        let key = Bytes::from_static(key);
        routes.split(&Change::clearing(&KeyRange::covering(key.clone(), [key])))
    };
    assert_eq!(split(b"g").len(), 1);
    assert_eq!(split(b"m").len(), 0);
}

fn padded(mut contents: Vec<u8>, dice: &Dice) -> Bytes {
    contents.extend(vec![0xff; dice.below(20) as usize]);
    contents.into()
}

fn damage(fault: Fault, offset: usize) -> Damage {
    Damage { fault, offset }
}

#[test]
fn partitioned_blocks_read_back() {
    (1..=2_000).for_each(|seed| {
        let dice = Dice::seeded(seed);
        let records: Vec<Record> = (0..dice.below(8))
            .map(|index| Record {
                at: Moment {
                    version: Version(dice.below(1 << 40) as i64),
                    sub: index as u32,
                },
                text: text(&dice, 30),
            })
            .collect();
        let contents =
            records
                .iter()
                .fold(4110_u32.to_le_bytes().to_vec(), |mut contents, record| {
                    contents.extend(record.at.version.0.to_be_bytes());
                    contents.extend(record.at.sub.to_be_bytes());
                    contents.extend((record.text.len() as i32).to_be_bytes());
                    contents.extend(&record.text);
                    contents
                });
        let block = padded(contents.clone(), &dice);
        assert_eq!(block::partitioned(block.clone()), Ok(records));
        assert_eq!(block::legacy(block), Err(damage(block::UNSUPPORTED, 4)));
        let dirty: Bytes = [&contents, [0xff, 0].as_slice()].concat().into();
        assert_eq!(
            block::partitioned(dirty),
            Err(damage(block::BAD_PADDING, contents.len()))
        );
        let torn: Bytes = [&contents, [0; 5].as_slice()].concat().into();
        assert_eq!(
            block::partitioned(torn),
            Err(damage(block::CORRUPTED, contents.len() + 8))
        );
    });
}

fn commit_list(changes: &[Change]) -> Vec<u8> {
    let list = changes.iter().fold(Vec::new(), |mut list, change| {
        list.extend(u32::from(change.kind.0).to_le_bytes());
        list.extend((change.first.len() as u32).to_le_bytes());
        list.extend((change.second.len() as u32).to_le_bytes());
        list.extend(&change.first);
        list.extend(&change.second);
        list
    });
    let header = 0x0FDB_00B0_7300_0000_u64.to_le_bytes();
    let length = (list.len() as u32).to_le_bytes();
    [header.as_slice(), &length, &list].concat()
}

fn entry(prefix: &[u8], version: i64, part: u32, value: &[u8]) -> Entry {
    let suffix = [&[7], version.to_be_bytes().as_slice(), &part.to_be_bytes()].concat();
    Entry {
        key: [prefix, &suffix].concat().into(),
        value: Bytes::copy_from_slice(value),
    }
}

#[test]
fn legacy_commits_are_joined_across_blocks() {
    (1..=2_000).for_each(|seed| {
        let dice = Dice::seeded(seed);
        let history: BTreeMap<Version, Vec<Change>> = (0..dice.below(6))
            .map(|_| {
                let changes = (0..1 + dice.below(5))
                    .map(|_| Change {
                        kind: Kind(dice.below(3) as u8),
                        first: text(&dice, 10),
                        second: text(&dice, 10),
                    })
                    .collect();
                (Version(dice.below(1 << 30) as i64), changes)
            })
            .collect();
        let size = 1 + dice.below(40) as usize;
        let mut commits = Commits::default();
        history.iter().for_each(|(version, changes)| {
            commit_list(changes)
                .chunks(size)
                .zip(0..)
                .for_each(|(value, part)| {
                    let entry = entry(b"prefix", version.0, part, value);
                    let block = [
                        2001_u32.to_le_bytes().to_vec(),
                        (entry.key.len() as u32).to_be_bytes().to_vec(),
                        entry.key.to_vec(),
                        (entry.value.len() as u32).to_be_bytes().to_vec(),
                        entry.value.to_vec(),
                    ];
                    let read = block::legacy(padded(block.concat(), &dice));
                    assert_eq!(read, Ok(vec![entry.clone()]));
                    let position = Position::try_from(&entry).expect("the key is valid");
                    assert_eq!(position.version, *version);
                    let continuity = commits.append(&position, &entry.value);
                    assert_eq!(continuity, Continuity::Unbroken);
                });
        });
        let joined: Result<BTreeMap<Version, Vec<Change>>, _> = commits.into_changes().collect();
        assert_eq!(joined, Ok(history), "seed {seed}");
    });
}

#[test]
fn missing_parts_are_noticed() {
    let mut commits = Commits::default();
    let mut append = |part| {
        let position = Position::try_from(&entry(b"", 9, part, b"")).expect("the key is valid");
        commits.append(&position, b"")
    };
    let continuities = [append(0), append(2), append(3), append(3)];
    use Continuity::{Broken, Unbroken};
    assert_eq!(
        continuities,
        [
            Unbroken,
            Broken {
                current: 0,
                part: 2
            },
            Unbroken,
            Broken {
                current: 3,
                part: 3
            }
        ]
    );
}
