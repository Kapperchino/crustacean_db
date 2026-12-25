use crustacean_commit_proxy::logs::{Layout, LogEntry};
use crustacean_core::version::Version;
use fastrand::Rng;

const LAYOUT: Layout = Layout {
    versions_per_block: 1_000_000,
    part_bytes: 10,
};

fn spread(block: i32) -> u8 {
    let version = Version(i64::from(block) * LAYOUT.versions_per_block);
    let entry = LogEntry::new(b"", version, LAYOUT);
    let first = entry.parts(b"x").next().expect("a value has a part");
    first.key[0]
}

#[test]
fn versions_are_spread_like_the_original() {
    let expected = [
        (0, 0xb8),
        (1, 0x9b),
        (7, 0x9a),
        (123_456, 0x72),
        (2_000_000_000, 0x08),
        (-1, 0x5b),
    ];
    for (block, hash) in expected {
        assert_eq!(spread(block), hash);
    }
}

#[test]
fn parts_are_ordered_and_carry_the_whole_value() {
    for seed in 0..200 {
        let mut rng = Rng::with_seed(seed);
        let value: Vec<u8> = (0..rng.usize(..100)).map(|_| rng.u8(..)).collect();
        let version = Version(rng.i64(0..i64::MAX));
        let entry = LogEntry::new(b"\xff\x02/blog/id", version, LAYOUT);
        let parts: Vec<_> = entry.parts(&value).collect();
        assert_eq!(parts.len(), value.len().div_ceil(LAYOUT.part_bytes));
        assert!(parts.is_sorted_by(|left, right| left.key < right.key));
        let whole: Vec<_> = parts.iter().map(|part| part.value).collect();
        assert_eq!(whole.concat(), value);
        for (index, part) in parts.iter().enumerate() {
            let tail = [
                version.0.to_be_bytes().as_slice(),
                &(index as u32).to_be_bytes(),
            ]
            .concat();
            assert!(part.key.starts_with(b"\xff\x02/blog/id"));
            assert!(part.key.ends_with(&tail));
            assert_eq!(part.key.len(), 10 + 1 + tail.len());
        }
    }
}
