use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use crustacean_commit_proxy::{
    dispatch::{Dispatch, Placement, Reach, Resolvers, SystemKeys},
    ruling::Ruling,
};
use crustacean_core::{error::ErrorCode, interval::Interval, key::KeyRange, version::Version};
use fastrand::Rng;

const KEYS: [&[u8]; 12] = [
    b"",
    b"a",
    b"b",
    b"c",
    b"d",
    b"e",
    b"f",
    b"\xff",
    b"\xff\x02",
    b"\xff/a",
    b"\xff/b",
    b"\xff\xff",
];

fn range(rng: &mut Rng, keys: &[&[u8]]) -> KeyRange {
    let first = rng.usize(..keys.len() - 1);
    let last = rng.usize(first + 1..keys.len());
    KeyRange::new(
        Bytes::copy_from_slice(keys[first]),
        Bytes::copy_from_slice(keys[last]),
    )
    .expect("the keys are ordered")
}

#[derive(Clone)]
struct Reign {
    since: i64,
    resolver: usize,
}

struct Model {
    resolvers: usize,
    system_keys: SystemKeys,
    reigns: BTreeMap<&'static [u8], Vec<Reign>>,
}

impl Model {
    fn new(resolvers: usize, system_keys: SystemKeys) -> Self {
        let first = Reign {
            since: 0,
            resolver: 0,
        };
        let reigns = KEYS[..KEYS.len() - 1]
            .iter()
            .map(|key| {
                let assigned = system_keys == SystemKeys::Assigned || !key.starts_with(b"\xff");
                (*key, assigned.then(|| first.clone()).into_iter().collect())
            })
            .collect();
        Self {
            resolvers,
            system_keys,
            reigns,
        }
    }

    fn reassign(&mut self, range: &KeyRange, since: i64, resolver: usize) {
        self.reigns
            .iter_mut()
            .filter(|(key, _)| range.contains(&Bytes::from_static(key)))
            .for_each(|(_, reigns)| reigns.push(Reign { since, resolver }));
    }

    fn judges(&self, range: &KeyRange, relevant: impl Fn(&[Reign]) -> usize) -> BTreeSet<usize> {
        let shared =
            self.system_keys == SystemKeys::Shared && *range.end() > Bytes::from_static(b"\xff");
        self.reigns
            .iter()
            .filter(|(key, _)| range.contains(&Bytes::from_static(key)))
            .flat_map(|(_, reigns)| reigns[relevant(reigns)..].iter())
            .map(|reign| reign.resolver)
            .chain((0..self.resolvers).filter(|_| shared))
            .collect()
    }

    fn judges_of_read(&self, range: &KeyRange, snapshot: i64) -> BTreeSet<usize> {
        self.judges(range, |reigns| {
            reigns
                .iter()
                .rposition(|reign| reign.since < snapshot)
                .unwrap_or(0)
        })
    }

    fn judges_of_write(&self, range: &KeyRange) -> BTreeSet<usize> {
        self.judges(range, |reigns| reigns.len().saturating_sub(1))
    }
}

struct Request {
    snapshot: i64,
    reach: Reach,
    reads: Vec<KeyRange>,
    writes: Vec<KeyRange>,
}

fn requests(rng: &mut Rng, version: i64) -> Vec<Request> {
    let count = rng.usize(..6);
    std::iter::repeat_with(|| {
        let (reads, writes) = (rng.usize(..4), rng.usize(..4));
        Request {
            snapshot: rng.i64(0..=version),
            reach: match rng.usize(..4) {
                0 => Reach::Everyone,
                _ => Reach::Claimed,
            },
            reads: (0..reads).map(|_| range(rng, &KEYS)).collect(),
            writes: (0..writes).map(|_| range(rng, &KEYS)).collect(),
        }
    })
    .take(count)
    .collect()
}

fn indexes(
    claims: &[KeyRange],
    resolver: usize,
    judges: impl Fn(&KeyRange) -> BTreeSet<usize>,
) -> Vec<u32> {
    (0..)
        .zip(claims)
        .filter(|(_, claim)| judges(claim).contains(&resolver))
        .map(|(index, _)| index)
        .collect()
}

fn check(rng: &mut Rng, model: &Model, resolvers: &Resolvers, requests: &[Request]) {
    let mut dispatch = Dispatch::to(resolvers);
    for request in requests {
        let added = dispatch.add(
            resolvers,
            request.reach,
            Version(request.snapshot),
            request.reads.iter().map(Interval::from),
            request.writes.iter().map(Interval::from),
        );
        assert_eq!(added, Ok(()));
    }
    let mut combined = vec![Ruling::Committed; requests.len()];
    let mut placements = vec![Vec::new(); requests.len()];
    let mut rulings = Vec::new();
    for resolver in 0..model.resolvers {
        let expected: Vec<_> = requests
            .iter()
            .enumerate()
            .map(|(transaction, request)| {
                let reads = indexes(&request.reads, resolver, |read| {
                    model.judges_of_read(read, request.snapshot)
                });
                let writes = indexes(&request.writes, resolver, |write| {
                    model.judges_of_write(write)
                });
                (transaction, request.reach, reads, writes)
            })
            .filter(|(_, reach, reads, writes)| {
                *reach == Reach::Everyone || !reads.is_empty() || !writes.is_empty()
            })
            .collect();
        let handouts: Vec<_> = dispatch.handouts(resolver).collect();
        assert_eq!(handouts.len(), expected.len());
        let mut ruled = Vec::new();
        for (position, (handout, (transaction, _, reads, writes))) in
            handouts.iter().zip(&expected).enumerate()
        {
            assert_eq!(handout.transaction, *transaction);
            assert_eq!(handout.reads, reads);
            assert_eq!(handout.writes, writes);
            let placement = Placement { resolver, position };
            for (index, read) in reads.iter().enumerate() {
                assert_eq!(dispatch.original_read(placement, index), *read);
            }
            placements[*transaction].push(placement);
            let ruling = Ruling::from_code(rng.u8(..4)).expect("the code is known");
            combined[*transaction] = combined[*transaction].min(ruling);
            ruled.push(ruling);
        }
        rulings.push(ruled);
    }
    for (transaction, expected) in placements.iter().enumerate() {
        assert_eq!(
            &dispatch.placements(transaction).collect::<Vec<_>>(),
            expected
        );
    }
    assert_eq!(
        dispatch.combine(rulings.iter().map(|ruled| ruled.iter().copied())),
        combined
    );
}

#[test]
fn every_resolver_gets_the_claims_it_ever_judged() {
    for seed in 0..400 {
        let mut rng = Rng::with_seed(seed);
        let count = rng.usize(1..5);
        let system_keys = match rng.bool() {
            true => SystemKeys::Shared,
            false => SystemKeys::Assigned,
        };
        let movable = match system_keys {
            SystemKeys::Shared => &KEYS[..8],
            SystemKeys::Assigned => &KEYS[..],
        };
        let mut model = Model::new(count, system_keys);
        let mut resolvers = Resolvers::new(count, system_keys);
        let mut version = 1;
        for _ in 0..30 {
            version += rng.i64(1..5);
            if rng.usize(..3) == 0 {
                let (range, resolver) = (range(&mut rng, movable), rng.usize(..count));
                model.reassign(&range, version, resolver);
                resolvers.reassign(&range, Version(version), resolver);
            }
            let batch = requests(&mut rng, version);
            check(&mut rng, &model, &resolvers, &batch);
        }
    }
}

#[test]
fn forgetting_old_reigns_keeps_recent_reads_covered() {
    for seed in 0..200 {
        let mut rng = Rng::with_seed(seed);
        let mut model = Model::new(3, SystemKeys::Assigned);
        let mut resolvers = Resolvers::new(3, SystemKeys::Assigned);
        for version in 1..60 {
            let (range, resolver) = (range(&mut rng, &KEYS), rng.usize(..3));
            model.reassign(&range, version, resolver);
            resolvers.reassign(&range, Version(version), resolver);
        }
        let horizon = rng.i64(1..60);
        resolvers.forget_before(Version(horizon));
        let batch: Vec<_> = requests(&mut rng, 60)
            .into_iter()
            .map(|request| Request {
                snapshot: request.snapshot.max(horizon + 1),
                ..request
            })
            .collect();
        check(&mut rng, &model, &resolvers, &batch);
    }
}

#[test]
fn a_claim_without_a_resolver_is_an_error() {
    let mut resolvers = Resolvers::new(2, SystemKeys::Assigned);
    let moved = KeyRange::new(Bytes::from_static(b"c"), Bytes::from_static(b"e"));
    resolvers.reassign(&moved.expect("the keys are ordered"), Version(1), 1);
    let claim = |begin, end| Interval::new(begin, end).expect("the keys are ordered");
    let add = |reads: &[Interval], writes: &[Interval]| {
        let (reads, writes) = (reads.iter().copied(), writes.iter().copied());
        let mut dispatch = Dispatch::to(&resolvers);
        dispatch.add(&resolvers, Reach::Claimed, Version(1), reads, writes)
    };
    let unjudged = Err(ErrorCode::INTERNAL_ERROR);
    let (inside, boundary) = (claim(b"d", b"d"), claim(b"c", b"c"));
    let beyond = claim(b"\xff\xff", b"\xff\xff\0");
    assert_eq!(add(&[inside], &[inside]), Ok(()));
    for empty in [boundary, beyond] {
        assert_eq!(add(&[empty], &[]), unjudged);
        assert_eq!(add(&[inside], &[inside, empty]), unjudged);
    }
}
