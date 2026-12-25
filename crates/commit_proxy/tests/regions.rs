use bytes::Bytes;
use crustacean_commit_proxy::regions::Regions;
use crustacean_core::{interval::Interval, key::KeyRange};
use fastrand::Rng;

const KEYS: usize = 20;

fn key(index: usize) -> Bytes {
    match index {
        0 => Bytes::new(),
        KEYS => Bytes::from_static(b"\xff\xff"),
        _ => Bytes::from(vec![b'a' + index as u8]),
    }
}

struct Model {
    values: Vec<u32>,
    starts: Vec<bool>,
}

impl Model {
    fn boundaries(&self) -> usize {
        self.starts.iter().filter(|start| **start).count()
    }

    fn start_of(&self, index: usize) -> usize {
        self.starts[..=index]
            .iter()
            .rposition(|start| *start)
            .expect("the first key starts a region")
    }

    fn split(&mut self, index: usize) {
        if index < KEYS {
            self.starts[index] = true;
        }
    }
}

fn some_range(rng: &mut Rng) -> (usize, usize) {
    let begin = rng.usize(..KEYS);
    (begin, rng.usize(begin + 1..=KEYS))
}

fn check(model: &Model, regions: &Regions<u32>, rng: &mut Rng) {
    assert_eq!(regions.count(), model.boundaries());
    for index in 0..KEYS {
        let region = regions.containing(&key(index));
        assert_eq!(*region.value, model.values[index]);
        assert_eq!(*region.begin, key(model.start_of(index)));
        let before = regions.before(&key(index));
        assert_eq!(*before.begin, key(model.start_of(index.saturating_sub(1))));
    }
    let (begin, end) = some_range(rng);
    let (first, last) = (key(begin), key(end));
    let interval = Interval::new(&first, &last).expect("the keys are ordered");
    let first = model.start_of(begin);
    let starts: Vec<usize> = (first..end).filter(|index| model.starts[*index]).collect();
    let values: Vec<u32> = starts.iter().map(|start| model.values[*start]).collect();
    assert_eq!(
        regions.within(interval).copied().collect::<Vec<_>>(),
        values
    );
    let ends = starts.iter().skip(1).copied().chain([end]);
    let clipped: Vec<_> = starts
        .iter()
        .zip(ends)
        .zip(&values)
        .map(|((start, end), value)| (key(*start.max(&begin)), key(end), *value))
        .collect();
    let actual: Vec<_> = regions
        .clipped(interval)
        .map(|clip| {
            let begin = Bytes::copy_from_slice(clip.keys.begin());
            (begin, Bytes::copy_from_slice(clip.keys.end()), *clip.value)
        })
        .collect();
    assert_eq!(actual, clipped);
}

#[test]
fn regions_split_and_merge_like_their_model() {
    for seed in 0..200 {
        let mut rng = Rng::with_seed(seed);
        let mut regions = Regions::everywhere(0);
        let mut model = Model {
            values: vec![0; KEYS],
            starts: (0..KEYS).map(|index| index == 0).collect(),
        };
        for _ in 0..60 {
            let (begin, end) = some_range(&mut rng);
            let range = KeyRange::new(key(begin), key(end)).expect("the keys are ordered");
            let value = rng.u32(..4);
            match rng.usize(..8) {
                0 => {
                    regions.coalesce();
                    regions.assert_coalesced();
                    for index in (1..KEYS).rev() {
                        model.starts[index] = model.values[index] != model.values[index - 1];
                    }
                }
                1..4 => {
                    regions.insert(&range, value);
                    model.split(begin);
                    model.split(end);
                    model.starts[begin + 1..end].fill(false);
                    model.values[begin..end].fill(value);
                }
                _ => {
                    regions.carve(&range).for_each(|current| *current += value);
                    model.split(begin);
                    model.split(end);
                    model.values[begin..end]
                        .iter_mut()
                        .for_each(|current| *current += value);
                }
            }
            check(&model, &regions, &mut rng);
        }
    }
}
