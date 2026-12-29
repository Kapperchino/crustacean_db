use std::iter::successors;

use bytes::Bytes;

use crate::city::scattered;

pub trait Scatter: PartialEq {
    fn scatter(&self) -> u64;
}

impl Scatter for i64 {
    fn scatter(&self) -> u64 {
        *self as u64
    }
}

impl Scatter for Bytes {
    fn scatter(&self) -> u64 {
        scattered(self)
    }
}

type Place = usize;

const FRONT: Place = 0;

#[derive(Clone)]
struct Entry<K, V> {
    key: K,
    value: V,
    scatter: u64,
}

#[derive(Clone)]
struct Node<K, V> {
    entry: Option<Entry<K, V>>,
    next: Option<Place>,
}

#[derive(Clone)]
pub struct ChainedMap<K, V> {
    nodes: Vec<Node<K, V>>,
    vacant: Vec<Place>,
    before: Vec<Option<Place>>,
}

pub type ChainedSet<K> = ChainedMap<K, ()>;

impl<K, V> Default for ChainedMap<K, V> {
    fn default() -> Self {
        Self {
            nodes: vec![Node {
                entry: None,
                next: None,
            }],
            vacant: Vec::new(),
            before: Vec::new(),
        }
    }
}

impl<K: Scatter, V> ChainedMap<K, V> {
    pub fn len(&self) -> usize {
        self.nodes.len() - 1 - self.vacant.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn clear(&mut self) {
        self.nodes.truncate(1);
        self.nodes[FRONT].next = None;
        self.vacant.clear();
        self.before.fill(None);
    }

    pub fn contains(&self, key: &K) -> bool {
        self.find(key).is_some()
    }

    pub fn get(&self, key: &K) -> Option<&V> {
        self.find(key).map(|place| &self.entry(place).value)
    }

    pub fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        let place = self.find(key)?;
        Some(&mut self.entry_mut(place).value)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.chain(FRONT)
            .map(|place| self.entry(place))
            .map(|entry| (&entry.key, &entry.value))
    }

    pub fn keys(&self) -> impl Iterator<Item = &K> {
        self.iter().map(|(key, _)| key)
    }

    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        match self.find(&key) {
            Some(place) => Some(std::mem::replace(&mut self.entry_mut(place).value, value)),
            None => {
                self.append(key, value);
                None
            }
        }
    }

    pub fn remove(&mut self, key: &K) -> Option<V> {
        let place = self.find(key)?;
        let bucket = self.bucket(place);
        let before = self.before[bucket]
            .into_iter()
            .chain(self.run(bucket))
            .find(|before| self.nodes[*before].next == Some(place))?;
        let next = self.nodes[place].next;
        let following = next.map(|next| self.bucket(next));
        let starts_run = self.before[bucket] == Some(before);
        if starts_run && following != Some(bucket) {
            self.before[bucket] = None;
        }
        if let Some(following) = following.filter(|following| *following != bucket) {
            self.before[following] = Some(before);
        }
        self.nodes[before].next = next;
        self.vacant.push(place);
        self.nodes[place].entry.take().map(|entry| entry.value)
    }

    fn entry(&self, place: Place) -> &Entry<K, V> {
        self.nodes[place]
            .entry
            .as_ref()
            .expect("a chained node is occupied")
    }

    fn entry_mut(&mut self, place: Place) -> &mut Entry<K, V> {
        self.nodes[place]
            .entry
            .as_mut()
            .expect("a chained node is occupied")
    }

    fn chain(&self, after: Place) -> impl Iterator<Item = Place> {
        successors(self.nodes[after].next, |place| self.nodes[*place].next)
    }

    fn run(&self, bucket: usize) -> impl Iterator<Item = Place> {
        self.before[bucket]
            .into_iter()
            .flat_map(|before| self.chain(before))
            .take_while(move |place| self.bucket(*place) == bucket)
    }

    fn bucket(&self, place: Place) -> usize {
        self.bucket_of(self.entry(place).scatter)
    }

    fn bucket_of(&self, scatter: u64) -> usize {
        (scatter % self.before.len() as u64) as usize
    }

    fn find(&self, key: &K) -> Option<Place> {
        (!self.before.is_empty())
            .then(|| self.bucket_of(key.scatter()))
            .and_then(|bucket| {
                self.run(bucket)
                    .find(|place| self.entry(*place).key == *key)
            })
    }

    fn append(&mut self, key: K, value: V) {
        if self.len() == self.before.len() {
            self.grow();
        }
        let scatter = key.scatter();
        let place = self.occupy(Entry {
            key,
            value,
            scatter,
        });
        let bucket = self.bucket_of(scatter);
        let before = self.before[bucket].unwrap_or(FRONT);
        let next = self.nodes[before].next.replace(place);
        self.nodes[place].next = next;
        if self.before[bucket].is_none() {
            self.before[bucket] = Some(FRONT);
            if let Some(next) = next {
                let displaced = self.bucket(next);
                self.before[displaced] = Some(place);
            }
        }
    }

    fn occupy(&mut self, entry: Entry<K, V>) -> Place {
        let node = Node {
            entry: Some(entry),
            next: None,
        };
        match self.vacant.pop() {
            Some(place) => {
                self.nodes[place] = node;
                place
            }
            None => {
                self.nodes.push(node);
                self.nodes.len() - 1
            }
        }
    }

    fn grow(&mut self) {
        self.before = vec![None; larger(self.before.len())];
        let mut last = FRONT;
        let mut current = None;
        while let Some(place) = self.nodes[last].next {
            let bucket = self.bucket(place);
            match self.before[bucket] {
                Some(before) if current != Some(bucket) => {
                    self.nodes[last].next = self.nodes[place].next;
                    self.nodes[place].next = self.nodes[before].next.replace(place);
                }
                known => {
                    self.before[bucket] = known.or(Some(last));
                    current = Some(bucket);
                    last = place;
                }
            }
        }
    }
}

impl<K: Scatter, V> FromIterator<(K, V)> for ChainedMap<K, V> {
    fn from_iter<I: IntoIterator<Item = (K, V)>>(entries: I) -> Self {
        entries
            .into_iter()
            .fold(Self::default(), |mut chained, (key, value)| {
                chained.insert(key, value);
                chained
            })
    }
}

impl<K: Scatter> FromIterator<K> for ChainedSet<K> {
    fn from_iter<I: IntoIterator<Item = K>>(keys: I) -> Self {
        keys.into_iter().map(|key| (key, ())).collect()
    }
}

fn larger(buckets: usize) -> usize {
    match buckets {
        0 => 2,
        _ => (2 * buckets + 1..)
            .find(|candidate| is_prime(*candidate))
            .expect("there is always a larger prime"),
    }
}

fn is_prime(candidate: usize) -> bool {
    (2..)
        .take_while(|divisor| divisor * divisor <= candidate)
        .all(|divisor| !candidate.is_multiple_of(divisor))
}
