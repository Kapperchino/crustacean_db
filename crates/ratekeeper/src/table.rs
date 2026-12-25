use std::iter;

pub trait Key: Eq {
    fn digest(&self) -> u64;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Slot(usize);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Place {
    Front,
    After(Slot),
}

#[derive(Clone, Debug)]
struct Node<K, V> {
    key: K,
    value: V,
    next: Option<Slot>,
}

#[derive(Clone, Debug)]
pub struct Table<K, V> {
    nodes: Vec<Option<Node<K, V>>>,
    vacant: Vec<Slot>,
    front: Option<Slot>,
    buckets: Vec<Option<Place>>,
}

impl<K, V> Default for Table<K, V> {
    fn default() -> Self {
        Self {
            nodes: Vec::new(),
            vacant: Vec::new(),
            front: None,
            buckets: Vec::new(),
        }
    }
}

fn is_prime(number: usize) -> bool {
    (2..)
        .take_while(|factor| factor * factor <= number)
        .all(|factor| !number.is_multiple_of(factor))
}

fn next_bucket_count(count: usize) -> usize {
    (2 * count + 1..)
        .find(|candidate| *candidate > 1 && is_prime(*candidate))
        .expect("there is always a larger prime")
}

impl<K: Key, V> Table<K, V> {
    pub fn len(&self) -> usize {
        self.nodes.len() - self.vacant.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn contains(&self, key: &K) -> bool {
        self.locate(key).is_some()
    }

    pub fn get(&self, key: &K) -> Option<&V> {
        self.locate(key).map(|slot| &self.node(slot).value)
    }

    pub fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        let slot = self.locate(key)?;
        Some(&mut self.node_mut(slot).value)
    }

    pub fn get_or_insert_with(&mut self, key: &K, make: impl FnOnce() -> V) -> &mut V
    where
        K: Clone,
    {
        let slot = match self.locate(key) {
            Some(slot) => slot,
            None => self.admit(key.clone(), make()),
        };
        &mut self.node_mut(slot).value
    }

    pub fn remove(&mut self, key: &K) -> Option<V> {
        let slot = self.locate(key)?;
        Some(self.evict(slot).value)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.chain().map(|slot| {
            let node = self.node(slot);
            (&node.key, &node.value)
        })
    }

    pub fn keys(&self) -> impl Iterator<Item = &K> {
        self.iter().map(|(key, _)| key)
    }

    pub fn values(&self) -> impl Iterator<Item = &V> {
        self.iter().map(|(_, value)| value)
    }

    pub fn entries_mut(&mut self) -> impl Iterator<Item = (&K, &mut V)> {
        let order: Vec<Slot> = self.chain().collect();
        let mut entries: Vec<_> = self
            .nodes
            .iter_mut()
            .map(|node| node.as_mut().map(|node| (&node.key, &mut node.value)))
            .collect();
        order
            .into_iter()
            .filter_map(move |Slot(index)| entries[index].take())
    }

    pub fn retain(&mut self, mut keep: impl FnMut(&K, &V) -> bool) {
        let doomed: Vec<Slot> = self
            .chain()
            .filter(|slot| {
                let node = self.node(*slot);
                !keep(&node.key, &node.value)
            })
            .collect();
        doomed.into_iter().for_each(|slot| {
            self.evict(slot);
        });
    }

    pub fn drain(&mut self) -> Vec<(K, V)> {
        let order: Vec<Slot> = self.chain().collect();
        let emptied = Self {
            buckets: vec![None; self.buckets.len()],
            ..Self::default()
        };
        let mut drained = std::mem::replace(self, emptied);
        order
            .into_iter()
            .filter_map(|slot| drained.nodes[slot.0].take())
            .map(|node| (node.key, node.value))
            .collect()
    }

    fn chain(&self) -> impl Iterator<Item = Slot> {
        iter::successors(self.front, |slot| self.node(*slot).next)
    }

    fn node(&self, Slot(index): Slot) -> &Node<K, V> {
        self.nodes[index].as_ref().expect("the slot is occupied")
    }

    fn node_mut(&mut self, Slot(index): Slot) -> &mut Node<K, V> {
        self.nodes[index].as_mut().expect("the slot is occupied")
    }

    fn bucket_of(&self, slot: Slot) -> usize {
        self.bucket(&self.node(slot).key)
    }

    fn bucket(&self, key: &K) -> usize {
        let count = self.buckets.len() as u64;
        let bucket = match count.is_power_of_two() {
            true => key.digest() & (count - 1),
            false => key.digest() % count,
        };
        bucket as usize
    }

    fn follower(&self, place: Place) -> Option<Slot> {
        match place {
            Place::Front => self.front,
            Place::After(slot) => self.node(slot).next,
        }
    }

    fn follow(&mut self, place: Place, next: Option<Slot>) {
        match place {
            Place::Front => self.front = next,
            Place::After(slot) => self.node_mut(slot).next = next,
        }
    }

    fn occupants(&self, bucket: usize) -> impl Iterator<Item = Slot> {
        self.buckets
            .get(bucket)
            .copied()
            .flatten()
            .into_iter()
            .flat_map(|place| iter::successors(self.follower(place), |slot| self.node(*slot).next))
            .take_while(move |slot| self.bucket_of(*slot) == bucket)
    }

    fn locate(&self, key: &K) -> Option<Slot> {
        (!self.buckets.is_empty())
            .then(|| self.bucket(key))
            .and_then(|bucket| {
                self.occupants(bucket)
                    .find(|slot| self.node(*slot).key == *key)
            })
    }

    fn admit(&mut self, key: K, value: V) -> Slot {
        if self.len() == self.buckets.len() {
            self.widen();
        }
        let bucket = self.bucket(&key);
        let place = self.buckets[bucket].unwrap_or(Place::Front);
        let next = self.follower(place);
        let slot = self.store(Node { key, value, next });
        self.follow(place, Some(slot));
        if self.buckets[bucket].is_none() {
            self.buckets[bucket] = Some(place);
            self.repoint(next, Place::After(slot));
        }
        slot
    }

    fn evict(&mut self, slot: Slot) -> Node<K, V> {
        let bucket = self.bucket_of(slot);
        let start = self.buckets[bucket].expect("the bucket is occupied");
        let place = self
            .occupants(bucket)
            .take_while(|occupant| *occupant != slot)
            .last()
            .map_or(start, Place::After);
        let next = self.node(slot).next;
        let next_bucket = next.map(|next| self.bucket_of(next));
        if place == start && next_bucket != Some(bucket) {
            self.buckets[bucket] = None;
        }
        if next_bucket != Some(bucket) {
            self.repoint(next, place);
        }
        self.follow(place, next);
        self.vacant.push(slot);
        self.nodes[slot.0].take().expect("the slot is occupied")
    }

    fn repoint(&mut self, slot: Option<Slot>, place: Place) {
        if let Some(slot) = slot {
            let bucket = self.bucket_of(slot);
            self.buckets[bucket] = Some(place);
        }
    }

    fn store(&mut self, node: Node<K, V>) -> Slot {
        let slot = self.vacant.pop().unwrap_or_else(|| {
            self.nodes.push(None);
            Slot(self.nodes.len() - 1)
        });
        self.nodes[slot.0] = Some(node);
        slot
    }

    fn widen(&mut self) {
        self.buckets = vec![None; next_bucket_count(self.buckets.len())];
        let mut settled = Place::Front;
        let mut current = None;
        while let Some(slot) = self.follower(settled) {
            let bucket = self.bucket_of(slot);
            match self.buckets[bucket] {
                Some(place) if current != Some(bucket) => {
                    let next = self.node(slot).next;
                    self.follow(settled, next);
                    self.node_mut(slot).next = self.follower(place);
                    self.follow(place, Some(slot));
                }
                Some(_) => settled = Place::After(slot),
                None => {
                    self.buckets[bucket] = Some(settled);
                    settled = Place::After(slot);
                    current = Some(bucket);
                }
            }
        }
    }
}
