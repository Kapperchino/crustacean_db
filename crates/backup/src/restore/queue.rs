struct Entry<K, T> {
    key: K,
    item: T,
}

pub struct Queue<K, T>(Vec<Entry<K, T>>);

impl<K, T> Default for Queue<K, T> {
    fn default() -> Self {
        Self(Vec::new())
    }
}

impl<K: PartialOrd, T> Queue<K, T> {
    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn first(&self) -> Option<&T> {
        self.0.first().map(|entry| &entry.item)
    }

    pub fn first_key(&self) -> Option<&K> {
        self.0.first().map(|entry| &entry.key)
    }

    pub fn push(&mut self, key: K, item: T) {
        self.0.push(Entry { key, item });
        self.rise(self.0.len() - 1);
    }

    pub fn pop(&mut self) -> Option<T> {
        self.pop_if(|_| true)
    }

    pub fn pop_if(&mut self, is_due: impl FnOnce(&K) -> bool) -> Option<T> {
        self.first_key().is_some_and(is_due).then(|| {
            let hole = self.sink();
            let first = self.0.swap_remove(hole);
            if hole < self.0.len() {
                self.rise(hole);
            }
            first.item
        })
    }

    fn rise(&mut self, from: usize) {
        let mut place = from;
        while let Some(parent) = self.later_parent(place) {
            self.0.swap(parent, place);
            place = parent;
        }
    }

    fn sink(&mut self) -> usize {
        let mut place = 0;
        while let Some(child) = self.earlier_child(place) {
            self.0.swap(place, child);
            place = child;
        }
        place
    }

    fn later_parent(&self, place: usize) -> Option<usize> {
        place
            .checked_sub(1)
            .map(|sibling| sibling / 2)
            .filter(|parent| self.0[*parent].key > self.0[place].key)
    }

    fn earlier_child(&self, place: usize) -> Option<usize> {
        let (left, right) = (2 * place + 1, 2 * place + 2);
        self.0.get(left).map(|first| match self.0.get(right) {
            Some(second) if first.key > second.key => right,
            _ => left,
        })
    }
}
