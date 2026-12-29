pub struct Shortlist<T> {
    entries: Vec<Entry<T>>,
    most: usize,
}

struct Entry<T> {
    weight: f64,
    item: T,
}

fn differs(one: f64, other: f64) -> bool {
    one != other
}

impl<T> Shortlist<T> {
    pub fn new(most: usize) -> Self {
        Self {
            entries: Vec::new(),
            most,
        }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn offer(&mut self, weight: f64, item: T) {
        let full = self.entries.len() >= self.most;
        let heavier = self.entries.first().is_none_or(|top| weight > top.weight);
        if !full || heavier {
            if full {
                self.pop();
            }
            self.entries.push(Entry { weight, item });
            self.rise(self.entries.len() - 1);
        }
    }

    pub fn pop(&mut self) -> Option<T> {
        let last = self.entries.len().checked_sub(1)?;
        let hole = self.sink();
        self.entries.swap(hole, last);
        let top = self.entries.pop();
        if hole < self.entries.len() {
            self.rise(hole);
        }
        top.map(|entry| entry.item)
    }

    fn sink(&mut self) -> usize {
        let mut hole = 0;
        while let Some(child) = self.preferred_child(hole) {
            self.entries.swap(hole, child);
            hole = child;
        }
        hole
    }

    fn preferred_child(&self, place: usize) -> Option<usize> {
        let (left, right) = (2 * place + 1, 2 * place + 2);
        self.entries
            .get(left)
            .map(|first| match self.entries.get(right) {
                Some(second) if differs(first.weight, second.weight) => right,
                _ => left,
            })
    }

    fn rise(&mut self, from: usize) {
        let mut place = from;
        while let Some(parent) = self.differing_parent(place) {
            self.entries.swap(parent, place);
            place = parent;
        }
    }

    fn differing_parent(&self, place: usize) -> Option<usize> {
        place
            .checked_sub(1)
            .map(|sibling| sibling / 2)
            .filter(|parent| differs(self.entries[*parent].weight, self.entries[place].weight))
    }
}
