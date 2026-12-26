#[derive(Clone, Debug)]
pub struct Heap<T>(Vec<T>);

impl<T> Default for Heap<T> {
    fn default() -> Self {
        Self(Vec::new())
    }
}

impl<T: Copy + PartialOrd> Heap<T> {
    pub fn top(&self) -> Option<&T> {
        self.0.first()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn push(&mut self, item: T) {
        self.0.push(item);
        self.rise(self.0.len() - 1);
    }

    pub fn pop(&mut self) -> Option<T> {
        let last = self.0.pop()?;
        let top = self.0.first().copied().unwrap_or(last);
        if !self.0.is_empty() {
            let hole = self.sink(self.0.len() + 1, last);
            if let Some(slot) = self.0.get_mut(hole) {
                *slot = last;
                self.rise(hole);
            }
        }
        Some(top)
    }

    fn at(&self, index: usize, last: T) -> T {
        self.0.get(index).copied().unwrap_or(last)
    }

    fn sink(&mut self, length: usize, last: T) -> usize {
        let mut hole = 0;
        while 2 * hole + 1 < length {
            let left = 2 * hole + 1;
            let right_is_larger =
                left + 1 < length && self.at(left, last) < self.at(left + 1, last);
            let child = left + usize::from(right_is_larger);
            self.0[hole] = self.at(child, last);
            hole = child;
        }
        hole
    }

    fn rise(&mut self, start: usize) {
        let item = self.0[start];
        let mut hole = start;
        while hole > 0 && self.0[(hole - 1) / 2] < item {
            self.0[hole] = self.0[(hole - 1) / 2];
            hole = (hole - 1) / 2;
        }
        self.0[hole] = item;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, Copy, Debug, PartialEq)]
    struct Entry {
        rank: u32,
        name: u32,
    }

    impl PartialOrd for Entry {
        fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
            self.rank.partial_cmp(&other.rank)
        }
    }

    #[test]
    fn equal_items_leave_in_the_order_of_the_reference_library() {
        let mut heap = Heap::default();
        let mut seed = 7u32;
        let mut order = Vec::new();
        for name in 0..400 {
            seed = seed.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            heap.push(Entry {
                rank: (seed >> 16) % 5,
                name,
            });
            if name % 3 == 2 {
                order.extend(heap.pop());
            }
        }
        while let Some(entry) = heap.pop() {
            order.push(entry);
        }
        let digest = order.iter().fold(0u64, |digest, entry| {
            digest
                .wrapping_mul(1_000_003)
                .wrapping_add(u64::from(entry.name))
        });
        assert_eq!(order.len(), 400);
        assert_eq!(digest, 2_563_241_514_401_140_298);
    }
}
