use std::cell::Cell;

pub struct Dice(Cell<u64>);

impl Dice {
    pub fn seeded(seed: u64) -> Self {
        Self(Cell::new(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1))
    }

    pub fn below(&self, limit: usize) -> usize {
        let mut state = self.0.get();
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        self.0.set(state);
        (state.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 16) as usize % limit
    }

    pub fn text(&self, alphabet: usize, longest: usize) -> Vec<u8> {
        (0..self.below(longest + 1))
            .map(|_| b'a' + self.below(alphabet) as u8)
            .collect()
    }

    pub fn maybe<T>(&self, value: T) -> Option<T> {
        (self.below(2) == 0).then_some(value)
    }
}
