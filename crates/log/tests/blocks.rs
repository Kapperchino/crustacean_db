mod bench;

use std::collections::VecDeque;

use bench::{frame, packet};
use crustacean_core::version::Version;
use crustacean_log::blocks::{BlockRules, Blocks};

const RULES: BlockRules = BlockRules {
    capacity: 100,
    overhead_factor: 16.0 / 15.0,
};

#[derive(Clone, Copy, Default)]
struct Vector {
    size: usize,
    capacity: usize,
}

impl Vector {
    fn reserved(wanted: usize) -> Self {
        Self {
            size: 0,
            capacity: RULES.capacity.max(wanted),
        }
    }

    fn popped(self) -> Self {
        Self {
            size: 0,
            capacity: self.capacity - self.size,
        }
    }

    fn charge(self, added: i64) -> i64 {
        (self.size as f64).mul_add(RULES.overhead_factor, added as f64) as i64
    }
}

#[derive(Default)]
struct Original(VecDeque<(Version, Vector)>);

impl Original {
    fn commit(&mut self, version: Version, lengths: &[usize]) -> i64 {
        let mut message_size: usize = lengths.iter().sum();
        let mut added = 0;
        let mut block = self
            .0
            .back()
            .map_or(Vector::reserved(message_size), |(_, last)| last.popped());
        lengths.iter().for_each(|length| {
            if *length > block.capacity - block.size {
                self.0.push_back((version, block));
                added = block.charge(added);
                block = Vector::reserved(message_size);
            }
            block.size += length;
            message_size -= length;
        });
        self.0.push_back((version, block));
        block.charge(added)
    }

    fn pop(&mut self, limit: Version) -> Option<i64> {
        self.0
            .pop_front_if(|(version, _)| *version <= limit)
            .map(|(_, block)| (block.size as f64 * RULES.overhead_factor) as i64)
    }
}

#[test]
fn charges_and_refunds_match_the_original_accounting() {
    let mut state = 11_u32;
    let mut roll = |sides: usize| {
        state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        (state >> 12) as usize % sides
    };
    let (mut blocks, mut original) = (Blocks::new(RULES), Original::default());
    (1..5000).map(Version).for_each(|version| {
        let frames: Vec<Vec<u8>> = (0..1 + roll(5))
            .map(|_| frame(&[], &vec![0; roll(150)]))
            .collect();
        let lengths: Vec<usize> = frames.iter().map(Vec::len).collect();
        assert_eq!(
            blocks.push(version, &packet(&frames)),
            original.commit(version, &lengths)
        );
        assert!(blocks.packet(version).is_some());
        if roll(6) == 0 {
            let limit = Version(version.0 - roll(4) as i64);
            let refunds: Vec<i64> = std::iter::from_fn(|| blocks.pop(limit)).collect();
            let expected: Vec<i64> = std::iter::from_fn(|| original.pop(limit)).collect();
            assert_eq!(refunds, expected);
        }
    });
}
