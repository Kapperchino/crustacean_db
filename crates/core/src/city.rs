const PRIMES: [u64; 4] = [
    0xc3a5_c85c_97cb_3127,
    0xb492_b66f_be98_f273,
    0x9ae1_6a3b_2f90_404f,
    0xc949_d7c7_509e_6557,
];
const JOINING_FACTOR: u64 = 0x9ddf_ea08_eb38_2d69;
const BLOCK: usize = 64;

#[derive(Clone, Copy)]
struct Pair {
    first: u64,
    second: u64,
}

fn word(text: &[u8], place: usize) -> u64 {
    let word = text[place..].first_chunk();
    u64::from_le_bytes(*word.expect("a word lies within the text"))
}

fn half_word(text: &[u8], place: usize) -> u32 {
    let word = text[place..].first_chunk();
    u32::from_le_bytes(*word.expect("a word lies within the text"))
}

fn folded(value: u64) -> u64 {
    value ^ (value >> 47)
}

fn joined(left: u64, right: u64) -> u64 {
    let mixed = folded((left ^ right).wrapping_mul(JOINING_FACTOR));
    folded((right ^ mixed).wrapping_mul(JOINING_FACTOR)).wrapping_mul(JOINING_FACTOR)
}

fn of_tiny(text: &[u8]) -> u64 {
    let [_, _, second, third] = PRIMES;
    let length = text.len();
    let [first, middle, last] = [0, length / 2, length - 1].map(|place| u32::from(text[place]));
    let start = u64::from(first + (middle << 8));
    let end = u64::from(length as u32 + (last << 2));
    folded(start.wrapping_mul(second) ^ end.wrapping_mul(third)).wrapping_mul(second)
}

fn of_short(text: &[u8]) -> u64 {
    let length = text.len();
    let start = (length as u64).wrapping_add(u64::from(half_word(text, 0) << 3));
    joined(start, u64::from(half_word(text, length - 4)))
}

fn of_two_words(text: &[u8]) -> u64 {
    let length = text.len();
    let (start, end) = (word(text, 0), word(text, length - 8));
    let turned = end.wrapping_add(length as u64).rotate_right(length as u32);
    joined(start, turned) ^ end
}

fn of_four_words(text: &[u8]) -> u64 {
    let [zeroth, first, second, third] = PRIMES;
    let length = text.len();
    let start = word(text, 0).wrapping_mul(first);
    let next = word(text, 8);
    let end = word(text, length - 8).wrapping_mul(second);
    let before_end = word(text, length - 16).wrapping_mul(zeroth);
    let left = start
        .wrapping_sub(next)
        .rotate_right(43)
        .wrapping_add(end.rotate_right(30))
        .wrapping_add(before_end);
    let right = start
        .wrapping_add((next ^ third).rotate_right(20))
        .wrapping_sub(end)
        .wrapping_add(length as u64);
    joined(left, right)
}

fn half_of_a_block(start: u64, words: [u64; 3]) -> Pair {
    let [second, third, fourth] = words;
    let turned = start.wrapping_add(fourth).rotate_right(52);
    let next = start.wrapping_add(second);
    let last = next.wrapping_add(third);
    let gathered = start
        .rotate_right(37)
        .wrapping_add(next.rotate_right(7))
        .wrapping_add(last.rotate_right(31));
    Pair {
        first: last.wrapping_add(fourth),
        second: turned.wrapping_add(gathered),
    }
}

fn of_a_block(text: &[u8]) -> u64 {
    let [zeroth, _, second, _] = PRIMES;
    let length = text.len();
    let from_end = |distance| word(text, length - distance);
    let start = (length as u64)
        .wrapping_add(from_end(16))
        .wrapping_mul(zeroth)
        .wrapping_add(word(text, 0));
    let front = half_of_a_block(start, [8, 16, 24].map(|place| word(text, place)));
    let start = word(text, 16).wrapping_add(from_end(32));
    let fourth = word(text, 24).wrapping_add(from_end(8));
    let back = half_of_a_block(start, [from_end(24), from_end(16), fourth]);
    let left = front.first.wrapping_add(back.second).wrapping_mul(second);
    let right = back.first.wrapping_add(front.second).wrapping_mul(zeroth);
    let mixed = folded(left.wrapping_add(right)).wrapping_mul(zeroth);
    folded(mixed.wrapping_add(front.second)).wrapping_mul(second)
}

fn stirred(text: &[u8], place: usize, seeds: Pair) -> Pair {
    let [first, second, third, fourth] = [0, 8, 16, 24].map(|step| word(text, place + step));
    let start = seeds.first.wrapping_add(first);
    let turned = seeds
        .second
        .wrapping_add(start)
        .wrapping_add(fourth)
        .rotate_right(21);
    let last = start.wrapping_add(second).wrapping_add(third);
    Pair {
        first: last.wrapping_add(fourth),
        second: turned
            .wrapping_add(last.rotate_right(44))
            .wrapping_add(start),
    }
}

#[derive(Clone, Copy)]
struct Blend {
    x: u64,
    y: u64,
    z: u64,
    front: Pair,
    back: Pair,
}

impl Blend {
    fn begun(text: &[u8]) -> Self {
        let [_, first, _, _] = PRIMES;
        let length = text.len();
        let from_end = |distance| word(text, length - distance);
        let x = from_end(40);
        let y = from_end(16).wrapping_add(from_end(56));
        let z = joined(from_end(48).wrapping_add(length as u64), from_end(24));
        let seeds = Pair {
            first: length as u64,
            second: z,
        };
        let front = stirred(text, length - 64, seeds);
        let seeds = Pair {
            first: y.wrapping_add(first),
            second: x,
        };
        Self {
            x: x.wrapping_mul(first).wrapping_add(word(text, 0)),
            y,
            z,
            front,
            back: stirred(text, length - 32, seeds),
        }
    }

    fn with(self, block: &[u8]) -> Self {
        let [_, first, _, _] = PRIMES;
        let x = self
            .x
            .wrapping_add(self.y)
            .wrapping_add(self.front.first)
            .wrapping_add(word(block, 8))
            .rotate_right(37)
            .wrapping_mul(first)
            ^ self.back.second;
        let y = self
            .y
            .wrapping_add(self.front.second)
            .wrapping_add(word(block, 48))
            .rotate_right(42)
            .wrapping_mul(first)
            .wrapping_add(self.front.first)
            .wrapping_add(word(block, 40));
        let z = self
            .z
            .wrapping_add(self.back.first)
            .rotate_right(33)
            .wrapping_mul(first);
        let seeds = Pair {
            first: self.front.second.wrapping_mul(first),
            second: x.wrapping_add(self.back.first),
        };
        let front = stirred(block, 0, seeds);
        let seeds = Pair {
            first: z.wrapping_add(self.back.second),
            second: y.wrapping_add(word(block, 16)),
        };
        Self {
            x: z,
            y,
            z: x,
            front,
            back: stirred(block, 32, seeds),
        }
    }

    fn finished(self) -> u64 {
        let [_, first, _, _] = PRIMES;
        let left = joined(self.front.first, self.back.first)
            .wrapping_add(folded(self.y).wrapping_mul(first))
            .wrapping_add(self.z);
        let right = joined(self.front.second, self.back.second).wrapping_add(self.x);
        joined(left, right)
    }
}

pub fn scattered(text: &[u8]) -> u64 {
    let [_, _, empty, _] = PRIMES;
    match text.len() {
        0 => empty,
        1..=3 => of_tiny(text),
        4..=8 => of_short(text),
        9..=16 => of_two_words(text),
        17..=32 => of_four_words(text),
        33..=64 => of_a_block(text),
        length => {
            let blocks = text[..(length - 1) / BLOCK * BLOCK].chunks(BLOCK);
            blocks.fold(Blend::begun(text), Blend::with).finished()
        }
    }
}
