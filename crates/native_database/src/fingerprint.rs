const FIRST: u64 = 0xc3a5_c85c_97cb_3127;
const SECOND: u64 = 0xb492_b66f_be98_f273;
const THIRD: u64 = 0x9ae1_6a3b_2f90_404f;
const FOURTH: u64 = 0xc949_d7c7_509e_6557;
const MIXER: u64 = 0x9ddf_ea08_eb38_2d69;
const WORD: usize = 8;
const HALF_WORD: usize = 4;
const BLOCK: usize = 64;

fn word(text: &[u8], at: usize) -> u64 {
    let bytes = text[at..at + WORD].iter().rev();
    bytes.fold(0, |word, byte| word << 8 | u64::from(*byte))
}

fn half_word(text: &[u8], at: usize) -> u32 {
    let bytes = text[at..at + HALF_WORD].iter().rev();
    bytes.fold(0, |word, byte| word << 8 | u32::from(*byte))
}

fn shifted(number: u64) -> u64 {
    number ^ number >> 47
}

fn joined(first: u64, second: u64) -> u64 {
    let half = shifted((first ^ second).wrapping_mul(MIXER));
    shifted((second ^ half).wrapping_mul(MIXER)).wrapping_mul(MIXER)
}

fn sum(numbers: &[u64]) -> u64 {
    numbers
        .iter()
        .fold(0, |sum, number| sum.wrapping_add(*number))
}

fn of_short(text: &[u8]) -> u64 {
    let length = text.len();
    match length {
        0 => THIRD,
        1..4 => {
            let byte = |at: usize| u32::from(text[at]);
            let start = byte(0) + (byte(length / 2) << 8);
            let end = length as u32 + (byte(length - 1) << 2);
            let [start, end] = [
                u64::from(start).wrapping_mul(THIRD),
                u64::from(end).wrapping_mul(FOURTH),
            ];
            shifted(start ^ end).wrapping_mul(THIRD)
        }
        4..=8 => {
            let (start, end) = (half_word(text, 0), half_word(text, length - HALF_WORD));
            joined(length as u64 + u64::from(start << 3), end.into())
        }
        _ => {
            let (start, end) = (word(text, 0), word(text, length - WORD));
            let turned = end.wrapping_add(length as u64).rotate_right(length as u32);
            joined(start, turned) ^ end
        }
    }
}

fn of_medium(text: &[u8]) -> u64 {
    let length = text.len();
    let a = word(text, 0).wrapping_mul(SECOND);
    let b = word(text, 8);
    let c = word(text, length - 8).wrapping_mul(THIRD);
    let d = word(text, length - 16).wrapping_mul(FIRST);
    let first = sum(&[a.wrapping_sub(b).rotate_right(43), c.rotate_right(30), d]);
    let turned = (b ^ FOURTH).rotate_right(20);
    let second = sum(&[a, turned, length as u64]).wrapping_sub(c);
    joined(first, second)
}

#[derive(Clone, Copy)]
struct Pair {
    first: u64,
    second: u64,
}

fn half_of_long(seed: u64, middle: [u64; 2], end: u64) -> Pair {
    let turned = seed.wrapping_add(end).rotate_right(52);
    let a = seed.wrapping_add(middle[0]);
    let c = seed.rotate_right(37).wrapping_add(a.rotate_right(7));
    let a = a.wrapping_add(middle[1]);
    Pair {
        first: a.wrapping_add(end),
        second: sum(&[turned, a.rotate_right(31), c]),
    }
}

fn of_long(text: &[u8]) -> u64 {
    let length = text.len();
    let before = |distance| word(text, length - distance);
    let scaled = (length as u64).wrapping_add(before(16)).wrapping_mul(FIRST);
    let start = half_of_long(
        word(text, 0).wrapping_add(scaled),
        [word(text, 8), word(text, 16)],
        word(text, 24),
    );
    let end = half_of_long(
        word(text, 16).wrapping_add(before(32)),
        [before(24), before(16)],
        word(text, 24).wrapping_add(before(8)),
    );
    let first = start.first.wrapping_add(end.second).wrapping_mul(THIRD);
    let second = end.first.wrapping_add(start.second).wrapping_mul(FIRST);
    let mixed = shifted(first.wrapping_add(second)).wrapping_mul(FIRST);
    shifted(mixed.wrapping_add(start.second)).wrapping_mul(THIRD)
}

fn seeded(text: &[u8], at: usize, first: u64, second: u64) -> Pair {
    let [w, x, y, z] = [0, 8, 16, 24].map(|offset| word(text, at + offset));
    let first = first.wrapping_add(w);
    let turned = sum(&[second, first, z]).rotate_right(21);
    let whole = sum(&[first, x, y]);
    Pair {
        first: whole.wrapping_add(z),
        second: sum(&[turned, whole.rotate_right(44), first]),
    }
}

#[derive(Clone, Copy)]
struct State {
    v: Pair,
    w: Pair,
    x: u64,
    y: u64,
    z: u64,
}

impl State {
    fn starting(text: &[u8]) -> Self {
        let length = text.len();
        let before = |distance| word(text, length - distance);
        let x = before(40);
        let y = before(16).wrapping_add(before(56));
        let z = joined(before(48).wrapping_add(length as u64), before(24));
        Self {
            v: seeded(text, length - 64, length as u64, z),
            w: seeded(text, length - 32, y.wrapping_add(SECOND), x),
            x: x.wrapping_mul(SECOND).wrapping_add(word(text, 0)),
            y,
            z,
        }
    }

    fn after(self, block: &[u8]) -> Self {
        let Self { v, w, x, y, z } = self;
        let scaled = |numbers: &[u64], turns| sum(numbers).rotate_right(turns).wrapping_mul(SECOND);
        let x = scaled(&[x, y, v.first, word(block, 8)], 37) ^ w.second;
        let y = scaled(&[y, v.second, word(block, 48)], 42);
        let y = sum(&[y, v.first, word(block, 40)]);
        let z = scaled(&[z, w.first], 33);
        let v = seeded(
            block,
            0,
            v.second.wrapping_mul(SECOND),
            x.wrapping_add(w.first),
        );
        let w = seeded(
            block,
            32,
            z.wrapping_add(w.second),
            y.wrapping_add(word(block, 16)),
        );
        Self {
            v,
            w,
            x: z,
            y,
            z: x,
        }
    }

    fn finished(self) -> u64 {
        let Self { v, w, x, y, z } = self;
        let first = sum(&[joined(v.first, w.first), shifted(y).wrapping_mul(SECOND), z]);
        joined(first, joined(v.second, w.second).wrapping_add(x))
    }
}

pub fn fingerprint(text: &[u8]) -> u64 {
    match text.len() {
        0..=16 => of_short(text),
        17..=32 => of_medium(text),
        33..=64 => of_long(text),
        length => {
            let blocks = text[..(length - 1) / BLOCK * BLOCK].chunks_exact(BLOCK);
            blocks.fold(State::starting(text), State::after).finished()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_text_has_the_fingerprint_that_the_original_programs_give_it() {
        let text = b"town:hallAbCdEfGhIjKlMnOpQrStUvWxYz0123456789@127.0.0.1:4500,\
                     127.0.0.1:4501,127.0.0.1:4502,127.0.0.1:4503,10.1.2.3:4504";
        let known = [
            (0, 0x9ae1_6a3b_2f90_404f),
            (1, 0x7cac_0bd1_a28a_3c29),
            (3, 0xdad8_2c4d_4fff_73f9),
            (4, 0xf9af_e0b5_9809_e113),
            (8, 0x5f71_165b_ef3c_dfa5),
            (9, 0xb88a_64ba_e7d3_22bb),
            (16, 0xe226_bf92_d2e3_374c),
            (17, 0x4578_b5f2_3a91_1335),
            (32, 0xbb3e_bae9_54b1_e750),
            (33, 0x49d1_f942_4e94_73c4),
            (64, 0x9f4b_20f8_0af7_9bc6),
            (65, 0x07f8_ab6f_3aac_9aff),
            (100, 0xace9_247f_0c1e_e124),
            (119, 0x700d_a6be_30ca_cc88),
        ];
        for (length, expected) in known {
            assert_eq!(fingerprint(&text[..length]), expected, "{length}");
        }
    }
}
