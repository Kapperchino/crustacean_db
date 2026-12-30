const K0: u64 = 0xc3a5_c85c_97cb_3127;
const K1: u64 = 0xb492_b66f_be98_f273;
const K2: u64 = 0x9ae1_6a3b_2f90_404f;
const K3: u64 = 0xc949_d7c7_509e_6557;
const BLOCK: usize = 64;

#[derive(Clone, Copy)]
struct Pair {
    first: u64,
    second: u64,
}

fn word(text: &[u8], at: usize) -> u64 {
    let bytes = text[at..].first_chunk().copied();
    bytes.map_or(0, u64::from_le_bytes)
}

fn half(text: &[u8], at: usize) -> u32 {
    let bytes = text[at..].first_chunk().copied();
    bytes.map_or(0, u32::from_le_bytes)
}

fn times(left: u64, right: u64) -> u64 {
    left.wrapping_mul(right)
}

fn sum<const N: usize>(parts: [u64; N]) -> u64 {
    parts.into_iter().fold(0, u64::wrapping_add)
}

fn mixed(value: u64) -> u64 {
    value ^ (value >> 47)
}

fn joined(first: u64, second: u64) -> u64 {
    const FACTOR: u64 = 0x9ddf_ea08_eb38_2d69;
    let first = mixed(times(first ^ second, FACTOR));
    times(mixed(times(second ^ first, FACTOR)), FACTOR)
}

fn tiny(text: &[u8]) -> u64 {
    let length = text.len();
    match length {
        0 => K2,
        1..4 => {
            let byte = |at: usize| u32::from(text[at]);
            let low = byte(0) + (byte(length >> 1) << 8);
            let high = length as u32 + (byte(length - 1) << 2);
            times(mixed(times(low.into(), K2) ^ times(high.into(), K3)), K2)
        }
        4..=8 => {
            let first = u64::from(half(text, 0) << 3);
            joined(length as u64 + first, half(text, length - 4).into())
        }
        _ => {
            let (first, last) = (word(text, 0), word(text, length - 8));
            let turned = last.wrapping_add(length as u64);
            joined(first, turned.rotate_right(length as u32)) ^ last
        }
    }
}

fn short(text: &[u8]) -> u64 {
    let length = text.len();
    let a = times(word(text, 0), K1);
    let b = word(text, 8);
    let c = times(word(text, length - 8), K2);
    let d = times(word(text, length - 16), K0);
    joined(
        sum([a.wrapping_sub(b).rotate_right(43), c.rotate_right(30), d]),
        sum([a, (b ^ K3).rotate_right(20), length as u64]).wrapping_sub(c),
    )
}

fn quarter(start: u64, middle: u64, further: u64, last: u64) -> Pair {
    let next = start.wrapping_add(middle);
    let end = next.wrapping_add(further);
    let turned = [
        start.wrapping_add(last).rotate_right(52),
        start.rotate_right(37),
    ];
    let turned = sum([turned[0], turned[1], next.rotate_right(7)]);
    Pair {
        first: end.wrapping_add(last),
        second: turned.wrapping_add(end.rotate_right(31)),
    }
}

fn middling(text: &[u8]) -> u64 {
    let length = text.len();
    let start = times((length as u64).wrapping_add(word(text, length - 16)), K0);
    let start = start.wrapping_add(word(text, 0));
    let last = word(text, 24);
    let v = quarter(start, word(text, 8), word(text, 16), last);
    let start = word(text, 16).wrapping_add(word(text, length - 32));
    let last = last.wrapping_add(word(text, length - 8));
    let w = quarter(
        start,
        word(text, length - 24),
        word(text, length - 16),
        last,
    );
    let rest = sum([
        times(v.first.wrapping_add(w.second), K2),
        times(w.first.wrapping_add(v.second), K0),
    ]);
    times(mixed(times(mixed(rest), K0).wrapping_add(v.second)), K2)
}

fn weak(text: &[u8], at: usize, first: u64, second: u64) -> Pair {
    let [w, x, y, z] = [0, 8, 16, 24].map(|offset| word(text, at + offset));
    let start = first.wrapping_add(w);
    let turned = sum([second, start, z]).rotate_right(21);
    let end = sum([start, x, y]);
    Pair {
        first: end.wrapping_add(z),
        second: sum([turned, end.rotate_right(44), start]),
    }
}

struct Long {
    x: u64,
    y: u64,
    z: u64,
    v: Pair,
    w: Pair,
}

impl Long {
    fn new(text: &[u8]) -> Self {
        let length = text.len();
        let size = length as u64;
        let x = word(text, length - 40);
        let y = word(text, length - 16).wrapping_add(word(text, length - 56));
        let z = joined(
            word(text, length - 48).wrapping_add(size),
            word(text, length - 24),
        );
        Self {
            v: weak(text, length - 64, size, z),
            w: weak(text, length - 32, y.wrapping_add(K1), x),
            x: times(x, K1).wrapping_add(word(text, 0)),
            y,
            z,
        }
    }

    fn with(self, block: &[u8]) -> Self {
        let Self { x, y, z, v, w } = self;
        let x = times(sum([x, y, v.first, word(block, 8)]).rotate_right(37), K1) ^ w.second;
        let y = times(sum([y, v.second, word(block, 48)]).rotate_right(42), K1);
        let y = sum([y, v.first, word(block, 40)]);
        let z = times(z.wrapping_add(w.first).rotate_right(33), K1);
        Self {
            v: weak(block, 0, times(v.second, K1), x.wrapping_add(w.first)),
            w: weak(
                block,
                32,
                z.wrapping_add(w.second),
                y.wrapping_add(word(block, 16)),
            ),
            x: z,
            y,
            z: x,
        }
    }

    fn digest(self) -> u64 {
        let Self { x, y, z, v, w } = self;
        joined(
            sum([joined(v.first, w.first), times(mixed(y), K1), z]),
            joined(v.second, w.second).wrapping_add(x),
        )
    }
}

pub fn digest(text: &[u8]) -> u64 {
    match text.len() {
        0..=16 => tiny(text),
        17..=32 => short(text),
        33..=64 => middling(text),
        length => {
            let whole = (length - 1) / BLOCK * BLOCK;
            let blocks = text[..whole].chunks(BLOCK);
            blocks.fold(Long::new(text), Long::with).digest()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_text_has_the_digest_the_original_library_gives_it() {
        const KNOWN: [(usize, u64); 14] = [
            (9, 17903887480613660863),
            (13, 7171496312294521116),
            (16, 4792503031981988765),
            (17, 3066476899485129956),
            (30, 15717690938975380029),
            (32, 7456567822909259589),
            (33, 15528099391685905670),
            (50, 14764734689578204089),
            (64, 4676104930639479557),
            (65, 14569787307115423711),
            (100, 1121562404311142532),
            (128, 548315366088411146),
            (129, 17052602027072416121),
            (200, 6605621282683509848),
        ];
        KNOWN.into_iter().for_each(|(length, expected)| {
            let bytes = (0..length).map(|at| b'0' + ((at * 7 + length) % 75) as u8);
            let text: Vec<u8> = bytes.collect();
            assert_eq!(digest(&text), expected, "{length}");
        });
    }
}
