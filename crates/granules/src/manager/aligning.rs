use bytes::Bytes;

const END: u8 = 0x00;
const ESCAPE: u8 = 0xff;
const ZERO: u8 = 0x14;

fn text_end(packed: &[u8], from: usize) -> usize {
    match packed.get(from..from + 2) {
        Some([END, ESCAPE]) => text_end(packed, from + 2),
        Some([END, _]) | None => from,
        Some(_) => text_end(packed, from + 1),
    }
}

fn element_end(packed: &[u8], start: usize) -> Option<usize> {
    match packed[start] {
        0x01 | 0x02 => Some(text_end(packed, start + 1) + 1),
        code @ 0x0c..=0x1c => Some(start + usize::from(code.abs_diff(ZERO)) + 1),
        END | 0x26 | 0x27 => Some(start + 1),
        0x20 => Some(start + 5),
        0x21 => Some(start + 9),
        0x33 => Some(start + 13),
        0x40..=0x4f => Some(packed.len()),
        _ => None,
    }
}

fn element_starts(packed: &[u8]) -> Option<Vec<usize>> {
    let mut starts = Vec::new();
    let mut reached = Some(0);
    while let Some(start) = reached.filter(|start| *start < packed.len()) {
        starts.push(start);
        reached = element_end(packed, start);
    }
    let end = reached?;
    if end > packed.len() {
        starts.pop();
    }
    Some(starts)
}

pub fn without_last_elements(key: Bytes, omitted: usize) -> Bytes {
    let starts = element_starts(&key).unwrap_or_default();
    match starts.len().checked_sub(omitted) {
        Some(kept) if kept > 0 && omitted > 0 => key.slice(..starts[kept]),
        _ => key,
    }
}
