use crustacean_core::error::ErrorCode;
use crustacean_runtime::fault::Fault;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Heat {
    Normal,
    WriteHot,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Occasion {
    FirstSplit,
    Growth,
}

pub fn threshold(target: i64, heat: Heat, occasion: Occasion) -> i64 {
    let grown = match occasion {
        Occasion::FirstSplit => target,
        Occasion::Growth => target * 4 / 3,
    };
    match heat {
        Heat::Normal => grown,
        Heat::WriteHot => grown / 3,
    }
}

pub fn thin_out(points: usize, kept: usize) -> Result<Vec<usize>, ErrorCode> {
    (kept <= points)
        .then(|| middle_out(0, points, kept))
        .ok_or_else(|| Fault::violated("no more points are kept than there are").code)
}

fn middle_out(first: usize, end: usize, kept: usize) -> Vec<usize> {
    match (kept, end - first) {
        (0, _) => Vec::new(),
        (kept, available) if kept == available => (first..end).collect(),
        _ => {
            let middle = (first + end) / 2;
            let before = (kept - 1) / 2;
            let mut chosen = middle_out(first, middle, before);
            chosen.push(middle);
            chosen.extend(middle_out(middle + 1, end, kept - before - 1));
            chosen
        }
    }
}
