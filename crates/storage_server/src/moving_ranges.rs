use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::fault::Fault;

use crate::feed::{Audience, Clip};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Touch<'a> {
    Key(&'a [u8]),
    Clear { begin: &'a [u8], end: &'a [u8] },
}

pub fn affected<'a>(
    ranges: impl IntoIterator<Item = Audience<'a>>,
    touch: Touch<'a>,
) -> Result<Option<usize>, Fault> {
    let touched = ranges
        .into_iter()
        .map(|range| match touch {
            Touch::Key(key) => range.clip_key(key),
            Touch::Clear { begin, end } => range.clip_range(begin, end),
        })
        .enumerate()
        .find(|(_, clip)| *clip != Clip::Outside);
    match touched {
        None => Ok(None),
        Some((index, Clip::Whole)) => Ok(Some(index)),
        Some(_) => Err(Fault::violated("a clear stays within one moving range")),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Admission {
    Known,
    Added(usize),
}

pub fn admit(ranges: &[KeyRange], range: &KeyRange) -> Result<Admission, Fault> {
    match ranges.iter().find(|known| known.intersects(range)) {
        Some(known) if known == range => Ok(Admission::Known),
        Some(_) => Err(Fault::violated("moving ranges do not overlap")),
        None => {
            Ok(Admission::Added(ranges.partition_point(|known| {
                endpoints(known) < endpoints(range)
            })))
        }
    }
}

fn endpoints(range: &KeyRange) -> (&Bytes, &Bytes) {
    (range.begin(), range.end())
}
