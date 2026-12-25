use bytes::Bytes;
use crustacean_core::version::Version;

const MARKER: [u8; 4] = (-1i32).to_le_bytes();
const HEADER_BYTES: usize = MARKER.len() + size_of::<i64>();

struct Run {
    header: [u8; HEADER_BYTES],
    frames: Vec<Bytes>,
}

#[derive(Default)]
pub struct Harvest {
    runs: Vec<Run>,
    length: usize,
}

impl Harvest {
    pub fn add(&mut self, version: Version, frames: Vec<Bytes>) {
        let number = version.0.to_le_bytes();
        let header = std::array::from_fn(|at| match at.checked_sub(MARKER.len()) {
            None => MARKER[at],
            Some(at) => number[at],
        });
        self.length += HEADER_BYTES + frames.iter().map(Bytes::len).sum::<usize>();
        self.runs.push(Run { header, frames });
    }

    pub fn append(&mut self, other: Self) {
        self.length += other.length;
        self.runs.extend(other.runs);
    }

    pub fn is_empty(&self) -> bool {
        self.runs.is_empty()
    }

    pub fn length(&self) -> usize {
        self.length
    }

    pub fn slices(&self) -> impl Iterator<Item = &[u8]> {
        self.runs.iter().flat_map(|run| {
            std::iter::once(run.header.as_slice()).chain(run.frames.iter().map(Bytes::as_ref))
        })
    }
}
