use std::ops::Range;

use crustacean_core::version::Version;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Place {
    pub epoch: i64,
    pub seqno: i64,
    pub segment: i64,
}

impl Place {
    fn joins(&self, other: &Self) -> bool {
        (self.epoch, self.seqno) == (other.epoch, other.seqno)
    }
}

#[derive(Clone, Debug, Default)]
pub struct Catalogue {
    order: Vec<usize>,
    places: Vec<Place>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Gap {
    pub epoch: i64,
    pub seqno: i64,
    pub expected: i64,
    pub found: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Search {
    pub gaps: Vec<Gap>,
    pub complete: Option<Vec<usize>>,
}

impl Catalogue {
    pub fn new(files: &[Place]) -> Self {
        let mut order: Vec<usize> = (0..files.len()).collect();
        order.sort_by_key(|index| {
            let place = &files[*index];
            (std::cmp::Reverse((place.epoch, place.seqno)), place.segment)
        });
        let places = order.iter().map(|index| files[*index]).collect();
        Self { order, places }
    }

    fn manifests(&self) -> impl Iterator<Item = Range<usize>> {
        self.places.chunk_by(Place::joins).scan(0, |begin, files| {
            let manifest = *begin..*begin + files.len();
            *begin = manifest.end;
            Some(manifest)
        })
    }

    fn gap(&self, manifest: &Range<usize>) -> Option<Gap> {
        self.places[manifest.clone()]
            .iter()
            .zip(0..)
            .find(|(place, expected)| place.segment != *expected)
            .map(|(place, expected)| Gap {
                epoch: place.epoch,
                seqno: place.seqno,
                expected,
                found: place.segment,
            })
    }

    pub fn latest(&self) -> Search {
        let gaps: Vec<Gap> = self
            .manifests()
            .map_while(|manifest| self.gap(&manifest))
            .collect();
        let complete = self
            .manifests()
            .nth(gaps.len())
            .map(|manifest| self.order[manifest].to_vec());
        Search { gaps, complete }
    }

    pub fn surplus(&self, retained: usize) -> &[usize] {
        self.manifests()
            .skip(retained)
            .last()
            .map_or(&[], |manifest| &self.order[manifest])
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(C)]
pub struct Tally {
    pub rows: i64,
    pub segments: i64,
    pub bytes: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Fill {
    Room,
    Full,
}

#[derive(Clone, Debug)]
pub struct Segments {
    largest: i64,
    pending: i64,
    written: Tally,
}

impl Segments {
    pub fn new(largest: i64) -> Self {
        Self {
            largest,
            pending: 0,
            written: Tally::default(),
        }
    }

    pub fn append(&mut self, bytes: i64) -> Fill {
        self.written.rows += 1;
        self.pending += bytes;
        match self.pending > self.largest {
            true => Fill::Full,
            false => Fill::Room,
        }
    }

    pub fn next(&self) -> i64 {
        self.written.segments + 1
    }

    pub fn flushed(&mut self, bytes: i64) {
        self.written.segments += 1;
        self.written.bytes += bytes;
        self.pending = 0;
    }

    pub fn written(&self) -> Tally {
        self.written
    }

    pub fn restart(&mut self) {
        *self = Self::new(self.largest);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum FileKind {
    Delta,
    Snapshot,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Stored {
    pub version: Version,
    pub bytes: i64,
    pub kind: FileKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Restorable {
    pub version: Version,
    pub bytes: i64,
}

impl Restorable {
    pub fn new(since: Version, files: &[Stored]) -> Self {
        let empty = Self {
            version: since,
            bytes: 1,
        };
        files.last().map_or(empty, |last| {
            let snapshot = files
                .iter()
                .rposition(|file| file.kind == FileKind::Snapshot)
                .unwrap_or_default();
            Self {
                version: last.version,
                bytes: files[snapshot..].iter().map(|file| file.bytes).sum(),
            }
        })
    }
}
