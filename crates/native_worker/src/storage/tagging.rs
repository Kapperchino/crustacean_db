use std::cell::RefCell;

use bytes::Bytes;
use crustacean_ratekeeper::{
    counter::{Sampling, TagCounter},
    tag::{Tag, TagName},
};
use crustacean_runtime::host::Host;
use crustacean_wire::interface::storage_state::BusyTag;

use crate::booth::tag;

pub const MEASURED_EVERY: f64 = 5.0;
const TRACKED: usize = 1;
const PAGE_BYTES: i64 = 4096;
const SAMPLING: Sampling = Sampling {
    sample_rate: 0.01,
    least_rate: 100,
};

pub struct Tagging<H>(RefCell<TagCounter<H>>);

fn cost(bytes: i64) -> u64 {
    let pages = (bytes.max(1) - 1) / PAGE_BYTES + 1;
    (pages * PAGE_BYTES).unsigned_abs()
}

fn unpacked(packed: &Bytes) -> Vec<Tag> {
    let mut rest = &packed[..];
    let names = std::iter::from_fn(|| {
        let (length, texts) = rest.split_first()?;
        let (text, others) = texts.split_at_checked(usize::from(*length))?;
        rest = others;
        Some(tag(&Bytes::copy_from_slice(text)))
    });
    names.collect()
}

impl<H: Host> Tagging<H> {
    pub fn new(host: H) -> Self {
        Self(RefCell::new(TagCounter::new(host, TRACKED)))
    }

    pub fn charge(&self, tags: Option<&Bytes>, bytes: i64) {
        tags.into_iter().for_each(|tags| {
            let tags = unpacked(tags);
            let mut counter = self.0.borrow_mut();
            counter.add(tags.iter().map(TagName::from), cost(bytes));
        });
    }

    pub fn measure(&self) {
        self.0.borrow_mut().start_interval(SAMPLING);
    }

    pub fn busiest(&self) -> Vec<BusyTag> {
        let counter = self.0.borrow();
        let busiest = counter.busiest().iter().map(|busy| BusyTag {
            tag: busy.tag.text().clone(),
            rate: busy.rate,
            fractional_busyness: busy.busyness,
        });
        busiest.collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn packed_tags_are_told_apart() {
        let packed = Bytes::from_static(b"\x03web\x05batch");
        let tags = unpacked(&packed);
        let texts: Vec<&[u8]> = tags.iter().map(Tag::as_bytes).collect();
        assert_eq!(texts, [&b"web"[..], b"batch"]);
    }

    #[test]
    fn every_read_costs_whole_pages() {
        let costs = [0, 1, 4096, 4097].map(cost);
        assert_eq!(costs, [4096, 4096, 4096, 8192]);
    }
}
