use std::rc::Rc;

use crate::{
    location::Location,
    page::{HEADER_SIZE, PAGE_SIZE, PAYLOAD_SIZE, Page},
};
use crustacean_runtime::fault::Fault;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verification {
    Full,
    LengthsOnly,
}

impl Verification {
    fn accepts(self, page: &Page) -> bool {
        match self {
            Self::Full => page.is_intact(),
            Self::LengthsOnly => page.is_plausible(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Extent {
    pub start: Location,
    pub end: Location,
}

impl Extent {
    pub fn first_page(&self) -> Location {
        self.start.page_start()
    }

    pub fn last_page(&self) -> Location {
        self.end.plus(-1).page_start()
    }

    pub fn page_count(&self) -> usize {
        self.last_page().pages_since(self.first_page()) as usize + 1
    }

    fn skipped(&self) -> usize {
        self.start.within_page().saturating_sub(HEADER_SIZE)
    }

    fn kept(&self) -> usize {
        match self.end.within_page() {
            0 => PAYLOAD_SIZE,
            offset => offset.saturating_sub(HEADER_SIZE),
        }
    }
}

pub struct Pages(Vec<Rc<Vec<Page>>>);

impl Pages {
    pub fn covering(extent: &Extent, runs: Vec<Rc<Vec<Page>>>) -> Option<Self> {
        let pages = Self(runs);
        let expected = (0..extent.page_count())
            .map(|index| extent.first_page().plus((index * PAGE_SIZE) as i64));
        let complete = pages.iter().map(Page::sequence).eq(expected);
        complete.then_some(pages)
    }

    fn iter(&self) -> impl Iterator<Item = &Page> {
        self.0.iter().flat_map(|run| run.iter())
    }
}

pub struct Excerpt {
    pages: Pages,
    extent: Extent,
}

impl Excerpt {
    pub fn new(pages: Pages, extent: Extent, verification: Verification) -> Result<Self, Fault> {
        let accepted = pages.iter().all(|page| verification.accepts(page));
        accepted.then_some(Self { pages, extent }).ok_or(Fault::IO)
    }

    pub fn slices(&self) -> impl Iterator<Item = &[u8]> {
        let last = self.extent.page_count() - 1;
        let (skipped, kept) = (self.extent.skipped(), self.extent.kept());
        self.pages
            .iter()
            .enumerate()
            .map(move |(index, page)| match (index, index == last) {
                (0, true) => &page.as_bytes()[HEADER_SIZE + skipped..HEADER_SIZE + kept],
                (0, false) => page.payload().get(skipped..).unwrap_or_default(),
                (_, false) => page.payload(),
                (_, true) => {
                    let payload = page.payload();
                    &payload[..kept.min(payload.len())]
                }
            })
    }

    pub fn length(&self) -> usize {
        self.slices().map(<[u8]>::len).sum()
    }
}
