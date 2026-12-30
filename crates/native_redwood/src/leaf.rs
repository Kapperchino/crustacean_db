use std::{
    cell::{OnceCell, RefCell},
    ops::Range,
    rc::Rc,
};

use crustacean_redwood_pager::{
    envelope::payload_range,
    ids::PageId,
    page::{Dimensions, Page, XorKey},
};
use crustacean_redwood_tree::{
    decoded::DecodeCache,
    pager::{Decoding, Domain, Page as Leaf},
};
use crustacean_runtime::fault::Fault;

#[derive(Clone, Default)]
pub enum Insight {
    #[default]
    Unchecked,
    Checked,
    Kept(Rc<DecodeCache>),
}

struct Sheet {
    dimensions: Dimensions,
    raw: RefCell<Vec<u8>>,
    payload: OnceCell<Rc<[u8]>>,
    insight: RefCell<Insight>,
}

#[derive(Clone)]
pub struct NativePage(Rc<Sheet>);

fn keyless() -> Fault {
    Fault::violated("a page is only encrypted by a store with keys")
}

impl NativePage {
    pub fn blank(dimensions: Dimensions) -> Self {
        Self::holding(dimensions, vec![0; dimensions.physical])
    }

    pub fn holding(dimensions: Dimensions, raw: Vec<u8>) -> Self {
        Self(Rc::new(Sheet {
            dimensions,
            raw: RefCell::new(raw),
            payload: OnceCell::new(),
            insight: RefCell::default(),
        }))
    }

    pub fn fill(&self, start: usize, bytes: &[u8]) {
        self.0.raw.borrow_mut()[start..start + bytes.len()].copy_from_slice(bytes);
    }

    pub fn copied(&self, range: Range<usize>) -> Vec<u8> {
        self.0.raw.borrow()[range].to_vec()
    }

    pub fn payload(&self) -> &[u8] {
        self.0
            .payload
            .get_or_init(|| self.read(|bytes| bytes[payload_range(bytes)].into()))
    }

    pub fn insight(&self) -> Insight {
        self.0.insight.borrow().clone()
    }

    pub fn learn(&self, insight: Insight) {
        self.0.insight.replace(insight);
    }
}

impl Page for NativePage {
    fn dimensions(&self) -> Dimensions {
        self.0.dimensions
    }

    fn read<R>(&self, inspect: impl FnOnce(&[u8]) -> R) -> R {
        inspect(&self.0.raw.borrow()[..self.0.dimensions.logical])
    }

    fn write<R>(&self, change: impl FnOnce(&mut [u8]) -> R) -> R {
        change(&mut self.0.raw.borrow_mut()[..self.0.dimensions.logical])
    }

    fn duplicate(&self) -> Self {
        Self::holding(self.0.dimensions, self.0.raw.borrow().clone())
    }

    fn portion(&self, range: Range<usize>) -> Result<Self, Fault> {
        let raw = self.0.raw.borrow();
        let portion = raw
            .get(range)
            .ok_or_else(|| Fault::violated("a portion lies inside its page"))?;
        let dimensions = Dimensions {
            logical: portion.len(),
            physical: portion.len(),
        };
        Ok(Self::holding(dimensions, portion.to_vec()))
    }

    fn reveal(&self) {}

    fn xor_key(&self) -> XorKey {
        XorKey { key: 0, partner: 0 }
    }

    fn encrypt(&self, _id: PageId) -> Result<(), Fault> {
        Err(keyless())
    }

    fn decrypt(&self, _id: PageId) -> Result<(), Fault> {
        Err(keyless())
    }
}

impl Leaf for NativePage {
    fn bytes(&self) -> &[u8] {
        self.payload()
    }

    fn domain(&self) -> Option<Domain> {
        None
    }

    fn decoding(&self) -> Decoding {
        match self.insight() {
            Insight::Unchecked => Decoding::Unchecked,
            Insight::Checked => Decoding::Checked,
            Insight::Kept(cache) => Decoding::Kept(cache),
        }
    }

    fn keep_checked(&self) {
        self.learn(Insight::Checked);
    }

    fn keep_decoding(&self, cache: &Rc<DecodeCache>) {
        self.learn(Insight::Kept(cache.clone()));
    }
}
