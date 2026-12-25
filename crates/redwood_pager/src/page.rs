use std::ops::Range;

use crustacean_runtime::fault::Fault;

use crate::ids::PageId;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Dimensions {
    pub logical: usize,
    pub physical: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct XorKey {
    pub key: u8,
    pub partner: u8,
}

impl XorKey {
    pub fn mask(self) -> u8 {
        !self.key ^ self.partner
    }
}

pub trait Page: Clone + 'static {
    fn dimensions(&self) -> Dimensions;
    fn read<R>(&self, inspect: impl FnOnce(&[u8]) -> R) -> R;
    fn write<R>(&self, change: impl FnOnce(&mut [u8]) -> R) -> R;
    fn duplicate(&self) -> Self;
    fn portion(&self, range: Range<usize>) -> Result<Self, Fault>;
    fn reveal(&self);
    fn xor_key(&self) -> XorKey;
    fn encrypt(&self, id: PageId) -> Result<(), Fault>;
    fn decrypt(&self, id: PageId) -> Result<(), Fault>;
}
