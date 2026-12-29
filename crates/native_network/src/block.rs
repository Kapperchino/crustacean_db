use std::{cell::UnsafeCell, ops::Range, rc::Rc};

use crustacean_transport::station::Block;

#[derive(Clone)]
pub struct NativeBlock(Rc<UnsafeCell<Box<[u8]>>>);

impl NativeBlock {
    pub fn empty(len: usize) -> Self {
        Self::from(vec![0; len])
    }

    pub fn write(&self, place: Range<usize>, fill: impl FnOnce(&mut [u8]) -> usize) -> usize {
        let bytes = unsafe { &mut *self.0.get() };
        fill(&mut bytes[place])
    }
}

impl From<Vec<u8>> for NativeBlock {
    fn from(bytes: Vec<u8>) -> Self {
        Self(Rc::new(UnsafeCell::new(bytes.into_boxed_slice())))
    }
}

impl Block for NativeBlock {
    fn bytes(&self, place: Range<usize>) -> &[u8] {
        let bytes = unsafe { &*self.0.get() };
        &bytes[place]
    }

    fn copy_from(&self, source: &Self, place: Range<usize>) {
        let copied = source.bytes(place);
        self.write(0..copied.len(), |target| {
            target.copy_from_slice(copied);
            copied.len()
        });
    }

    fn flip(&self, at: usize, bit: u32) {
        self.write(at..at + 1, |target| {
            target[0] ^= 1 << bit;
            1
        });
    }
}
