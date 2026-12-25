use crustacean_runtime::fault::Fault;

use crate::tree::{Reach, Tree, TreeMut};

pub const HEADER_SIZE: usize = 6;
pub const LEAF_HEIGHT: u8 = 1;
pub const LOWEST_BRANCH_HEIGHT: u8 = 2;

const TREE_OFFSET: usize = 0;
const HEIGHT: usize = 1;
const RECORD_BYTES: usize = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Leaf,
    Branch,
}

impl Kind {
    pub fn at_height(height: u8) -> Self {
        match height {
            LEAF_HEIGHT => Self::Leaf,
            _ => Self::Branch,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Node<'a>(&'a [u8]);

impl<'a> Node<'a> {
    pub fn new(bytes: &'a [u8]) -> Self {
        Self(bytes)
    }

    pub fn checked(bytes: &'a [u8], reach: Reach) -> Result<Self, Fault> {
        let node = Self(bytes);
        let space = bytes
            .get(..HEADER_SIZE)
            .filter(|header| header[HEIGHT] >= LEAF_HEIGHT)
            .and_then(|header| bytes.get(usize::from(header[TREE_OFFSET])..))
            .ok_or_else(|| Fault::violated("a stored page has a header"))?;
        Tree::checked(space, reach).map(|_| node)
    }

    pub fn height(self) -> u8 {
        self.0[HEIGHT]
    }

    pub fn kind(self) -> Kind {
        Kind::at_height(self.height())
    }

    pub fn record_bytes(self) -> usize {
        let bytes = &self.0[RECORD_BYTES..HEADER_SIZE];
        u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as usize
    }

    pub fn tree(self) -> Tree<'a> {
        Tree::new(&self.0[usize::from(self.0[TREE_OFFSET])..])
    }

    pub fn size(self) -> usize {
        usize::from(self.0[TREE_OFFSET]) + self.tree().size()
    }
}

pub struct NodeMut<'a>(&'a mut [u8]);

impl<'a> NodeMut<'a> {
    pub fn new(bytes: &'a mut [u8]) -> Self {
        Self(bytes)
    }

    pub fn format(bytes: &'a mut [u8], height: u8, record_bytes: usize) -> Self {
        bytes[TREE_OFFSET] = HEADER_SIZE as u8;
        bytes[HEIGHT] = height;
        let mut node = Self(bytes);
        node.set_record_bytes(record_bytes);
        node
    }

    pub fn view(&self) -> Node<'_> {
        Node(self.0)
    }

    pub fn space(&mut self) -> &mut [u8] {
        let start = usize::from(self.0[TREE_OFFSET]);
        &mut self.0[start..]
    }

    pub fn tree(&mut self) -> TreeMut<'_> {
        TreeMut::new(self.space())
    }

    pub fn gain(&mut self, bytes: usize) {
        self.set_record_bytes(self.view().record_bytes().wrapping_add(bytes));
    }

    pub fn lose(&mut self, bytes: usize) {
        self.set_record_bytes(self.view().record_bytes().wrapping_sub(bytes));
    }

    fn set_record_bytes(&mut self, bytes: usize) {
        self.0[RECORD_BYTES..HEADER_SIZE].copy_from_slice(&(bytes as u32).to_le_bytes());
    }
}
