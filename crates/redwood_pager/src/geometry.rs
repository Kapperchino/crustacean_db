use crate::{header::HEADER_BLOCK, page::Dimensions};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Geometry {
    pub page: Dimensions,
    pub extent_size: usize,
    pub extent_pages: u32,
}

impl Geometry {
    pub const HEADER: Dimensions = Dimensions {
        logical: HEADER_BLOCK,
        physical: HEADER_BLOCK,
    };

    pub fn new(page_size: usize, extent_size: usize) -> Self {
        let physical = page_size.div_ceil(HEADER_BLOCK) * HEADER_BLOCK;
        Self {
            page: Dimensions {
                logical: page_size,
                physical,
            },
            extent_size,
            extent_pages: extent_size.div_ceil(physical).max(1) as u32,
        }
    }

    pub fn block(&self, pages: usize) -> Dimensions {
        Dimensions {
            logical: self.page.logical * pages,
            physical: self.page.physical * pages,
        }
    }

    pub fn extent_bytes(&self) -> usize {
        self.page.physical * self.extent_pages as usize
    }
}
