use std::ops::Range;

use crustacean_redwood_pager::platform::PageFile;
use crustacean_runtime::host::Operation;
use crustacean_storage::{
    host::{File, PageRun},
    page::{PAGE_SIZE, Page as Block},
};
use futures::FutureExt;

use crate::leaf::NativePage;

pub struct NativeFile<F>(pub F);

impl<F: File> PageFile<NativePage> for NativeFile<F> {
    fn size(&self) -> Operation<i64> {
        self.0.size()
    }

    fn read(&self, landing: &NativePage, range: Range<usize>, offset: i64) -> Operation<()> {
        let reading = self.0.read(offset, range.len().div_ceil(PAGE_SIZE));
        let landing = landing.clone();
        async move {
            let blocks = reading.await?;
            let bytes: Vec<u8> = blocks
                .iter()
                .flat_map(|block| block.as_bytes())
                .copied()
                .take(range.len())
                .collect();
            landing.fill(range.start, &bytes);
            Ok(())
        }
        .boxed_local()
    }

    fn write(&self, page: &NativePage, range: Range<usize>, offset: i64) -> Operation<()> {
        let bytes = page.copied(range);
        let (blocks, rest) = bytes.as_chunks::<PAGE_SIZE>();
        assert!(rest.is_empty(), "a page is written in whole blocks");
        let blocks: Vec<Block> = blocks.iter().copied().map(Block::from).collect();
        self.0.write(offset, PageRun::from(blocks))
    }

    fn truncate(&self, size: i64) -> Operation<()> {
        self.0.truncate(size)
    }

    fn sync(&self) -> Operation<()> {
        self.0.sync()
    }
}
