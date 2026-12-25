use crustacean_core::error::ErrorCode;

use crate::{
    container::{Builder, Contents, FILE_VERSION, Kind, Wrapping},
    packed::put_count,
};

#[derive(Clone, Copy, Debug)]
pub struct ChunkBytes(pub usize);

struct Open<'k> {
    first: &'k [u8],
    contents: Vec<u8>,
    count: usize,
    bytes: usize,
}

pub struct Chunker<'a, 'k> {
    builder: Builder<'a>,
    target: ChunkBytes,
    open: Option<Open<'k>>,
}

const COUNT_START: usize = FILE_VERSION.to_le_bytes().len();
const CONTENTS_START: usize = COUNT_START + size_of::<u32>();

impl<'k> Open<'k> {
    fn new(first: &'k [u8]) -> Self {
        let mut contents = FILE_VERSION.to_le_bytes().to_vec();
        put_count(&mut contents, 0);
        Self {
            first,
            contents,
            count: 0,
            bytes: 0,
        }
    }

    fn close(mut self) -> (&'k [u8], Vec<u8>) {
        let count = (self.count as u32).to_le_bytes();
        self.contents[COUNT_START..CONTENTS_START].copy_from_slice(&count);
        (self.first, self.contents)
    }
}

impl<'a, 'k> Chunker<'a, 'k> {
    pub fn new(kind: Kind, target: ChunkBytes, wrapping: Wrapping<'a>) -> Self {
        Self {
            builder: Builder::new(kind, wrapping),
            target,
            open: None,
        }
    }

    pub fn add(
        &mut self,
        key: &'k [u8],
        bytes: usize,
        pack: impl FnOnce(&mut Vec<u8>),
    ) -> Result<(), ErrorCode> {
        let open = self.open.get_or_insert_with(|| Open::new(key));
        pack(&mut open.contents);
        open.count += 1;
        open.bytes += bytes;
        match open.bytes >= self.target.0 {
            true => self.close(),
            false => Ok(()),
        }
    }

    pub fn finish(mut self, end: Option<&[u8]>) -> Result<Contents, ErrorCode> {
        self.close()?;
        self.builder.finish(end)
    }

    fn close(&mut self) -> Result<(), ErrorCode> {
        match self.open.take().map(Open::close) {
            Some((first, contents)) => self.builder.add(first, &contents),
            None => Ok(()),
        }
    }
}
