use std::{borrow::Cow, ops::Range};

use crustacean_core::{error::ErrorCode, interval::Interval};
use crustacean_runtime::fault::Fault;

use crate::{
    flat::{Field, Image, Layout, Position, Table, Tables, version_of},
    packed::Unpacker,
};

pub const FILE_VERSION: u64 = 0x0FDB_00B0_7200_0000;
const OLDEST_VERSION: u64 = 0x0FDB_00A2_0006_0001;
const TOO_NEW_VERSION: u64 = 0x0FDB_00B0_7500_0000;
const VERSION_MASK: u64 = 0x0FFF_FFFF_FFFF_FFFF;
const FORMAT: u16 = 1;

const FILE_IDENTIFIER: u32 = 3_828_201;
const INDEX_IDENTIFIER: u32 = 6_525_412;
const CHUNK_IDENTIFIER: u32 = 2_814_019;

const FILE_LAYOUTS: &[Layout] = &[
    Layout::ROOT,
    Layout::new(&[10, 13, 12, 4, 8]),
    Layout::new(&[16, 20, 16, 18, 19, 4, 8, 12]),
];
const INDEX_LAYOUTS: &[Layout] = &[Layout::ROOT, Layout::new(&[8, 12, 4, 8])];
const CHUNK_LAYOUTS: &[Layout] = &[Layout::ROOT, Layout::new(&[14, 18, 16, 4, 17, 8, 12])];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Snapshot,
    Deltas,
}

impl Kind {
    fn tag(self) -> u8 {
        match self {
            Self::Snapshot => b'S',
            Self::Deltas => b'D',
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Filter {
    Copy,
    Zstd,
}

impl Filter {
    fn tag(self) -> i32 {
        match self {
            Self::Copy => 0,
            Self::Zstd => 1,
        }
    }

    pub fn from_tag(tag: i32) -> Result<Self, ErrorCode> {
        match tag {
            0 => Ok(Self::Copy),
            1 => Ok(Self::Zstd),
            _ => Err(ErrorCode::NOT_IMPLEMENTED),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sealed {
    pub header: Vec<u8>,
    pub contents: Vec<u8>,
}

pub trait Cipher {
    fn seal(&self, plain: &[u8]) -> Result<Sealed, ErrorCode>;
    fn open(&self, header: &[u8], contents: &[u8]) -> Result<Vec<u8>, ErrorCode>;
}

pub trait Zstd {
    fn compress(&self, plain: &[u8]) -> Result<Vec<u8>, ErrorCode>;
    fn expand(&self, packed: &[u8]) -> Result<Vec<u8>, ErrorCode>;
}

#[derive(Clone, Copy)]
pub struct Wrapping<'a> {
    pub filter: Option<Filter>,
    pub zstd: &'a dyn Zstd,
    pub cipher: Option<&'a dyn Cipher>,
}

impl Wrapping<'_> {
    fn compress<'c>(&self, plain: &'c [u8]) -> Result<Cow<'c, [u8]>, ErrorCode> {
        match self.filter {
            Some(Filter::Zstd) => self.zstd.compress(plain).map(Cow::Owned),
            Some(Filter::Copy) | None => Ok(Cow::Borrowed(plain)),
        }
    }

    fn seal<'c>(&self, plain: Cow<'c, [u8]>) -> Result<Wrapped<'c>, ErrorCode> {
        match self.cipher {
            Some(cipher) => cipher.seal(&plain).map(|sealed| Wrapped {
                header: Some(sealed.header),
                contents: Cow::Owned(sealed.contents),
            }),
            None => Ok(Wrapped {
                header: None,
                contents: plain,
            }),
        }
    }
}

struct Wrapped<'a> {
    header: Option<Vec<u8>>,
    contents: Cow<'a, [u8]>,
}

impl Wrapped<'_> {
    fn put_header(&self, image: &mut Image) -> [Field; 2] {
        match &self.header {
            Some(header) => [Field::Byte(1), Field::Link(image.text(header))],
            None => [Field::Absent, Field::Absent],
        }
    }
}

struct Entry {
    key: Vec<u8>,
    offset: usize,
}

pub struct Contents {
    front: Image,
    body: Vec<u8>,
}

impl Contents {
    pub fn parts(&self) -> [&[u8]; 2] {
        [self.front.as_slice(), &self.body]
    }
}

pub struct Builder<'a> {
    kind: Kind,
    wrapping: Wrapping<'a>,
    entries: Vec<Entry>,
    body: Vec<u8>,
    image: Image,
}

impl<'a> Builder<'a> {
    pub fn new(kind: Kind, wrapping: Wrapping<'a>) -> Self {
        Self {
            kind,
            wrapping,
            entries: Vec::new(),
            body: Vec::new(),
            image: Image::new(CHUNK_LAYOUTS),
        }
    }

    pub fn add(&mut self, first: &[u8], plain: &[u8]) -> Result<(), ErrorCode> {
        let packed = self.wrapping.compress(plain)?;
        let wrapped = self.wrapping.seal(packed)?;
        self.image.clear();
        let [tag, link] = match self.wrapping.filter {
            Some(filter) => [Field::Byte(1), Field::Link(self.image.word(filter.tag()))],
            None => [Field::Absent, Field::Absent],
        };
        let [header_tag, header] = wrapped.put_header(&mut self.image);
        let contents = Field::Link(self.image.text(&wrapped.contents));
        let chunk = self
            .image
            .table(1, &[tag, link, header_tag, header, contents]);
        self.image.finish(chunk, CHUNK_IDENTIFIER, FILE_VERSION);
        self.mark(first);
        self.body.extend_from_slice(self.image.as_slice());
        Ok(())
    }

    pub fn finish(mut self, end: Option<&[u8]>) -> Result<Contents, ErrorCode> {
        if let Some(end) = end {
            self.mark(end);
        }
        let index = self.index();
        let wrapped = self.wrapping.seal(Cow::Borrowed(index.as_slice()))?;
        let draft = self.front(&wrapped, -1);
        let front = self.front(&wrapped, draft.as_slice().len() as i32);
        Ok(Contents {
            front,
            body: self.body,
        })
    }

    fn mark(&mut self, key: &[u8]) {
        self.entries.push(Entry {
            key: key.to_vec(),
            offset: self.body.len(),
        });
    }

    fn index(&self) -> Image {
        let mut image = Image::new(INDEX_LAYOUTS);
        let children: Vec<Position> = self
            .entries
            .iter()
            .map(|Entry { key, offset }| {
                let key = Field::Link(image.text(key));
                image.table(1, &[key, Field::Word(*offset as i32)])
            })
            .collect();
        let children = Field::Link(image.links(&children));
        let block = image.table(0, &[children]);
        image.finish(block, INDEX_IDENTIFIER, FILE_VERSION);
        image
    }

    fn front(&self, index: &Wrapped, chunks_start: i32) -> Image {
        let mut image = Image::new(FILE_LAYOUTS);
        let [tag, header] = index.put_header(&mut image);
        let contents = Field::Link(image.text(&index.contents));
        let index = Field::Link(image.table(1, &[tag, header, contents]));
        let file = image.table(
            2,
            &[
                Field::Short(FORMAT),
                Field::Byte(self.kind.tag()),
                Field::Absent,
                Field::Absent,
                index,
                Field::Word(chunks_start),
            ],
        );
        image.finish(file, FILE_IDENTIFIER, FILE_VERSION);
        image
    }
}

#[derive(Clone, Copy)]
pub struct Unwrapping<'a> {
    pub zstd: &'a dyn Zstd,
    pub cipher: Option<&'a dyn Cipher>,
}

impl Unwrapping<'_> {
    fn unseal<'c>(
        &self,
        header: Option<&[u8]>,
        contents: &'c [u8],
    ) -> Result<Cow<'c, [u8]>, ErrorCode> {
        match (header, self.cipher) {
            (None, _) => Ok(Cow::Borrowed(contents)),
            (Some(header), Some(cipher)) => cipher.open(header, contents).map(Cow::Owned),
            (Some(_), None) => Err(Fault::violated("an encrypted chunk comes with its keys").code),
        }
    }

    fn expand<'c>(
        &self,
        filter: Option<Filter>,
        packed: Cow<'c, [u8]>,
    ) -> Result<Cow<'c, [u8]>, ErrorCode> {
        match filter {
            Some(Filter::Zstd) => self.zstd.expand(&packed).map(Cow::Owned),
            Some(Filter::Copy) | None => Ok(packed),
        }
    }
}

#[track_caller]
fn whole<T>(part: Option<T>) -> Result<T, ErrorCode> {
    match part {
        Some(part) => Ok(part),
        None => Err(Fault::violated("a granule file has all its parts").code),
    }
}

fn check_version(version: u64) -> Result<(), ErrorCode> {
    (OLDEST_VERSION..TOO_NEW_VERSION)
        .contains(&(version & VERSION_MASK))
        .then_some(())
        .ok_or(ErrorCode::INCOMPATIBLE_PROTOCOL_VERSION)
}

fn root(image: &[u8], identifier: u32) -> Result<Table<'_>, ErrorCode> {
    check_version(whole(version_of(image))?)?;
    whole(Table::root(image, identifier))
}

fn header<'a>(table: &Table<'a>, tag: usize) -> Result<Option<&'a [u8]>, ErrorCode> {
    table
        .alternative(tag)
        .map(|link| whole(table.text(link)))
        .transpose()
}

pub struct Chunk<'a> {
    contents: Cow<'a, [u8]>,
    first: Vec<u8>,
}

impl Chunk<'_> {
    pub fn unpack(&self) -> Result<Unpacker<'_>, ErrorCode> {
        let mut unpacker = Unpacker(&self.contents);
        check_version(whole(unpacker.word())?)?;
        Ok(unpacker)
    }

    pub fn starts_with(&self, key: Option<&[u8]>) -> Result<(), ErrorCode> {
        whole(key.filter(|key| *key == self.first).map(|_| ()))
    }
}

pub struct Container<'a> {
    index: Cow<'a, [u8]>,
    chunks: &'a [u8],
    unwrapping: Unwrapping<'a>,
}

impl<'a> Container<'a> {
    pub fn open(file: &'a [u8], kind: Kind, unwrapping: Unwrapping<'a>) -> Result<Self, ErrorCode> {
        let front = root(file, FILE_IDENTIFIER)?;
        let index = whole(front.table(4))?;
        let contents = index.text(2).unwrap_or_default();
        let index = unwrapping.unseal(header(&index, 0)?, contents)?;
        front
            .short(0)
            .filter(|format| *format == FORMAT)
            .ok_or(ErrorCode::UNSUPPORTED_FORMAT_VERSION)?;
        whole(front.byte(1).filter(|tag| *tag == kind.tag()))?;
        let chunks = front
            .word(5)
            .and_then(|start| usize::try_from(start).ok())
            .and_then(|start| file.get(start..));
        Ok(Self {
            index,
            chunks: whole(chunks)?,
            unwrapping,
        })
    }

    pub fn chunks_touching(&self, range: Interval) -> Result<Vec<Chunk<'a>>, ErrorCode> {
        let directory = self.directory()?;
        directory
            .touching(range)?
            .map(|index| self.chunk(&directory, index))
            .collect()
    }

    pub fn chunks(&self) -> Result<Vec<Chunk<'a>>, ErrorCode> {
        let directory = self.directory()?;
        (0..directory.chunks())
            .map(|index| self.chunk(&directory, index))
            .collect()
    }

    fn directory(&self) -> Result<Directory<'_>, ErrorCode> {
        let block = root(&self.index, INDEX_IDENTIFIER)?;
        let children = whole(block.tables(0))?;
        whole((children.count() != 1).then_some(Directory(children)))
    }

    fn chunk(&self, directory: &Directory, index: usize) -> Result<Chunk<'a>, ErrorCode> {
        let extent = directory.offset(index)?..directory.offset(index + 1)?;
        let image = root(whole(self.chunks.get(extent))?, CHUNK_IDENTIFIER)?;
        let filter = image
            .alternative(0)
            .map(|link| whole(image.linked_word(link)).and_then(Filter::from_tag))
            .transpose()?;
        let contents = image.text(4).unwrap_or_default();
        let packed = self.unwrapping.unseal(header(&image, 2)?, contents)?;
        Ok(Chunk {
            contents: self.unwrapping.expand(filter, packed)?,
            first: directory.key(index)?.to_vec(),
        })
    }
}

struct Directory<'a>(Tables<'a>);

impl<'a> Directory<'a> {
    fn chunks(&self) -> usize {
        self.0.count().saturating_sub(1)
    }

    fn key(&self, index: usize) -> Result<&'a [u8], ErrorCode> {
        whole(self.0.get(index).and_then(|child| child.text(0)))
    }

    fn offset(&self, index: usize) -> Result<usize, ErrorCode> {
        whole(self.0.get(index).and_then(|child| child.word(1)))
            .map(|offset| offset as u32 as usize)
    }

    fn touching(&self, range: Interval) -> Result<Range<usize>, ErrorCode> {
        let after = self.first_where(|key| key > range.begin())?;
        let end = self.first_where(|key| key >= range.end())?;
        Ok(after.saturating_sub(1)..end.min(self.chunks()))
    }

    fn first_where(&self, found: impl Fn(&[u8]) -> bool) -> Result<usize, ErrorCode> {
        let mut span = 0..self.0.count();
        while !span.is_empty() {
            let middle = span.start + span.len() / 2;
            span = match found(self.key(middle)?) {
                true => span.start..middle,
                false => middle + 1..span.end,
            };
        }
        Ok(span.start)
    }
}
