use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, anyhow};
use crustacean_core::{mutation::Mutation, version::Version};
use serde::{Deserialize, Serialize};

const HEADER_LEN: usize = 8;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    pub version: Version,
    pub mutations: Vec<Mutation>,
}

impl Record {
    fn to_frame(&self) -> Result<Vec<u8>> {
        let payload = postcard::to_stdvec(self)?;
        let len = u32::try_from(payload.len()).context("log record exceeds 4 GiB")?;
        Ok([
            len.to_le_bytes().as_slice(),
            &crc32fast::hash(&payload).to_le_bytes(),
            &payload,
        ]
        .concat())
    }
}

enum Frame {
    Intact { record: Record, end: usize },
    Torn,
    Corrupt { offset: usize },
}

impl Frame {
    fn read(log: &[u8], offset: usize) -> Self {
        let remaining = &log[offset..];
        let payload = remaining
            .split_first_chunk::<4>()
            .and_then(|(len, rest)| {
                rest.split_first_chunk::<4>()
                    .map(|(crc, body)| (len, crc, body))
            })
            .and_then(|(len, crc, body)| {
                body.get(..u32::from_le_bytes(*len) as usize)
                    .map(|payload| (u32::from_le_bytes(*crc), payload))
            });
        match payload {
            None => Self::Torn,
            Some((crc, payload)) => {
                let end = offset + HEADER_LEN + payload.len();
                let record = Some(payload)
                    .filter(|payload| crc32fast::hash(payload) == crc)
                    .and_then(|payload| postcard::from_bytes(payload).ok());
                match record {
                    Some(record) => Self::Intact { record, end },
                    None if end == log.len() => Self::Torn,
                    None => Self::Corrupt { offset },
                }
            }
        }
    }

    fn end(&self) -> Option<usize> {
        match self {
            Self::Intact { end, .. } => Some(*end),
            Self::Torn | Self::Corrupt { .. } => None,
        }
    }
}

pub struct Recovery {
    pub wal: Wal,
    pub records: Vec<Record>,
}

pub struct Wal {
    path: PathBuf,
    file: File,
    len: usize,
}

impl Wal {
    pub fn open(path: &Path) -> Result<Recovery> {
        let mut file = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(path)
            .with_context(|| format!("opening log {}", path.display()))?;
        let mut log = Vec::new();
        file.read_to_end(&mut log)?;
        let frames: Vec<Frame> = std::iter::successors(Some(Frame::read(&log, 0)), |frame| {
            frame.end().map(|end| Frame::read(&log, end))
        })
        .collect();
        let len = frames
            .iter()
            .filter_map(Frame::end)
            .next_back()
            .unwrap_or(0);
        let records = frames
            .into_iter()
            .filter_map(|frame| match frame {
                Frame::Intact { record, .. } => Some(Ok(record)),
                Frame::Torn => None,
                Frame::Corrupt { offset } => Some(Err(anyhow!(
                    "log {} is corrupt at byte {offset}",
                    path.display()
                ))),
            })
            .collect::<Result<Vec<_>>>()?;
        file.set_len(len as u64)?;
        file.sync_all()?;
        sync_parent(path)?;
        Ok(Recovery {
            wal: Self {
                path: path.to_owned(),
                file,
                len,
            },
            records,
        })
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn append(&mut self, record: &Record) -> Result<()> {
        let frame = record.to_frame()?;
        self.file.write_all(&frame)?;
        self.file.sync_data()?;
        self.len += frame.len();
        Ok(())
    }

    pub fn replace_with(&mut self, record: &Record) -> Result<()> {
        let frame = record.to_frame()?;
        let staged = self.path.with_extension("staged");
        let mut file = File::create(&staged)?;
        file.write_all(&frame)?;
        file.sync_all()?;
        fs::rename(&staged, &self.path)?;
        sync_parent(&self.path)?;
        self.file = OpenOptions::new().append(true).open(&self.path)?;
        self.len = frame.len();
        Ok(())
    }
}

fn sync_parent(path: &Path) -> Result<()> {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    Ok(File::open(parent)?.sync_all()?)
}
