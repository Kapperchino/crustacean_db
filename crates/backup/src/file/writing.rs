use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::fault::Fault;

use crate::{
    file::{
        depot::Tenants,
        encrypted::{EncryptedBlocks, Vault},
    },
    services::LogFile,
};

const LOG_VERSION: [u8; 4] = 2001_u32.to_le_bytes();
const RANGE_VERSION: [u8; 4] = 1001_u32.to_le_bytes();
const PADDING: u8 = 0xff;
const LENGTH_BYTES: i64 = 4;
const CROWDED: Fault = Fault::genuine(ErrorCode(2313));

struct Blocks<F> {
    file: F,
    size: i64,
    end: i64,
}

impl<F: LogFile> Blocks<F> {
    fn new(file: F, size: i64) -> Self {
        Self { file, size, end: 0 }
    }

    fn has_room(&self, bytes: i64) -> bool {
        self.file.size() + bytes <= self.end
    }

    async fn pad(&self) -> Result<(), Fault> {
        match self.end - self.file.size() {
            left @ 1.. => self.file.append(vec![PADDING; left as usize].into()).await,
            _ => Ok(()),
        }
    }

    async fn begin(&mut self, version: [u8; 4]) -> Result<(), Fault> {
        self.pad().await?;
        self.end += self.size;
        self.file.append(Bytes::copy_from_slice(&version)).await
    }

    async fn write(&self, text: &Bytes) -> Result<(), Fault> {
        let length = (text.len() as u32).to_be_bytes();
        self.file.append(Bytes::copy_from_slice(&length)).await?;
        self.file.append(text.clone()).await
    }
}

fn written_bytes(texts: &[&Bytes]) -> i64 {
    texts
        .iter()
        .map(|text| LENGTH_BYTES + text.len() as i64)
        .sum()
}

pub struct LogBlocks<F>(Blocks<F>);

impl<F: LogFile> LogBlocks<F> {
    pub fn new(file: F, block_bytes: i64) -> Self {
        Self(Blocks::new(file, block_bytes))
    }

    pub async fn write_row(&mut self, key: &Bytes, value: &Bytes) -> Result<(), Fault> {
        if !self.0.has_room(written_bytes(&[key, value])) {
            self.0.begin(LOG_VERSION).await?;
        }
        self.0.write(key).await?;
        self.0.write(value).await?;
        match self.0.has_room(0) {
            true => Ok(()),
            false => Err(CROWDED),
        }
    }
}

pub struct RangeBlocks<F> {
    blocks: Blocks<F>,
    last_key: Bytes,
    last_value: Bytes,
}

impl<F: LogFile> RangeBlocks<F> {
    pub fn new(file: F, block_bytes: i64) -> Self {
        Self {
            blocks: Blocks::new(file, block_bytes),
            last_key: Bytes::new(),
            last_value: Bytes::new(),
        }
    }

    async fn ensure_room(&mut self, bytes: i64) -> Result<(), Fault> {
        match self.blocks.has_room(bytes) {
            true => Ok(()),
            false => {
                self.blocks.begin(RANGE_VERSION).await?;
                if self.blocks.end > self.blocks.size {
                    self.blocks.write(&self.last_key).await?;
                    self.blocks.write(&self.last_key).await?;
                    self.blocks.write(&self.last_value).await?;
                }
                match self.blocks.has_room(bytes) {
                    true => Ok(()),
                    false => Err(CROWDED),
                }
            }
        }
    }

    pub async fn write_row(&mut self, key: &Bytes, value: &Bytes) -> Result<(), Fault> {
        self.ensure_room(written_bytes(&[key, value])).await?;
        self.blocks.write(key).await?;
        self.blocks.write(value).await?;
        self.last_key = key.clone();
        self.last_value = value.clone();
        Ok(())
    }

    pub async fn write_key(&mut self, key: &Bytes) -> Result<(), Fault> {
        self.ensure_room(written_bytes(&[key])).await?;
        self.blocks.write(key).await
    }
}

pub enum RangeWriter<F, V: Vault, T> {
    Plain(RangeBlocks<F>),
    Sealed(EncryptedBlocks<F, V, T>),
}

impl<F: LogFile, V: Vault, T: Tenants> RangeWriter<F, V, T> {
    pub async fn write_key(&mut self, key: &Bytes) -> Result<(), Fault> {
        match self {
            Self::Plain(blocks) => blocks.write_key(key).await,
            Self::Sealed(sealer) => sealer.write_key(key).await,
        }
    }

    pub async fn write_row(&mut self, key: &Bytes, value: &Bytes) -> Result<(), Fault> {
        match self {
            Self::Plain(blocks) => blocks.write_row(key, value).await,
            Self::Sealed(sealer) => sealer.write_row(key, value).await,
        }
    }

    pub async fn pad(&mut self) -> Result<(), Fault> {
        match self {
            Self::Plain(blocks) => blocks.blocks.pad().await,
            Self::Sealed(sealer) => sealer.pad().await,
        }
    }

    pub async fn finish(&mut self) -> Result<(), Fault> {
        match self {
            Self::Plain(_) => Ok(()),
            Self::Sealed(sealer) => sealer.finish().await,
        }
    }
}
