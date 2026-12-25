use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{
    file::depot::{Encryption, Tenants},
    services::LogFile,
};

pub const VERSION: u32 = 1002;
pub const SYSTEM_DOMAIN: i64 = -2;
pub const DEFAULT_DOMAIN: i64 = -4;
pub const TENANT_BYTES: usize = 8;
pub const VECTOR_BYTES: usize = 16;
const PADDING: u8 = 0xff;
const SYSTEM: u8 = 0xff;
const LENGTH_BYTES: usize = 4;
const CROWDED: Fault = Fault::genuine(ErrorCode(2313));

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Frame {
    pub options: Bytes,
    pub header_bytes: usize,
}

#[derive(Clone, Debug)]
pub struct CipherKeys<K> {
    pub text: K,
    pub header: K,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sealed {
    pub header: Bytes,
    pub payload: Bytes,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Freshness {
    Fresh,
    Stale,
}

pub trait Vault: 'static {
    type Key: Clone + 'static;

    fn latest(&self, domain: i64) -> Operation<CipherKeys<Self::Key>>;
    fn freshness(&self, key: &Self::Key) -> Freshness;
    fn domain(&self, key: &Self::Key) -> i64;
    fn vector(&self) -> [u8; VECTOR_BYTES];
    fn frame(&self) -> Frame;
    fn seal(
        &self,
        keys: &CipherKeys<Self::Key>,
        vector: &[u8; VECTOR_BYTES],
        payload: &[u8],
    ) -> Result<Sealed, Fault>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Trust {
    Prefix,
    KnownTenants,
}

pub struct Domains<T> {
    pub encryption: Encryption,
    pub tenants: Option<T>,
}

impl<T: Tenants> Domains<T> {
    pub async fn of(&self, key: &[u8], trust: Trust) -> Result<i64, Fault> {
        match (key, key.first_chunk::<TENANT_BYTES>()) {
            ([SYSTEM, ..], _) => Ok(SYSTEM_DOMAIN),
            (_, Some(prefix)) if self.encryption != Encryption::ClusterAware => {
                match i64::from_be_bytes(*prefix) {
                    ..0 => Err(Fault::violated("a tenant prefix is not negative")),
                    tenant => self.confirmed(tenant, trust).await,
                }
            }
            _ => Ok(DEFAULT_DOMAIN),
        }
    }

    async fn confirmed(&self, tenant: i64, trust: Trust) -> Result<i64, Fault> {
        match (trust, &self.tenants) {
            (Trust::KnownTenants, Some(tenants)) => {
                let known = tenants.knows(tenant).await?;
                Ok(known.map_or(DEFAULT_DOMAIN, |()| tenant))
            }
            _ => Ok(tenant),
        }
    }
}

struct Cipher<K> {
    keys: CipherKeys<K>,
    vector: [u8; VECTOR_BYTES],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Carried {
    Key,
    KeyAndValue,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Entry {
    key: Bytes,
    value: Option<Bytes>,
}

impl Entry {
    fn bytes_needed(&self) -> usize {
        let value = self.value.as_ref().map_or(0, Bytes::len);
        LENGTH_BYTES + self.key.len() + LENGTH_BYTES + value
    }

    fn trust(&self) -> Trust {
        match self.value {
            Some(_) => Trust::Prefix,
            None => Trust::KnownTenants,
        }
    }

    fn carried(&self) -> Carried {
        match self.value {
            Some(_) => Carried::KeyAndValue,
            None => Carried::Key,
        }
    }
}

pub struct EncryptedBlocks<F, V: Vault, T> {
    file: F,
    vault: V,
    domains: Domains<T>,
    block_bytes: usize,
    end: i64,
    buffer: Vec<u8>,
    header: std::ops::Range<usize>,
    cipher: Option<Cipher<V::Key>>,
    last_key: Bytes,
    last_value: Bytes,
}

impl<F: LogFile, V: Vault, T: Tenants> EncryptedBlocks<F, V, T> {
    pub fn new(file: F, vault: V, domains: Domains<T>, block_bytes: i64) -> Self {
        Self {
            file,
            vault,
            domains,
            block_bytes: block_bytes as usize,
            end: 0,
            buffer: Vec::new(),
            header: 0..0,
            cipher: None,
            last_key: Bytes::new(),
            last_value: Bytes::new(),
        }
    }

    pub async fn write_key(&mut self, key: &Bytes) -> Result<(), Fault> {
        self.write(Entry {
            key: key.clone(),
            value: None,
        })
        .await
    }

    pub async fn write_row(&mut self, key: &Bytes, value: &Bytes) -> Result<(), Fault> {
        self.write(Entry {
            key: key.clone(),
            value: Some(value.clone()),
        })
        .await
    }

    pub async fn pad(&mut self) -> Result<(), Fault> {
        match self.expected_size() {
            0 => Ok(()),
            _ => self.end_block().await,
        }
    }

    pub async fn finish(&mut self) -> Result<(), Fault> {
        match self.buffer.is_empty() {
            true => Ok(()),
            false => self.flush().await,
        }
    }

    async fn write(&mut self, entry: Entry) -> Result<(), Fault> {
        let needs_cipher = entry.value.is_some() || !entry.key.is_empty();
        if self.cipher.is_none() && needs_cipher {
            self.choose_cipher(&entry.key, entry.trust()).await?;
        }
        let needed = entry.bytes_needed();
        if self.expected_size() + needed as i64 > self.end {
            let last = self.last_key.clone();
            self.end_block().await?;
            self.begin_block(needed, &last, Carried::KeyAndValue)?;
        }
        match self.domain_crossed_by(&entry).await? {
            Some(domain) => self.cross_into(domain, entry).await,
            None => {
                self.put_text(&entry.key)?;
                self.last_key = entry.key;
                match entry.value {
                    None => Ok(()),
                    Some(value) => {
                        self.put_text(&value)?;
                        self.last_value = value;
                        Ok(())
                    }
                }
            }
        }
    }

    async fn domain_crossed_by(&self, entry: &Entry) -> Result<Option<i64>, Fault> {
        match self.last_key.is_empty() || entry.key.is_empty() {
            true => Ok(None),
            false => {
                let current = self.domains.of(&entry.key, entry.trust()).await?;
                let previous = self.domains.of(&self.last_key, entry.trust()).await?;
                Ok(Some(current).filter(|current| *current != previous))
            }
        }
    }

    async fn cross_into(&mut self, domain: i64, entry: Entry) -> Result<(), Fault> {
        let end = match domain {
            SYSTEM_DOMAIN | DEFAULT_DOMAIN => entry.key.clone(),
            _ => entry.key.slice(..TENANT_BYTES),
        };
        let (trust, carried) = (entry.trust(), entry.carried());
        self.last_key = entry.key;
        self.last_value = entry.value.unwrap_or_default();
        self.put_text(&end)?;
        self.put_text(&[])?;
        self.end_block().await?;
        self.begin_block(0, &end, carried)?;
        let key = self.last_key.clone();
        self.choose_cipher(&key, trust).await
    }

    async fn choose_cipher(&mut self, key: &Bytes, trust: Trust) -> Result<(), Fault> {
        let domain = self.domains.of(key, trust).await?;
        let keys = self.vault.latest(domain).await?;
        self.cipher = Some(Cipher {
            keys,
            vector: self.vault.vector(),
        });
        Ok(())
    }

    fn expected_size(&self) -> i64 {
        self.file.size() + self.buffer.len() as i64
    }

    fn put(&mut self, contents: &[u8]) -> Result<(), Fault> {
        self.buffer.extend_from_slice(contents);
        match self.buffer.len() <= self.block_bytes {
            true => Ok(()),
            false => Err(Fault::violated("a block holds what is written to it")),
        }
    }

    fn put_text(&mut self, text: &[u8]) -> Result<(), Fault> {
        self.put(&(text.len() as u32).to_be_bytes())?;
        self.put(text)
    }

    async fn end_block(&mut self) -> Result<(), Fault> {
        let left = usize::try_from(self.end - self.expected_size())
            .map_err(|_| Fault::violated("a block ends after its contents"))?;
        self.put(&vec![PADDING; left])?;
        match self.expected_size() {
            0 => Ok(()),
            _ => match self.buffer.len() == self.block_bytes {
                true => self.flush().await,
                false => Err(Fault::violated("a finished block is full")),
            },
        }
    }

    fn begin_block(&mut self, needed: usize, last: &[u8], carried: Carried) -> Result<(), Fault> {
        self.end += self.block_bytes as i64;
        self.put(&VERSION.to_le_bytes())?;
        let frame = self.vault.frame();
        self.put_text(&frame.options)?;
        self.put(&(frame.header_bytes as u32).to_le_bytes())?;
        self.header = self.buffer.len()..self.buffer.len() + frame.header_bytes;
        self.put(&vec![0; frame.header_bytes])?;
        if self.end > self.block_bytes as i64 {
            self.put_text(last)?;
            let key = self.last_key.clone();
            self.put_text(&key)?;
            if carried == Carried::KeyAndValue {
                let value = self.last_value.clone();
                self.put_text(&value)?;
            }
        }
        match self.expected_size() + needed as i64 > self.end {
            true => Err(CROWDED),
            false => Ok(()),
        }
    }

    async fn flush(&mut self) -> Result<(), Fault> {
        self.refresh().await?;
        let cipher = self.cipher.as_ref().ok_or_else(unkeyed)?;
        let payload = &self.buffer[self.header.end..];
        let sealed = self.vault.seal(&cipher.keys, &cipher.vector, payload)?;
        match (sealed.header.len(), sealed.payload.len()) == (self.header.len(), payload.len()) {
            false => Err(Fault::violated("sealing keeps the sizes of a block")),
            true => {
                let mut block = std::mem::take(&mut self.buffer);
                block[self.header.clone()].copy_from_slice(&sealed.header);
                block[self.header.end..].copy_from_slice(&sealed.payload);
                self.file.append(block.into()).await
            }
        }
    }

    async fn refresh(&mut self) -> Result<(), Fault> {
        let cipher = self.cipher.as_mut().ok_or_else(unkeyed)?;
        for key in [&mut cipher.keys.header, &mut cipher.keys.text] {
            if self.vault.freshness(key) == Freshness::Stale {
                *key = self.vault.latest(self.vault.domain(key)).await?.text;
            }
        }
        Ok(())
    }
}

fn unkeyed() -> Fault {
    Fault::violated("a written block has cipher keys")
}
