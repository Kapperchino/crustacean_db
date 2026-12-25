use bytes::Bytes;
use crustacean_runtime::fault::Fault;

use crate::fault::INVALID_KMS_CONFIG;

const SEPARATOR: u8 = b'/';

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KmsUrl {
    pub address: Bytes,
    pub requests: u64,
    pub failed_responses: u64,
    pub malformed_responses: u64,
}

pub struct ListedUrl<'a> {
    pub line: &'a [u8],
    pub url: KmsUrl,
}

impl KmsUrl {
    pub fn new(address: Bytes) -> Self {
        Self {
            address,
            requests: 0,
            failed_responses: 0,
            malformed_responses: 0,
        }
    }

    pub fn listed_in(contents: &[u8]) -> impl Iterator<Item = ListedUrl<'_>> {
        contents
            .split(|byte| *byte == b'\n')
            .map(|line| {
                let address = without_trailing(trimmed(line), SEPARATOR);
                let url = Self::new(Bytes::copy_from_slice(address));
                ListedUrl { line, url }
            })
            .filter(|listed| !listed.url.address.is_empty())
    }

    pub fn endpoint(&self, suffix: &[u8]) -> Result<Bytes, Fault> {
        match suffix {
            [] => Err(INVALID_KMS_CONFIG),
            [SEPARATOR, ..] => Ok([&self.address, suffix].concat().into()),
            _ => Ok([&self.address, &[SEPARATOR][..], suffix].concat().into()),
        }
    }

    fn penalties(&self) -> [u64; 2] {
        [self.failed_responses, self.malformed_responses]
    }
}

pub fn trimmed(text: &[u8]) -> &[u8] {
    let is_space = |byte: &u8| matches!(byte, b' ' | b'\t'..=b'\r');
    let start = text.iter().take_while(|byte| is_space(byte)).count();
    let text = &text[start..];
    let end = text.iter().rev().take_while(|byte| is_space(byte)).count();
    &text[..text.len() - end]
}

pub fn without_trailing(text: &[u8], unwanted: u8) -> &[u8] {
    let extra = text
        .iter()
        .rev()
        .take_while(|byte| **byte == unwanted)
        .count();
    &text[..text.len() - extra]
}

#[derive(Default)]
pub struct UrlPool(Vec<KmsUrl>);

impl UrlPool {
    pub fn take_best(&mut self) -> Option<KmsUrl> {
        let best = self
            .0
            .iter()
            .enumerate()
            .min_by_key(|(_, url)| url.penalties())
            .map(|(index, _)| index);
        best.map(|index| self.0.remove(index))
    }

    pub fn add(&mut self, urls: impl IntoIterator<Item = KmsUrl>) {
        self.0.extend(urls);
    }

    pub fn drain(&mut self) -> Vec<KmsUrl> {
        std::mem::take(&mut self.0)
    }

    pub fn as_slice(&self) -> &[KmsUrl] {
        &self.0
    }
}
