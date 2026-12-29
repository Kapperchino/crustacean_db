use std::collections::{BTreeMap, VecDeque};

use bytes::{BufMut, Bytes, BytesMut};
use crustacean_commit_proxy::logs::{Layout, LogEntry};
use crustacean_core::version::Version;
use crustacean_wire::{greeting::ProtocolVersion, interface::proxy::MutationRecord};

use crate::commit_call::text_bytes;

const BACKUP_PROTOCOL: u64 = 0x0FDB_00B0_6201_0001;
const LAYOUT: Layout = Layout {
    versions_per_block: 1_000_000,
    part_bytes: 10_000,
};
const MUTATION_HEADER: usize = 12;
const IDENTITIES: &[u8] = b"\xff\x02/idmp/";

pub struct BackupLog {
    destination: Bytes,
    content: Bytes,
}

impl BackupLog {
    pub fn bytes(&self) -> usize {
        self.content.len()
    }

    pub fn records(&self, version: Version) -> Vec<MutationRecord> {
        let mut value = BytesMut::with_capacity(MUTATION_HEADER + self.content.len());
        value.put_u64_le(BACKUP_PROTOCOL);
        value.put_u32_le(self.content.len() as u32);
        value.put_slice(&self.content);
        let value = value.freeze();
        LogEntry::new(&self.destination, version, LAYOUT)
            .parts(&value)
            .map(|part| MutationRecord::set(part.key, value.slice_ref(part.value)))
            .collect()
    }
}

#[derive(Default)]
pub struct Copies(BTreeMap<Bytes, BytesMut>);

impl Copies {
    pub fn record(&mut self, destinations: impl Iterator<Item = Bytes>, mutation: &MutationRecord) {
        destinations.for_each(|destination| {
            let list = self.0.entry(destination).or_default();
            list.reserve(MUTATION_HEADER + text_bytes(mutation));
            list.put_u32_le(u32::from(mutation.kind));
            let texts = [&mutation.first, &mutation.second];
            texts
                .iter()
                .for_each(|text| list.put_u32_le(text.len() as u32));
            texts.iter().for_each(|text| list.put_slice(text));
        });
    }

    pub fn logs(self) -> VecDeque<BackupLog> {
        let lists = self.0.into_iter();
        lists
            .map(|(destination, content)| BackupLog {
                destination,
                content: content.freeze(),
            })
            .collect()
    }
}

pub fn identity_key(version: Version, page: u8) -> Bytes {
    [IDENTITIES, &version.0.to_be_bytes(), &[page]]
        .concat()
        .into()
}

pub struct Identity<'a> {
    pub id: &'a [u8],
    pub position: u8,
}

pub fn identities<'a>(
    version: Version,
    page: u8,
    now: f64,
    identities: impl Iterator<Item = Identity<'a>>,
) -> Option<MutationRecord> {
    let mut value = BytesMut::new();
    value.put_u64_le(ProtocolVersion::PLAIN.0);
    value.put_i64_le(now as i64);
    let empty = value.len();
    identities.for_each(|Identity { id, position }| {
        value.put_u8(id.len() as u8);
        value.put_slice(id);
        value.put_u8(position);
    });
    let is_filled = value.len() > empty;
    is_filled.then(|| MutationRecord::set(identity_key(version, page), value.freeze()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_backup_log_tells_its_mutations_in_parts() {
        let mut copies = Copies::default();
        let destination = || [Bytes::from("dest")].into_iter();
        let value = Bytes::from(vec![b'v'; 12_000]);
        copies.record(destination(), &MutationRecord::set("a".into(), value));
        copies.record(destination(), &MutationRecord::set("b".into(), "w".into()));
        let logs = copies.logs();
        assert_eq!(logs.len(), 1);
        let records = logs[0].records(Version(5));
        let whole: Vec<u8> = records
            .iter()
            .flat_map(|record| record.second.clone())
            .collect();
        assert_eq!(records.len(), 2);
        assert_eq!(whole[..8], BACKUP_PROTOCOL.to_le_bytes());
        assert_eq!(whole[8..12], 12_027_u32.to_le_bytes());
        assert_eq!(whole[12..24], *b"\0\0\0\0\x01\0\0\0\xe0\x2e\0\0");
        assert_eq!(whole.len(), 12 + 12_027);
        assert!(records[0].first.starts_with(b"dest"));
        assert!(records[1].first.ends_with(&[0, 0, 0, 1]));
    }

    #[test]
    fn nobody_is_remembered_without_an_identity() {
        assert!(identities(Version(1), 0, 7.0, std::iter::empty()).is_none());
        let known = [Identity {
            id: b"0123456789abcdef",
            position: 9,
        }];
        let record = identities(Version(1), 2, 7.5, known.into_iter()).unwrap();
        assert_eq!(record.first, b"\xff\x02/idmp/\0\0\0\0\0\0\0\x01\x02"[..]);
        assert_eq!(record.second[8..16], 7_i64.to_le_bytes());
        assert_eq!(record.second[16..], *b"\x100123456789abcdef\x09");
    }
}
