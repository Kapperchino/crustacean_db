use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange, tag::Tag, version::Version};

use crate::{
    edition::{Records, Retention},
    identity::LogId,
};

pub const RECOVERY_LOCATION: &[u8] = b"recoveryLocation";
pub const FORMAT: &[u8] = b"Format";
pub const ENCRYPTION_MODE: &[u8] = b"encryptionAtRestMode";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Field {
    Version,
    KnownCommitted,
    Locality,
    RouterTags,
    StateTags,
    RecoveryCount,
    Protocol,
    SpillType,
}

impl Field {
    pub const ALL: [Self; 8] = [
        Self::Version,
        Self::KnownCommitted,
        Self::Locality,
        Self::RouterTags,
        Self::StateTags,
        Self::RecoveryCount,
        Self::Protocol,
        Self::SpillType,
    ];

    pub fn everywhere(self) -> KeyRange {
        KeyRange::starting_with(Bytes::from_static(self.prefix()))
    }

    fn prefix(self) -> &'static [u8] {
        match self {
            Self::Version => b"version/",
            Self::KnownCommitted => b"knownCommitted/",
            Self::Locality => b"Locality/",
            Self::RouterTags => b"LogRouterTags/",
            Self::StateTags => b"TxsTags/",
            Self::RecoveryCount => b"DbRecoveryCount/",
            Self::Protocol => b"ProtocolVersion/",
            Self::SpillType => b"TLogSpillType/",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Method {
    ByValue,
    ByReference,
}

impl Method {
    fn prefix(self) -> &'static [u8] {
        match self {
            Self::ByValue => b"TagMsg/",
            Self::ByReference => b"TagMsgRef/",
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Keys(pub LogId);

impl Keys {
    pub fn field(self, field: Field) -> Bytes {
        self.join(field.prefix(), &[])
    }

    pub fn popped(self, tag: Tag) -> Bytes {
        self.join(b"TagPop/", &tag.encoded())
    }

    pub fn all_popped(self) -> KeyRange {
        KeyRange::starting_with(self.join(b"TagPop/", &[]))
    }

    pub fn spilled(self, method: Method, tag: Tag, version: Version) -> Bytes {
        let [locality, low, high] = tag.encoded();
        let [a, b, c, d, e, f, g, h] = version.0.to_be_bytes();
        self.join(
            method.prefix(),
            &[locality, low, high, a, b, c, d, e, f, g, h],
        )
    }

    pub fn spilled_between(
        self,
        method: Method,
        tag: Tag,
        begin: Version,
        end: Version,
    ) -> Result<KeyRange, ErrorCode> {
        let key = |version| self.spilled(method, tag, version);
        KeyRange::new(key(begin), key(end))
    }

    pub fn spilled_before(self, method: Method, tag: Tag, end: Version) -> KeyRange {
        let key = |version| self.spilled(method, tag, version);
        KeyRange::until_key(key(end)).since(&key(Version(0)))
    }

    pub fn version_of(key: &[u8]) -> Version {
        let encoded = key.last_chunk().copied().unwrap_or_default();
        Version(i64::from_be_bytes(encoded))
    }

    pub fn everything(self, records: Records) -> impl Iterator<Item = KeyRange> {
        let fields = Field::ALL
            .into_iter()
            .filter(move |field| records.include(*field))
            .map(move |field| KeyRange::single(self.field(field)));
        let location = (records.retention() == Retention::Referenced)
            .then(|| KeyRange::single(self.join(RECOVERY_LOCATION, &[])));
        let rows = records
            .methods()
            .iter()
            .map(move |method| KeyRange::starting_with(self.join(method.prefix(), &[])));
        fields
            .chain(location)
            .chain(rows)
            .chain([self.all_popped()])
    }

    fn join(self, prefix: &[u8], suffix: &[u8]) -> Bytes {
        [prefix, &self.0.encoded(), suffix].concat().into()
    }
}
