use std::fmt::{Display, Formatter};

use bytes::Bytes;
use crustacean_core::key::{KeyRange, successor};
use crustacean_runtime::{
    event::{Event, Value},
    fault::Fault,
    host::Host,
};

use crate::{
    trace::Printable,
    wire::{Reader, Writer},
};

pub const NORMAL_END: &[u8] = b"\xff";
pub const METADATA_VERSION: &[u8] = b"\xff/metadataVersion";

pub const REGISTRATION: &[u8] = b"\xff/metacluster/clusterRegistration";
pub const SYSTEM_PREFIXES: [&[u8]; 3] =
    [b"\xff/tenant/", b"\xff/tagQuota/", b"\xff\x02/blobRange/"];

const TENANT_PREFIX_BYTES: usize = 8;
const CHECKSUM: u8 = 0x80;
const CHECKSUM_INDEX: u8 = 0x40;
const CHECKSUM_BYTES: usize = 4;
const CHECKSUM_INDEX_BYTES: usize = 2;

const KINDS: [&str; 24] = [
    "SetValue",
    "ClearRange",
    "AddValue",
    "DebugKeyRange",
    "DebugKey",
    "NoOp",
    "And",
    "Or",
    "Xor",
    "AppendIfFits",
    "AvailableForReuse",
    "Reserved_For_LogProtocolMessage",
    "Max",
    "Min",
    "SetVersionstampedKey",
    "SetVersionstampedValue",
    "ByteMin",
    "ByteMax",
    "MinV2",
    "AndV2",
    "CompareAndClear",
    "Reserved_For_SpanContextMessage",
    "Reserved_For_OTELSpanContextMessage",
    "Encrypted",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct Kind(pub u8);

impl Kind {
    pub const SET: Self = Self(0);
    pub const CLEAR_RANGE: Self = Self(1);
    pub const ADD: Self = Self(2);
    pub const PROTOCOL: Self = Self(11);
    pub const STAMPED_KEY: Self = Self(14);
    pub const SPAN: Self = Self(21);
    pub const OPEN_TELEMETRY_SPAN: Self = Self(22);
    pub const SEALED: Self = Self(23);

    pub fn is_known(self) -> bool {
        usize::from(self.0) < KINDS.len()
    }

    pub fn is_single_key(self) -> bool {
        matches!(self.0, 0 | 2 | 6..=9 | 12..=20)
    }

    pub fn name(self) -> &'static str {
        KINDS.get(usize::from(self.0)).copied().unwrap_or("Unset")
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Change {
    pub kind: Kind,
    pub first: Bytes,
    pub second: Bytes,
}

impl Display for Change {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "code: {} param1: {} param2: {}",
            self.kind.name(),
            Printable(&self.first),
            Printable(&self.second)
        )
    }
}

impl From<&Change> for Value {
    fn from(change: &Change) -> Self {
        let kind = format!("code: {} param1: ", change.kind.name());
        let text = [kind.as_bytes(), &change.first, b" param2: ", &change.second];
        Self::Text(text.concat().into())
    }
}

fn system_ranges() -> impl Iterator<Item = KeyRange> {
    SYSTEM_PREFIXES
        .into_iter()
        .map(|prefix| KeyRange::starting_with(Bytes::from_static(prefix)))
        .chain([KeyRange::single(Bytes::from_static(REGISTRATION))])
}

impl Change {
    pub fn tenant(&self) -> Option<i64> {
        let stamped_at = match (self.kind, self.first.last_chunk()) {
            (Kind::STAMPED_KEY, Some(offset)) => i32::from_le_bytes(*offset),
            _ => i32::MAX,
        };
        let prefix = self.first.first_chunk::<TENANT_PREFIX_BYTES>()?;
        let is_stamped = stamped_at < TENANT_PREFIX_BYTES as i32;
        (!is_stamped).then(|| i64::from_be_bytes(*prefix))
    }

    pub fn is_backed_up(&self) -> bool {
        let is_shared = self.first.as_ref() < NORMAL_END || self.first == METADATA_VERSION;
        is_shared
            || system_ranges().any(|range| match self.kind {
                Kind::CLEAR_RANGE => *range.begin() < self.second && self.first < *range.end(),
                _ => range.contains(&self.first),
            })
    }

    pub fn clearing(range: &KeyRange) -> Self {
        Self {
            kind: Kind::CLEAR_RANGE,
            first: range.begin().clone(),
            second: range.end().clone(),
        }
    }

    fn checksum(&self) -> u32 {
        [&self.first, &self.second]
            .into_iter()
            .fold(self.kind.0.into(), |checksum, text| {
                crc32c::crc32c_append(checksum, text)
            })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Seal {
    pub checksum: u32,
    pub index: Option<u16>,
}

impl Display for Seal {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "checksum: {} ", self.checksum)?;
        match self.index {
            Some(index) => write!(formatter, "accumulativechecksumindex: {index} "),
            None => Ok(()),
        }
    }
}

struct Stored {
    kind: Kind,
    second: Bytes,
    seal: Option<Seal>,
}

impl Stored {
    fn new(flagged: Kind, second: Bytes) -> Result<Self, Fault> {
        let index_bytes = match (flagged.0 & CHECKSUM, flagged.0 & CHECKSUM_INDEX) {
            (0, _) => None,
            (_, 0) => Some(0),
            _ => Some(CHECKSUM_INDEX_BYTES),
        };
        match index_bytes {
            None => Ok(Self {
                kind: flagged,
                second,
                seal: None,
            }),
            Some(index_bytes) => {
                let bytes = second
                    .len()
                    .checked_sub(index_bytes + CHECKSUM_BYTES)
                    .ok_or_else(|| Fault::violated("a mutation with a checksum has room for it"))?;
                let mut reader = Reader::new(&second[bytes..]);
                let checksum = u32::from_le_bytes(reader.array()?);
                let index = match index_bytes {
                    0 => None,
                    _ => Some(u16::from_le_bytes(reader.array()?)),
                };
                Ok(Self {
                    kind: Kind(flagged.0 & !(CHECKSUM | CHECKSUM_INDEX)),
                    second: second.slice(..bytes),
                    seal: Some(Seal { checksum, index }),
                })
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Flaw {
    Unterminated,
    Mismatched { stored: u32, computed: u32 },
}

impl From<Flaw> for Event {
    fn from(flaw: Flaw) -> Self {
        let event = |reason: &str| {
            Self::error(c"MutationRefUnexpectedError").detail(c"Reason", reason.to_string())
        };
        match flaw {
            Flaw::Unterminated => event("Param1 is not end with \\x00 for single key clear range"),
            Flaw::Mismatched { stored, computed } => event("Mutation checksum mismatch")
                .detail(c"ExistingChecksum", i64::from(stored))
                .detail(c"NewChecksum", i64::from(computed)),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Decoded {
    pub change: Change,
    pub seal: Option<Seal>,
    pub flaw: Option<Flaw>,
}

impl Decoded {
    fn new(kind: Kind, first: Bytes, second: Bytes) -> Result<Self, Fault> {
        let Stored { kind, second, seal } = Stored::new(kind, second)?;
        let (change, ending) = match (kind, second.is_empty(), first.split_last()) {
            (Kind::CLEAR_RANGE, true, Some((last, key))) => (
                Change {
                    kind,
                    first: first.slice(..key.len()),
                    second: first.clone(),
                },
                *last,
            ),
            _ => (
                Change {
                    kind,
                    first,
                    second,
                },
                0,
            ),
        };
        let computed = change.checksum();
        let flaw = match (ending, seal.map(|seal| seal.checksum)) {
            (0, Some(stored)) if stored != computed => Some(Flaw::Mismatched { stored, computed }),
            (0, _) => None,
            _ => Some(Flaw::Unterminated),
        };
        Ok(Self { change, seal, flaw })
    }

    pub fn checked(self, host: &impl Host) -> Change {
        self.flaw
            .into_iter()
            .flat_map(|flaw| {
                [
                    Event::from(flaw),
                    Event::error(c"MutationRefCorruptionDetected"),
                ]
            })
            .for_each(|event| host.report(event));
        self.change
    }
}

impl TryFrom<&Bytes> for Decoded {
    type Error = Fault;

    fn try_from(encoded: &Bytes) -> Result<Self, Fault> {
        let mut reader = Reader::new(encoded);
        let [kind] = reader.array()?;
        let mut text = || {
            let length = reader.i32()?;
            reader
                .bytes(length as usize)
                .map(|text| encoded.slice_ref(text))
        };
        let (first, second) = (text()?, text()?);
        Self::new(Kind(kind), first, second)
    }
}

impl From<&Change> for Bytes {
    fn from(change: &Change) -> Self {
        let clears_one_key =
            change.kind == Kind::CLEAR_RANGE && successor(&change.first) == change.second;
        let (first, second) = match clears_one_key {
            true => (&change.second, &Bytes::new()),
            false => (&change.first, &change.second),
        };
        Writer::default()
            .bytes(&[change.kind.0])
            .text(first)
            .text(second)
            .finish()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Contents {
    Metadata,
    Sealed,
    Change(Decoded),
}

impl TryFrom<&Bytes> for Contents {
    type Error = Fault;

    fn try_from(encoded: &Bytes) -> Result<Self, Fault> {
        match encoded.first().copied().map(Kind) {
            Some(Kind::PROTOCOL | Kind::SPAN | Kind::OPEN_TELEMETRY_SPAN) => Ok(Self::Metadata),
            Some(Kind::SEALED) => Ok(Self::Sealed),
            _ => Decoded::try_from(encoded).map(Self::Change),
        }
    }
}
