use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::fault::Fault;
use crustacean_wire::{
    identity::Identified, inline, layout::Shape, table, uid::Uid, value::Member,
};

pub const RESERVED: &[u8] = b"\xff";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum Latch {
    #[default]
    Unlocked,
    ReadOnly,
    Locked,
}

impl Latch {
    const ALL: [Self; 3] = [Self::Unlocked, Self::ReadOnly, Self::Locked];

    pub fn of_byte([byte]: [u8; 1]) -> anyhow::Result<Self> {
        let known = Self::ALL.into_iter().find(|latch| *latch as u8 == byte);
        anyhow::Context::context(known, "a tenant is locked in an unknown way")
    }
}

inline!(
    Latch,
    Shape::scalar(1),
    |latch: Latch| [latch as u8],
    Latch::of_byte
);

table!(TenantEntry = 7054389 => {
    id: i64,
    name: Bytes,
    latch: Latch,
    holder: Option<Uid>,
    group: Option<Bytes>,
    revision: i64,
});

table!(GroupEntry = 10764222 => {});

table!(Cleanup = 3291339 => {
    erased_through: i64,
    next_version: i64,
    next_id: i64,
});

pub trait Tenant: Identified + Member + Clone + 'static {
    fn id(&self) -> i64;
    fn name(&self) -> &Bytes;
}

impl Tenant for TenantEntry {
    fn id(&self) -> i64 {
        self.id
    }

    fn name(&self) -> &Bytes {
        &self.name
    }
}

impl TenantEntry {
    pub fn prefix(&self) -> Bytes {
        Bytes::copy_from_slice(&self.id.to_be_bytes())
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Newcomer(TenantEntry);

impl Newcomer {
    pub fn entry(self) -> TenantEntry {
        self.0
    }
}

impl TryFrom<TenantEntry> for Newcomer {
    type Error = Fault;

    fn try_from(entry: TenantEntry) -> Result<Self, Fault> {
        let is_reserved = |name: &Bytes| name.starts_with(RESERVED);
        let refusal = match (
            is_reserved(&entry.name),
            entry.group.as_ref().is_some_and(is_reserved),
        ) {
            (true, _) => Some(ErrorCode::INVALID_TENANT_NAME),
            (false, true) => Some(ErrorCode::INVALID_TENANT_GROUP_NAME),
            (false, false) => None,
        };
        refusal.map_or(Ok(Self(entry)), |code| Err(Fault::genuine(code)))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Granted,
    Outstanding,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LockWish {
    pub latch: Latch,
    pub id: Uid,
}

impl LockWish {
    pub fn against(&self, latch: Latch, holder: Option<Uid>) -> Result<Standing, Fault> {
        match (holder == Some(self.id), holder) {
            (true, _) if latch == self.latch => Ok(Standing::Granted),
            (false, Some(_)) => Err(Fault::genuine(ErrorCode::TENANT_LOCKED)),
            _ => Ok(Standing::Outstanding),
        }
    }

    pub fn holder(&self) -> Option<Uid> {
        match self.latch {
            Latch::Unlocked => None,
            Latch::ReadOnly | Latch::Locked => Some(self.id),
        }
    }
}
